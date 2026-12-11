"""Read tools available to the manager and admin Degen Agent."""
import json
import re
from datetime import timedelta, timezone
from zoneinfo import ZoneInfo

import httpx
from sqlalchemy.orm import load_only
from sqlmodel import select

from .agent_sharing import SHARED_MAILBOX, email_excerpt, fingerprint, grant_key, shared_mail_token
from .auth import has_permission

from .discord.gmail_financials import GmailAPIError
from .models import AppSetting, DiscordMessage, InventoryItem, ShopifyOrder, User, WatchedChannel


class OperationsSources:
    def shopify_sales(self, start, end):
        from .ops_mcp import _aggregate_external_product_rows, _sort_product_rows

        start, end = start.astimezone(timezone.utc), end.astimezone(timezone.utc)
        if not timedelta(0) < end - start <= timedelta(days=31, hours=1):
            raise ValueError("Use a range of up to 31 days")
        rows = self.db.exec(select(ShopifyOrder).options(load_only(
            ShopifyOrder.shopify_order_id, ShopifyOrder.order_number, ShopifyOrder.financial_status,
            ShopifyOrder.line_items_json, ShopifyOrder.line_items_summary_json)).where(
            ShopifyOrder.created_at >= start, ShopifyOrder.created_at < end).limit(8001)).all()
        if len(rows) > 8000:
            return {"error": "Split this range before reporting totals."}
        data = _aggregate_external_product_rows(rows, channel="shopify")
        products = data["products"]
        self.sources["Shopify orders"] = "/shopify/orders"
        return {"start": start, "end_exclusive": end, "paid_orders": data["paid_orders_scanned"],
                "line_item_revenue": round(sum(p["revenue"] for p in products), 2),
                "top_products_by_revenue": _sort_product_rows(products, "revenue")[:20],
                "scope": "Gross line value (unit price times quantity) of locally synced orders with current status paid, before discounts and refunds. Partially refunded orders excluded."}

    def inventory(self, query):
        if not self.user_id or not has_permission(self.db, self.db.get(User, self.user_id), "ops.inventory.view"):
            return {"error": "Inventory access unavailable for this account."}
        item = InventoryItem
        rows = self.db.exec(select(item).where(item.archived_at.is_(None),
            item.card_name.icontains(query, autoescape=True) | (item.barcode == query) | (item.shopify_sku == query))
            .order_by(item.card_name, item.id).limit(21)).all()
        self.sources["Degen inventory"] = "/inventory"
        return {"more": len(rows) > 20, "items": [{"name": r.card_name, "set": r.set_name,
                "barcode": r.barcode, "quantity": r.quantity, "status": r.status} for r in rows[:20]]}

    def discord_search(self, query, *, references=None):
        # Approval binds to the exact content of one message. A later edit,
        # deletion or disabled sync immediately removes it from search.
        msg = DiscordMessage
        selection = (select(msg, AppSetting.value)
            .join(WatchedChannel, WatchedChannel.channel_id == msg.channel_id)
            .join(AppSetting, AppSetting.key == "agent_shared:discord:" + msg.discord_message_id)
            .where(WatchedChannel.is_enabled.is_(True), msg.is_deleted.is_(False), msg.deleted_at.is_(None)))
        if references is None:
            selection = selection.where(msg.content.icontains(query, autoescape=True))
        else:
            selection = selection.where(msg.discord_message_id.in_(references))
        rows = self.db.exec(selection.order_by(msg.created_at.desc(), msg.id.desc()).limit(11)).all()
        results = []
        for row, grant in rows[:10]:
            if fingerprint(row.content) != json.loads(grant)["digest"]:
                continue
            if all(re.fullmatch(r"[0-9]{15,22}", str(i)) for i in (row.guild_id, row.channel_id, row.discord_message_id)):
                self.sources[f"#{row.channel_name}  -  {row.discord_message_id}"] = (
                    f"https://discord.com/channels/{row.guild_id}/{row.channel_id}/{row.discord_message_id}")
            self.shared_refs["discord"].add(row.discord_message_id)
            timestamp = row.created_at
            if timestamp.tzinfo is None:
                timestamp = timestamp.replace(tzinfo=timezone.utc)
            results.append({"channel": row.channel_name, "date_pacific": timestamp.astimezone(ZoneInfo("America/Los_Angeles")).isoformat(), "text": row.content[:700]})
        return {"messages": results, "more": len(rows) > 10, "scope": "Individually shared, currently synced messages only."}

    def email_search(self, query, *, references=None):
        grants = select(AppSetting).where(AppSetting.key.startswith("agent_shared:email:", autoescape=True))
        if references is None:
            grants = grants.where(AppSetting.value.icontains(query, autoescape=True))
        else:
            grants = grants.where(AppSetting.key.in_([grant_key("email", mid) for mid in references]))
        rows = [(r.key.rsplit(":", 1)[1], json.loads(r.value)["digest"]) for r in
                self.db.exec(grants.order_by(AppSetting.key.desc()).limit(6)).all()]
        if not rows:
            return {"messages": [], "scope": "No matching individually shared email excerpts."}
        try:
            token = shared_mail_token(self.db)
            results = []
            for mid, digest in rows[:5]:
                excerpt = email_excerpt(token, mid)
                if not excerpt or fingerprint(json.dumps(excerpt, ensure_ascii=False)) != digest:
                    continue
                self.shared_refs["email"].add(mid)
                results.append(excerpt)
                self.sources[f"Shared email - {mid}"] = f"https://mail.google.com/mail/u/?authuser={SHARED_MAILBOX}#all/{mid}"
            return {"messages": results, "more_candidates": len(rows) > 5, "scope": "Individually shared email excerpts only."}
        except (GmailAPIError, httpx.HTTPError, ValueError):
            return {"error": "Shared email search unavailable. Retry later."}
