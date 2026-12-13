"""Read tools available to the manager and admin Degen Agent."""
import json
import re
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import httpx
from sqlalchemy import and_, func, or_
from sqlalchemy.orm import load_only
from sqlmodel import select

from .agent_sharing import SHARED_MAILBOX, email_excerpt, fingerprint, grant_key, shared_mail_token
from .auth import has_permission

from .discord.gmail_financials import GmailAPIError
from .models import (
    INVENTORY_HELD,
    INVENTORY_IN_STOCK,
    INVENTORY_LISTED,
    INVENTORY_SOLD,
    AppSetting,
    DiscordMessage,
    InventoryItem,
    ShopifyOrder,
    User,
    WatchedChannel,
)

PACIFIC = ZoneInfo("America/Los_Angeles")
_LOOKUP = r"\s*(?:(?:look\s*up|check|price(?:\s+check)?(?:\s+(?:on|for))?|what(?:'s| is)(?: the price (?:of|on|for))?)\s+)?"
CERT_QUERY = re.compile(
    _LOOKUP + r"(?:(psa|bgs|cgc|sgc)\s+)?(?(1)(?:cert(?:ificate)?(?:\s+number)?[\s:#-]+|#?\s*)|cert(?:ificate)?(?:\s+number)?[\s:#-]+)"
    r"(\d{5,20}(?:-\d{1,6})?)(?:\s+(psa|bgs|cgc|sgc))?[?. ]*", re.I)
BARCODE_QUERY = re.compile(_LOOKUP + r"(?:barcode[\s:#]+)?(DGN-[a-z0-9-]+)[?. ]*", re.I)
_EMBEDDED_ID = re.compile(
    r"\b(?:cert(?:ificate)?(?:\s+number)?[\s:#-]+\d{5,20}(?:-\d{1,6})?|DGN-[a-z0-9-]+)\b", re.I)
_REVERSED_CERT = re.compile(r"\s*(\d{5,20}(?:-\d{1,6})?)\s+(psa|bgs|cgc|sgc)[?. ]*", re.I)
INVENTORY_RESULT_LIMIT = 20
SOLD_OUT_LIMIT = 5
PRICE_SOURCE_LABELS = {"list_price": "list price", "auto_price": "automatic price"}
SELLABLE_STATUSES = (INVENTORY_IN_STOCK, INVENTORY_LISTED)
# What makes two inventory rows the same item for a customer.
IDENTITY_COLUMNS = ("game", "sealed_product_kind", "card_name", "set_name", "card_number", "item_type", "language", "variant",
                    "grading_company", "grade")


def _aware(value):
    if value is None:
        return datetime.min.replace(tzinfo=timezone.utc)
    return value if value.tzinfo else value.replace(tzinfo=timezone.utc)


def _identity_key(row):
    values = tuple(getattr(row, name) or "" for name in IDENTITY_COLUMNS)
    return values + (("" if row.grading_company or row.grade else row.condition or ""),)


def _inventory_identity(row):
    """What a person needs to tell matching items apart at the counter."""
    graded = " ".join(part for part in (row.grading_company, row.grade) if part)
    item = {"name": row.card_name or "Unnamed item", "set": row.set_name, "number": row.card_number,
            "type": row.item_type, "language": row.language, "barcode": row.barcode}
    item["game"] = row.game
    if row.sealed_product_kind:
        item["sealed_product_kind"] = row.sealed_product_kind
    if row.variant:
        item["variant"] = row.variant
    if row.cert_number:
        item["cert_number"] = row.cert_number
    if graded:
        item["grade"] = graded
    elif row.condition:
        item["condition"] = row.condition
    return item


def _sellable(row) -> bool:
    return row.status in SELLABLE_STATUSES and (row.quantity or 0) > 0


def _same_item(row) -> list:
    """SQL conditions matching every copy of ``row``'s item, whatever its barcode."""
    columns = list(IDENTITY_COLUMNS)
    if not (row.grading_company or row.grade):
        columns.append("condition")  # Raw cards differ by condition; slabs by grade.
    conditions = []
    for name in columns:
        column, value = getattr(InventoryItem, name), getattr(row, name)
        conditions.append(column == value if value not in (None, "") else or_(column.is_(None), column == ""))
    return conditions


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
        from .ops_mcp import _inventory_effective_price, _search_inventory_items

        # Exact barcode, UPC, cert or SKU first; otherwise every query word (with
        # plurals and ETB/booster box style shorthand) must match a name, set,
        # number, condition or grade. Sellable stock sorts ahead of sold rows.
        cert = CERT_QUERY.fullmatch(query)
        barcode = BARCODE_QUERY.fullmatch(query)
        description = ""
        if not cert and not barcode:
            if reverse := _REVERSED_CERT.fullmatch(query):
                cert = CERT_QUERY.fullmatch(f"{reverse[2]} cert {reverse[1]}")
            elif identifier := _EMBEDDED_ID.search(query):
                cert = CERT_QUERY.fullmatch(identifier[0])
                barcode = BARCODE_QUERY.fullmatch(identifier[0])
                description = (query[:identifier.start()] + " " + query[identifier.end():]).strip(" ,.?")
        if cert:
            lookup = select(InventoryItem).where(InventoryItem.archived_at.is_(None),
                InventoryItem.item_type == "slab", InventoryItem.cert_number == cert[2])
            for grader in filter(None, (cert[1], cert[3])):
                lookup = lookup.where(func.lower(func.trim(InventoryItem.grading_company)) == grader.lower())
            rows = self.db.exec(lookup.order_by(InventoryItem.id).limit(INVENTORY_RESULT_LIMIT + 1)).all()
        elif barcode:
            rows = self.db.exec(select(InventoryItem).where(InventoryItem.archived_at.is_(None),
                InventoryItem.barcode.in_({barcode[1], barcode[1].upper(), barcode[1].lower()})
            ).limit(INVENTORY_RESULT_LIMIT + 1)).all()
            if not rows:
                rows = [r for r in _search_inventory_items(self.db, barcode[1], limit=INVENTORY_RESULT_LIMIT + 1)
                        if (r.barcode or "").casefold() == barcode[1].casefold()]
        else:
            rows = _search_inventory_items(self.db, query, limit=INVENTORY_RESULT_LIMIT + 1)
        if description:
            from .ops_mcp import _inventory_item_matches_query
            rows = [row for row in rows if _inventory_item_matches_query(row, description)]
        self.sources["Degen inventory"] = "/inventory"
        listed = rows[:INVENTORY_RESULT_LIMIT]
        sellable = [row for row in listed if _sellable(row)]
        on_hold = [row for row in listed if row.status == INVENTORY_HELD]
        gone = [row for row in listed if not _sellable(row) and row.status != INVENTORY_HELD]
        # A barcode or certificate identifies a particular copy, even after it sells.
        exact = bool(cert or barcode or any(query.strip().casefold() in {
            (r.cert_number or "").casefold(), (r.barcode or "").casefold()} for r in listed))
        in_stock = {_identity_key(row) for row in sellable}
        gone_items = {}
        for row in gone:
            identity = _identity_key(row)
            if exact:
                gone_items[row.id] = row
            elif identity not in in_stock:
                gone_items.setdefault(identity, row)
        more = len(rows) > INVENTORY_RESULT_LIMIT
        sold_dates = {}
        if gone_items and not exact:
            # One query for all alternative copies and one for sale dates,
            # independent of the number of distinct products on this page.
            matching = or_(*(and_(*_same_item(row)) for row in gone_items.values()))
            copies = select(InventoryItem).where(
                InventoryItem.archived_at.is_(None), matching,
                InventoryItem.status.in_(SELLABLE_STATUSES), InventoryItem.quantity > 0,
            ).order_by(InventoryItem.id).execution_options(yield_per=100)
            cursor = self.db.exec(copies)
            try:
                for copy in cursor:
                    in_stock.add(_identity_key(copy))
                    if len(sellable) < INVENTORY_RESULT_LIMIT:
                        sellable.append(copy)
                    else:
                        more = True
                        if gone_items.keys() <= in_stock:
                            break
            finally:
                cursor.close()
            if gone_items.keys() - in_stock:
                columns = [getattr(InventoryItem, name) for name in (*IDENTITY_COLUMNS, "condition")]
                sales = select(*columns, func.max(InventoryItem.sold_at)).where(
                    InventoryItem.archived_at.is_(None), matching,
                    InventoryItem.status == INVENTORY_SOLD).group_by(*columns)
                for sale in self.db.exec(sales):
                    key = _identity_key(sale)
                    if sale[-1] and _aware(sale[-1]) > _aware(sold_dates.get(key)):
                        sold_dates[key] = sale[-1]
        available = []
        for row in sellable:
            item = _inventory_identity(row)
            price, price_source = _inventory_effective_price(row)
            item.update({
                "quantity": row.quantity,
                "location": (row.location or "").strip() or "Ungrouped",
                "inventory_id": row.id,
                "sticker_price": price,
                "price_source": PRICE_SOURCE_LABELS.get(price_source, "no price set"),
            })
            available.append(item)
        held = []
        for row in on_hold:
            item = _inventory_identity(row)
            item.update({"quantity": row.quantity, "location": (row.location or "").strip() or "Ungrouped"})
            held.append(item)
        # Sold out: no copy left for sale. The date is the latest sale of any
        # copy of the item, never a price.
        sold_out = []
        for identity, row in gone_items.items():
            if identity in in_stock:
                continue
            item = _inventory_identity(row)
            if exact:
                item["copy_status"] = "This copy sold" if row.status == INVENTORY_SOLD else "This copy is unavailable"
                last_sold = row.sold_at if row.status == INVENTORY_SOLD else None
            else:
                # The latest sale belongs to the group, not necessarily this row.
                item.pop("cert_number", None)
                item.pop("barcode", None)
                last_sold = sold_dates.get(identity)
            item["last_sold_pacific"] = (_aware(last_sold).astimezone(PACIFIC).date().isoformat()
                                         if last_sold else None)
            sold_out.append(item)
        sold_out.sort(key=lambda item: item["last_sold_pacific"] or "", reverse=True)
        return {"query": query, "items": available, "on_hold": held, "sold_out": sold_out[:SOLD_OUT_LIMIT],
                "more": more or len(sold_out) > SOLD_OUT_LIMIT,
                "scope": ("items are for sale now. If more is true, results are partial. Sticker price is the manual list price, or the automatic price "
                          "when no list price is set. on_hold items are reserved for a customer and not for sale. "
                          "Sold-out items show only the date the last one sold. Cost and sale prices are not included.")}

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
