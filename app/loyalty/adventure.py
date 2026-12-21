"""Read-only binder. No card state is stored on the phone or written to the ledger."""
import json
import logging
import re
from datetime import timezone
from zoneinfo import ZoneInfo

from sqlalchemy import func, select

from .domain import timestamp
from .models import LoyaltyAccount, LoyaltyLedger, LoyaltyEntitlement, now_utc


def season(utc):
    if utc.tzinfo is None:
        utc = utc.replace(tzinfo=timezone.utc)
    local = utc.astimezone(ZoneInfo("America/Los_Angeles"))
    return f"{local.year}-Q{(local.month - 1) // 3 + 1}"


def event_receipts(shop, raw):
    """Comma-separated shop:trade-night:123 or shop:release-day:456, using Shopify order IDs."""
    receipts = {}
    for position, token in enumerate((raw or "").split(","), 1):
        if not token.strip():
            continue
        parts = token.strip().split(":")
        if (len(parts) != 3 or parts[0] != shop or parts[1] not in ("trade-night", "release-day")
                or not re.fullmatch(r"[1-9][0-9]{0,19}", parts[2])):
            logging.getLogger(__name__).warning("Invalid LOYALTY_EVENT_ORDERS entry %d ignored", position)
            continue
        receipts.setdefault(f"gid://shopify/Order/{parts[2]}", set()).add(parts[1])
    return receipts


def collection(engine, shop, customer, receipts=None, *, now=None):
    """Use purchase time, falling back to the first posting for legacy orders without processed_at."""
    gid = f"gid://shopify/Customer/{customer}"
    ledger, order, account = LoyaltyLedger, LoyaltyEntitlement, LoyaltyAccount
    net = (select(ledger.entitlement_id, ledger.account_id, func.min(ledger.created_at).label("first"),
                  func.sum(ledger.delta).label("points"))
             .select_from(ledger).join(account, account.id == ledger.account_id)
             .where(account.shop == shop, account.customer_id == gid, account.identity_hold.is_(False),
                    ledger.shop == shop, ledger.reason.notin_(("reward_redeemed", "reward_restored")))
             .group_by(ledger.entitlement_id, ledger.account_id).having(func.sum(ledger.delta) > 0)
             .subquery())
    query = (select(order.order_id, order.evidence_json, net.c.first, net.c.points)
             .join(net, order.id == net.c.entitlement_id)
             .where(order.shop == shop, order.customer_id == gid, order.account_id == net.c.account_id,
                    order.identity_hold.is_(False)))
    receipts = receipts or {}
    current = season(now or now_utc())
    totals = {current: 0}
    events = set()
    with engine.connect() as conn:
        for order_id, evidence, first, delta in conn.execute(query):
            parsed = json.loads(evidence)
            if not isinstance(parsed, dict):
                raise ValueError("invalid order evidence")
            key = season(timestamp(parsed["processed_at"]) if parsed.get("processed_at") else first)
            totals[key] = min(1000, totals.get(key, 0) + int(delta))
            if order_id in receipts:
                events.update(receipts[order_id])
    return {"current": current, "seasons": totals, "events": sorted(events)}
