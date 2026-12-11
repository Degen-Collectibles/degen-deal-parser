"""Spend-based membership levels from rolling 12-month eligible merchandise spend.

Customers start at Bronze on launch day (no historical backfill of shadow or
pre-launch orders). Cashiers exercise discretion on market-price vs. MSRP
eligibility at checkout; every applied level discount is audited server-side.
"""
import calendar
from datetime import datetime, timedelta, timezone
import json

from sqlmodel import Session, select

from .domain import timestamp
from .models import LoyaltyEntitlement, LoyaltyLevelDiscountAudit, now_utc
from .reward_policy import PROGRAM
from .wallet import _write_transaction

# (name, spend threshold in cents, discount rate in basis points)
LEVELS = tuple(tuple(level) for level in PROGRAM['levels'])


def level_details(spend_cents: int) -> dict:
    spend = max(0, int(spend_cents))
    index = max(i for i, (_, threshold, _) in enumerate(LEVELS) if spend >= threshold)
    name, threshold, rate_bps = LEVELS[index]
    following = LEVELS[index + 1] if index + 1 < len(LEVELS) else None
    return {
        'name': name,
        'percent': rate_bps / 100,
        'rate_bps': rate_bps,
        'spend': spend,
        'threshold': threshold,
        'next_name': following[0] if following else None,
        'remaining': following[1] - spend if following else 0,
    }


def customer_level(engine, shop: str, customer: str, now=None) -> dict:
    """Compute a customer's current level from settled eligible POS spend in the rolling 12 months."""
    now = now or datetime.now(timezone.utc)
    previous_year = now.year - 1
    start = now.replace(year=previous_year, day=min(now.day, calendar.monthrange(previous_year, now.month)[1]))
    # Bounded SQL pre-filter keeps lookups fast as history grows; 7-day buffer
    # accommodates delayed canonical reads before exact processed_at filtering.
    created_floor = (start - timedelta(days=7)).replace(tzinfo=None)
    rows = select(LoyaltyEntitlement.net_cents, LoyaltyEntitlement.evidence_json).where(
        LoyaltyEntitlement.shop == shop,
        LoyaltyEntitlement.customer_id == f'gid://shopify/Customer/{customer}',
        LoyaltyEntitlement.status == 'eligible',
        LoyaltyEntitlement.net_cents > 0,
        LoyaltyEntitlement.manual_hold.is_(False),
        LoyaltyEntitlement.identity_hold.is_(False),
        LoyaltyEntitlement.created_at >= created_floor,
    )
    spend = 0
    with Session(engine) as session:
        for cents, evidence in session.exec(rows):
            processed = json.loads(evidence).get('processed_at')
            if processed and start < timestamp(processed) <= now:
                spend += int(cents)
    return level_details(spend)


def record_level_discount(engine, shop: str, customer: str, session_hash: str, level: dict, line_count: int) -> int:
    """Record a server-side audit entry for a cashier-authorized POS level discount."""
    rate_bps = int(level.get('rate_bps', round(float(level['percent']) * 100)))
    if not 1 <= rate_bps <= 1000 or not 1 <= int(line_count) <= 100:
        raise ValueError('invalid_level_discount')
    row = LoyaltyLevelDiscountAudit(
        shop=shop,
        customer_id=f'gid://shopify/Customer/{customer}',
        session_hash=session_hash,
        level_name=str(level['name']),
        discount_bps=rate_bps,
        line_count=int(line_count),
        created_at=now_utc(),
    )

    def work(session):
        session.add(row)
        session.flush()
        return row.id

    return _write_transaction(engine, work)
