"""Spend-based membership levels from rolling 12-month eligible merchandise spend.

Customers start at Bronze on launch day via an explicit UTC LOYALTY_LEVELS_START_AT
cutoff so historical or shadow orders posted later never grant retroactive levels.
Cashiers exercise discretion on market-price vs. MSRP eligibility at checkout;
every POS authorization is atomically verified and logged in an append-only table.
"""
import calendar
from datetime import datetime, timezone
import json

from sqlalchemy import case, func
from sqlmodel import Session, select

from .config import pilot_allows, pilot_matches_session
from .domain import timestamp
from .member_codes import discount_blocked
from .models import LoyaltyAccount, LoyaltyEntitlement, LoyaltyLedger, LoyaltyLevelDiscountAudit, now_utc
from .queries import purchase_under_reversal
from .reward_policy import PROGRAM
from .wallet import _write_transaction


class LevelEvidenceError(ValueError):
    pass


class LevelDiscountBlocked(ValueError):
    pass


def _load_levels():
    raw = PROGRAM.get('levels')
    if not isinstance(raw, list) or not raw:
        raise ValueError('loyalty_levels_program_invalid')
    levels = []
    seen = set()
    prev_threshold = -1
    for idx, entry in enumerate(raw):
        if not isinstance(entry, list) or len(entry) != 3:
            raise ValueError('loyalty_levels_program_invalid')
        name, threshold, rate_bps = entry
        if (not isinstance(name, str) or not name or len(name) > 20 or name in seen
                or isinstance(threshold, bool) or not isinstance(threshold, int)
                or isinstance(rate_bps, bool) or not isinstance(rate_bps, int)
                or not 0 <= rate_bps <= 1000):
            raise ValueError('loyalty_levels_program_invalid')
        if idx == 0 and threshold != 0:
            raise ValueError('loyalty_levels_program_invalid')
        if threshold <= prev_threshold:
            raise ValueError('loyalty_levels_program_invalid')
        seen.add(name)
        prev_threshold = threshold
        levels.append((name, threshold, rate_bps))
    return tuple(levels)


# (name, spend threshold in cents, discount rate in basis points)
LEVELS = _load_levels()


def levels_gates(settings) -> list[str]:
    """Reasons spend levels cannot run; empty when they may run."""
    if not getattr(settings, 'loyalty_levels_enabled', False):
        return ['levels_disabled']
    reasons = []
    raw_start = getattr(settings, 'loyalty_levels_start_at', '') or ''
    try:
        if not raw_start:
            raise ValueError()
        timestamp(raw_start)
    except ValueError:
        reasons.append('levels_start_at_unset')
    return reasons


def levels_start_at(settings) -> datetime:
    raw = getattr(settings, 'loyalty_levels_start_at', '') or ''
    if not raw:
        raise ValueError('levels_start_at_unset')
    return timestamp(raw)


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


def customer_level_in_session(session: Session, shop: str, customer: str, *, start_at: datetime, now=None) -> dict:
    """Compute rolling 12-month eligible spend inside the caller's transaction."""
    now = now or datetime.now(timezone.utc)
    previous_year = now.year - 1
    rolling_start = now.replace(year=previous_year, day=min(now.day, calendar.monthrange(previous_year, now.month)[1]))
    effective_start = max(rolling_start, start_at)
    rows = select(LoyaltyEntitlement.net_cents, LoyaltyEntitlement.evidence_json).where(
        LoyaltyEntitlement.shop == shop,
        LoyaltyEntitlement.customer_id == f'gid://shopify/Customer/{customer}',
        LoyaltyEntitlement.status == 'eligible',
        LoyaltyEntitlement.net_cents > 0,
        ~purchase_under_reversal(),
        LoyaltyEntitlement.manual_hold.is_(False),
        LoyaltyEntitlement.identity_hold.is_(False),
    )
    spend = 0
    for cents, evidence in session.exec(rows):
        try:
            parsed = json.loads(evidence)
            if not isinstance(parsed, dict):
                raise ValueError('evidence_not_object')
            processed = parsed.get('processed_at')
            if not processed:
                raise ValueError('missing_processed_at')
            processed_at = timestamp(processed)
        except (TypeError, ValueError) as exc:
            raise LevelEvidenceError('invalid_level_evidence') from exc
        if effective_start < processed_at <= now:
            spend += int(cents)
    return level_details(spend)


def customer_level(engine, shop: str, customer: str, *, start_at: datetime, now=None) -> dict:
    """Read-only level snapshot for a customer."""
    with Session(engine) as session:
        return customer_level_in_session(session, shop, customer, start_at=start_at, now=now)


def _account_flags_in_session(session: Session, shop: str, customer: str) -> tuple[bool, bool]:
    """Check needs_review and updates_pending inside the caller's transaction."""
    gid = f'gid://shopify/Customer/{customer}'
    account_hold = session.exec(
        select(LoyaltyAccount.id).where(
            LoyaltyAccount.shop == shop,
            LoyaltyAccount.customer_id == gid,
            LoyaltyAccount.identity_hold.is_(True),
        )
    ).first() is not None
    balance = session.exec(
        select(func.coalesce(func.sum(LoyaltyLedger.delta), 0))
        .join(LoyaltyAccount, LoyaltyLedger.account_id == LoyaltyAccount.id)
        .where(
            LoyaltyLedger.shop == shop,
            LoyaltyAccount.shop == shop,
            LoyaltyAccount.customer_id == gid,
        )
    ).one()
    review, pending = session.exec(
        select(
            func.coalesce(func.max(case(
                (LoyaltyEntitlement.status == 'review', 1),
                (LoyaltyEntitlement.identity_hold.is_(True), 1),
                else_=0,
            )), 0),
            func.coalesce(func.max(case(
                (LoyaltyEntitlement.status.in_(['pending', 'shadow']), 1),
                else_=0,
            )), 0),
        ).where(
            LoyaltyEntitlement.shop == shop,
            LoyaltyEntitlement.customer_id == gid,
        )
    ).one()
    needs_review = bool(review or account_hold or int(balance) < 0)
    updates_pending = bool(pending)
    return needs_review, updates_pending


def authorize_level_discount(
    engine,
    settings,
    shop: str,
    customer: str,
    session_hash: str,
    *,
    expected_level_name: str,
    expected_discount_bps: int,
    line_count: int,
    now=None,
    reauthorize=None,
) -> tuple[int, dict]:
    """Atomically verify eligibility, level match, and record an append-only authorization."""
    if not pilot_allows(settings, customer, now=now):
        raise LevelDiscountBlocked('account_not_eligible')
    if levels_gates(settings):
        raise ValueError('level_discount_unavailable')
    if not 1 <= int(line_count) <= 100 or not 1 <= int(expected_discount_bps) <= 1000:
        raise ValueError('invalid_level_discount')
    start_at = levels_start_at(settings)

    def work(session):
        gid = f'gid://shopify/Customer/{customer}'
        # Follow the earning worker's account lock order. A repeatable-read
        # snapshot taken before a lock wait can miss a completed revocation.
        session.exec(select(LoyaltyAccount.id).where(
            LoyaltyAccount.shop == shop, LoyaltyAccount.customer_id == gid,
        ).with_for_update()).first()
        if (discount_blocked(session, shop, gid, lock=True) or levels_gates(settings)
                or not pilot_allows(settings, customer, now=now) or not pilot_matches_session(session, settings)):
            raise LevelDiscountBlocked('account_not_eligible')
        needs_review, updates_pending = _account_flags_in_session(session, shop, customer)
        if needs_review or updates_pending:
            raise LevelDiscountBlocked('account_not_eligible')
        level = customer_level_in_session(session, shop, customer, start_at=start_at, now=now)
        if (level['rate_bps'] <= 0
                or level['name'] != expected_level_name
                or level['rate_bps'] != expected_discount_bps):
            raise LevelDiscountBlocked('level_mismatch')
        if reauthorize is not None:
            reauthorize()
        # Construct fresh ORM row inside work() so contention retries never reuse detached state.
        row = LoyaltyLevelDiscountAudit(
            shop=shop,
            customer_id=f'gid://shopify/Customer/{customer}',
            session_hash=session_hash,
            level_name=level['name'],
            discount_bps=level['rate_bps'],
            line_count=int(line_count),
            created_at=now_utc(),
        )
        session.add(row)
        session.flush()
        return row.id, level

    return _write_transaction(engine, work)
