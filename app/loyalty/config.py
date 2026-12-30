"""Policy/activation gates. Unset business decisions are never synthesized."""
import re
from .domain import Policy, Review, active_customers, gid, timestamp


def _pilot(settings):
    """Keep the launch list separate from reviewed additions, including future dates."""
    enabled = getattr(settings, 'loyalty_pilot_enabled', False)
    raw = getattr(settings, 'loyalty_pilot_customer_ids', None)
    additions = getattr(settings, 'loyalty_pilot_enrollments', None)
    if enabled is False and raw is None and additions is None:
        return None, ()
    if enabled is not True or not isinstance(raw, str) or len(raw) > 512:
        raise Review('invalid_pilot_configuration')
    ids = [part.strip() for part in raw.split(',')]
    dated = []
    if additions is not None:
        if not isinstance(additions, str) or len(additions) > 1024:
            raise Review('invalid_pilot_configuration')
        try:
            launch = getattr(settings, 'loyalty_launch_at', None)
            if not isinstance(launch, str) or not launch.endswith(('Z', '+00:00')):
                raise Review('invalid_pilot_configuration')
            previous = timestamp(launch)
            for entry in additions.split(','):
                value, _, date = entry.strip().partition('@')
                if not re.fullmatch(r'[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z', date):
                    raise Review('invalid_pilot_configuration')
                cutoff = timestamp(date)
                if cutoff < previous:
                    raise Review('invalid_pilot_configuration')
                dated.append((value, cutoff))
                previous = cutoff
        except (Review, OverflowError):
            raise Review('invalid_pilot_configuration') from None
    all_ids = ids + [value for value, _ in dated]
    if len(all_ids) > 20 or len(set(all_ids)) != len(all_ids) or any(
        not re.fullmatch(r'[1-9][0-9]{0,15}', v) or int(v) > 9007199254740991 for v in all_ids
    ):
        raise Review('invalid_pilot_configuration')
    return (frozenset(gid('Customer', v) for v in ids),
            tuple((gid('Customer', v), cutoff) for v, cutoff in dated))


def pilot_customers(settings, *, now=None):
    """None means unrestricted. Never interpret malformed pilot settings as unrestricted."""
    return active_customers(*_pilot(settings), now=now)


def pilot_matches_program(engine, settings):
    """Check the current shop's pin without creating or migrating program state."""
    from sqlmodel import Session
    with Session(engine) as session:
        return pilot_matches_session(session, settings)


def pilot_matches_session(session, settings):
    from sqlmodel import select
    from .models import LoyaltyReconciliation
    try:
        _pilot(settings)
        shop = shop_domain(settings)
        pin = session.exec(select(LoyaltyReconciliation.policy_hash).where(
            LoyaltyReconciliation.shop == shop)).first()
        return not pin or policy_from_settings(settings).accepts_pin(pin)
    except (Review, AttributeError):
        return False


def pilot_allows(settings, customer, *, now=None):
    try:
        allowed = pilot_customers(settings, now=now)
        return allowed is None or gid('Customer', customer) in allowed
    except Review:
        return False


def shop_domain(settings):
    value=settings.loyalty_shop_domain
    if not re.fullmatch(r'[a-z0-9][a-z0-9-]*\.myshopify\.com', value or ''):
        raise Review('loyalty_shop_unset')
    if value != settings.shopify_store_domain:
        raise Review('loyalty_transport_shop_mismatch')
    return value


def policy_from_settings(settings):
    domain=shop_domain(settings)
    if not settings.loyalty_location_ids or not settings.loyalty_launch_at:
        raise Review('loyalty_policy_unset')
    launch=timestamp(settings.loyalty_launch_at)
    if not settings.loyalty_launch_at.endswith(('Z','+00:00')):
        raise Review('loyalty_launch_must_be_utc')
    locations=frozenset(gid('Location',s.strip()) for s in settings.loyalty_location_ids.split(','))
    return Policy(domain,gid('Shop',settings.loyalty_shop_id),locations,launch,*_pilot(settings))


def receiving_gates(settings):
    reasons=[]
    if not settings.loyalty_receiving_enabled: reasons.append('receiving_disabled')
    try: shop_domain(settings); gid('Shop',settings.loyalty_shop_id)
    except Review as exc: reasons.append(str(exc))
    if not settings.shopify_webhook_secret: reasons.append('webhook_secret_unset')
    if not settings.loyalty_receipt_retention_days: reasons.append('receipt_retention_unset')
    return reasons


def processing_gates(settings):
    reasons=[]
    if not settings.loyalty_processing_enabled: reasons.append('processing_disabled')
    try: policy_from_settings(settings)
    except Review as exc: reasons.append(str(exc))
    if not settings.loyalty_read_access_verified: reasons.append('read_access_unverified')
    if not settings.loyalty_evidence_retention_days: reasons.append('evidence_retention_unset')
    if settings.loyalty_budget_cents is None: reasons.append('spending_budget_unset')
    return reasons


def posting_gates(settings):
    reasons=processing_gates(settings)
    if not settings.loyalty_posting_enabled: reasons.append('posting_disabled')
    if not settings.loyalty_exception_owner.strip(): reasons.append('exception_owner_unset')
    if not settings.loyalty_ledger_retention_days: reasons.append('ledger_retention_unset')
    if not settings.loyalty_backup_retention_days: reasons.append('backup_retention_unset')
    return reasons
