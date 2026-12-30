"""Read-only deployment readiness for the features configured on this web process."""
from .schema import schema_ready
from .config import pilot_customers, pilot_matches_program, shop_domain, receiving_gates, processing_gates, posting_gates, policy_from_settings
from .customer_account import gates as customer_app_gates
from .levels import levels_gates
from .pos_auth import POSAccess
from .member_codes import gates as scan_gates
from .wallet import gates as wallet_gates
from .redemption import Redemptions
from .reward_policy import redemption_gates
from .service import Store


def ready(engine, settings, state):
    try:
        pilot_customers(settings)
    except ValueError:
        return False
    flags = ('loyalty_pos_read_enabled', 'loyalty_receiving_enabled',
             'loyalty_processing_enabled', 'loyalty_posting_enabled', 'loyalty_redemption_enabled',
             'loyalty_customer_app_enabled', 'loyalty_levels_enabled',
             'loyalty_native_app_enabled', 'loyalty_member_scan_enabled', 'loyalty_wallet_enrollment_enabled')
    if not any(getattr(settings, flag, False) for flag in flags):
        return True
    try:
        include_customer = bool(getattr(settings, 'loyalty_customer_app_enabled', False))
        if getattr(settings, 'loyalty_native_app_enabled', False) and (
            not include_customer or not getattr(settings, 'loyalty_pilot_enabled', False)
        ):
            return False
        uses_member_codes = (getattr(settings, 'loyalty_member_scan_enabled', False)
                             or getattr(settings, 'loyalty_wallet_enrollment_enabled', False))
        # Both discount paths check member closure, even for an attached POS ID.
        uses_discounts = (getattr(settings, 'loyalty_levels_enabled', False)
                          or getattr(settings, 'loyalty_redemption_enabled', False))
        if not schema_ready(engine, include_customer=include_customer or uses_member_codes or uses_discounts):
            return False
        if not pilot_matches_program(engine, settings): return False
        if include_customer and customer_app_gates(settings): return False
        if uses_member_codes and scan_gates(settings): return False
        if getattr(settings, 'loyalty_wallet_enrollment_enabled', False) and wallet_gates(settings): return False
        if getattr(settings, 'loyalty_levels_enabled', False) and levels_gates(settings): return False
        if settings.loyalty_pos_read_enabled:
            POSAccess.from_settings(settings); shop_domain(settings)
        if settings.loyalty_receiving_enabled and receiving_gates(settings): return False
        if settings.loyalty_processing_enabled:
            if processing_gates(settings): return False
            task = getattr(state, 'loyalty_task', None)
            if task is None or task.done(): return False
        if settings.loyalty_posting_enabled and posting_gates(settings): return False
        if settings.loyalty_processing_enabled or settings.loyalty_posting_enabled:
            rewards = Redemptions(Store(engine), policy_getter=lambda: policy_from_settings(settings))
            if not rewards.issuance_ready(settings.loyalty_shop_domain): return False
        if settings.loyalty_redemption_enabled and redemption_gates(settings): return False
        recovery = not redemption_gates(settings, issuing=False)
        if settings.loyalty_processing_enabled or recovery:
            from ..inventory.shopify import resolve_shopify_access_token
            if not resolve_shopify_access_token(settings): return False
        if recovery:
            task = getattr(state, 'loyalty_redemption_task', None)
            if task is None or task.done(): return False
        return True
    except Exception:
        # No configuration, customer data, or provider errors on public health.
        return False
