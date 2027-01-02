"""Reservations and order-backed redemption entries in the existing immutable ledger.

Network evidence is obtained by the server-side provider, never supplied by POS.
An expired code is NOT proof of an abandoned sale (offline orders can arrive late).
Uncertain cancellations stay held for reviewed reconciliation.
"""
from datetime import timedelta
import asyncio
import json
import re
from uuid import uuid4
from sqlalchemy import func, or_, and_
from sqlmodel import Session, select
from .domain import gid, fingerprint
from .models import LoyaltyAccount as Account, LoyaltyEntitlement as Entitlement
from .models import LoyaltyInbox, LoyaltyLedger as Ledger, LoyaltyRedemption as Redemption
from .service import dump, naive, insert_missing, canonical_evidence, pin_program
from .queries import purchase_under_reversal
from .reward_policy import Reward
from .member_codes import discount_blocked

HOLD_STATES = ('reserved', 'ready', 'cancelling', 'review')
REWARD_REASONS = ('reward_redeemed', 'reward_restored')
# Failures raised before any order is observed, so no order-backed remedy exists.
CONFLICT_REASONS = ('reward_discount_conflict', 'order_identity_mismatch', 'multiple_reward_orders_review')
CONFLICT_PREFIX = 'conflict:'
# Terminal administrator decision. Kept in review_cause so the queue can skip it.
OVERRIDDEN = 'administrator_override'


def overridden(row):
    return getattr(row, 'review_cause', '') == OVERRIDDEN


def conflict_error(reason, order_ids=()):
    """Attach discovered order IDs as a hint for administrators only."""
    error = RedemptionError(reason)
    ids = []
    for value in list(order_ids)[:2]:
        try: ids.append(gid('Order', value).rsplit('/', 1)[-1])
        except ValueError: pass
    error.matched_orders = ids
    return error


def conflict_details(row):
    """(cause, matched order IDs) for an unspent reward stuck before observation."""
    if (row.state != 'review' or row.debit_ledger_id or row.restore_ledger_id or row.order_id
            or row.observed_order_json != '{}' or row.evidence_json != '{}' or row.manual_decision_hash):
        return None
    cause, _, ids = (row.review_cause or '').removeprefix(CONFLICT_PREFIX).partition(':')
    if (row.review_cause or '').startswith(CONFLICT_PREFIX) and cause in CONFLICT_REASONS:
        return cause, [gid('Order', i) for i in ids.split(',') if i.isdigit()]
    if row.reason in CONFLICT_REASONS:
        return row.reason, []
    return None


def conflict_hash(row):
    # Excludes retry counters, which the worker advances continuously.
    return fingerprint(['reward-conflict', row.id, row.reason, row.review_cause, row.points,
                        row.expires_at.isoformat()])


def fully_refunded(row):
    from .domain import full_refund
    try:
        canonical = json.loads(row.observed_order_json)
        return bool(canonical) and full_refund(canonical)
    except (ValueError, TypeError, KeyError, AttributeError):
        return False


def blocking_review():
    # A posted debit has already consumed this reservation. Review remains
    # visible in Ops, but must not become a second hold on future purchases.
    # Account identity holds and disputed earning entitlements remain separate.
    return and_(Redemption.state.in_(HOLD_STATES), Redemption.debit_ledger_id.is_(None))


class RedemptionError(ValueError):
    pass


def available(s, account):
    balance = int(s.exec(select(func.coalesce(func.sum(Ledger.delta), 0)).where(
        Ledger.shop == account.shop, Ledger.account_id == account.id)).one())
    held = int(s.exec(select(func.coalesce(func.sum(Redemption.points), 0)).where(
        Redemption.shop == account.shop, Redemption.account_id == account.id,
        Redemption.state.in_(HOLD_STATES), Redemption.debit_ledger_id.is_(None))).one())
    return balance, held


def disputed_earnings(s, account):
    # Withhold only the affected purchase. Multiple deliveries for that order
    # must not subtract its earnings more than once or consume unrelated points.
    return int(s.exec(select(func.coalesce(func.sum(Entitlement.posted_points), 0)).where(
        Entitlement.account_id == account.id, Entitlement.shop == account.shop,
        Entitlement.posted_points > 0,
        or_(Entitlement.status.in_(('review', 'pending', 'shadow')), purchase_under_reversal()))).one())


def receipt_evidence_current(s, row, evidence):
    if evidence is None:
        return row.order_id is None
    refunds = {r['id'] for r in evidence.get('refunds', [])}
    updated = naive(evidence['updated_at']) if evidence.get('updated_at') else None
    receipts = s.exec(select(LoyaltyInbox).where(LoyaltyInbox.shop == row.shop,
        LoyaltyInbox.order_id == row.order_id))
    for receipt in receipts:
        event = json.loads(receipt.evidence_json)
        if event.get('refund_id') and event['refund_id'] not in refunds: return False
        if event.get('updated_at') and (updated is None or updated < naive(event['updated_at'])): return False
    return True


def _check_order_owner(order, account):
    # A purchase can have an observed Shopify customer before it ever earns
    # points. Never let settlement replace that identity, even after a refund.
    if (account.identity_hold or order.identity_hold
            or (order.account_id is not None and order.account_id != account.id)
            or (order.customer_id is not None and order.customer_id != account.customer_id)):
        raise RedemptionError('identity_review')


def _lock_checkout(session, shop, redemption_id):
    # Read only the key before waiting. A cached ORM instance would retain its
    # pre-lock state even when another transaction settled during the wait.
    match = (Redemption.shop == shop, Redemption.id == redemption_id)
    account_id = session.exec(select(Redemption.account_id).where(*match)).first()
    if account_id is None:
        raise RedemptionError('redemption_not_found')
    account = session.exec(select(Account).where(
        Account.shop == shop, Account.id == account_id).with_for_update()).one()
    row = session.exec(select(Redemption).where(
        *match, Redemption.account_id == account.id).with_for_update()).one()
    if row.customer_id != account.customer_id:
        raise RedemptionError('identity_review')
    return account, row


class Redemptions:
    def __init__(self, store, *, posting_allowed=lambda: True, policy_getter=None, issuance_allowed=lambda: True):
        self.store = store
        self.issuance_allowed = issuance_allowed
        self.posting_allowed = posting_allowed
        self.policy_getter = policy_getter

    def require_ready(self, shop, session=None, *, customer=None, pin=True, now=None):
        if not self.posting_allowed():
            raise RedemptionError('posting_paused')
        if self.policy_getter is None:
            return
        def check(s):
            from .models import LoyaltyReconciliation
            policy = self.policy_getter()
            if customer is not None and not policy.allows_customer(customer, now=now):
                raise RedemptionError('customer_unavailable')
            # Serialize with earning-policy updates before taking an account lock.
            if pin:
                insert_missing(s, LoyaltyReconciliation, dict(shop=shop), ['shop'])
            program = s.exec(select(LoyaltyReconciliation).where(
                LoyaltyReconciliation.shop == shop).with_for_update()).first()
            if not program or policy.shop_domain != shop:
                raise RedemptionError('program_policy_changed')
            if pin:
                if not pin_program(program, policy):
                    raise RedemptionError('program_policy_changed')
            elif not policy.accepts_pin(program.policy_hash):
                raise RedemptionError('program_policy_changed')
            elif customer is not None and not policy.for_order(program.policy_hash).allows_customer(customer, now=now):
                # An in-flight checkout must already belong to the pinned cohort.
                raise RedemptionError('customer_unavailable')
        if session is not None:
            check(session)
        else:
            self.store.transaction(check)

    def _issuable(self, s, reservation, *, now=None):
        """Revalidate under the same locks used by settlement. No provider I/O here."""
        if not self.issuance_allowed():
            raise RedemptionError('redemption_unavailable')
        self.require_ready(reservation.shop, s, customer=reservation.customer_id, pin=False, now=now)
        account, row = _lock_checkout(s, reservation.shop, reservation.id)
        if (row.account_id != reservation.account_id or row.customer_id != reservation.customer_id
                or row.session_hash != reservation.session_hash or row.code != reservation.code
                or row.eligibility_json != reservation.eligibility_json):
            raise RedemptionError('redemption_not_found')
        if row.state not in ('reserved', 'ready'):
            return row
        if account.identity_hold or discount_blocked(s, account.shop, account.customer_id, lock=True):
            raise RedemptionError('customer_unavailable')
        if not self.issuance_allowed():
            raise RedemptionError('redemption_unavailable')
        if row.order_id or row.debit_ledger_id:
            raise RedemptionError('redemption_not_ready')
        if naive(now) >= row.expires_at:
            raise RedemptionError('reward_expired')
        balance, held = available(s, account)
        if balance - disputed_earnings(s, account) < held:
            raise RedemptionError('insufficient_points')
        return row

    def issuance_snapshot(self, reservation, *, customer=None, session_hash=None):
        if ((customer is not None and gid('Customer', customer) != reservation.customer_id)
                or (session_hash is not None and session_hash != reservation.session_hash)):
            raise RedemptionError('redemption_not_found')
        return self.store.transaction(lambda s: self._issuable(s, reservation))

    def issuance_ready(self, shop):
        # Read-only status: never initialize or change program policy here.
        try:
            if not self.posting_allowed(): return False
            if self.policy_getter is None: return True
            from .models import LoyaltyReconciliation
            policy = self.policy_getter()
            with Session(self.store.engine) as s:
                program = s.exec(select(LoyaltyReconciliation).where(LoyaltyReconciliation.shop == shop)).first()
                return policy.shop_domain == shop and (not program or not program.policy_hash or policy.accepts_pin(program.policy_hash))
        except (ValueError, AttributeError):
            return False

    def observe(self, shop, id, evidence):
        """Persist server-verified identity before eligibility or ledger posting.

        This records the actual observation time, never a fabricated attachment
        time. First discovery outside the attachment window still needs review.
        """
        order_id = gid('Order', evidence['order_id'])
        def operation(s):
            row = s.exec(select(Redemption).where(Redemption.shop == shop, Redemption.id == id).with_for_update()).one()
            if overridden(row):
                return row.first_observed_at or naive()
            if evidence['customer_id'] != row.customer_id or evidence['code'] != row.code:
                raise RedemptionError('order_identity_mismatch')
            if row.order_id and row.order_id != order_id:
                raise RedemptionError('order_conflict')
            row.order_id = order_id
            if row.review_cause.startswith(CONFLICT_PREFIX): row.review_cause = ''
            if 'canonical_order' in evidence:
                canonical = canonical_evidence(evidence['canonical_order'])
                if canonical['id'] != order_id or canonical['customer_id'] != row.customer_id or canonical['test']:
                    raise RedemptionError('order_identity_mismatch')
                previous = json.loads(row.observed_order_json)
                if previous:
                    updated, old_updated = naive(canonical['updated_at']), naive(previous['updated_at'])
                    if updated < old_updated: raise RedemptionError('stale_order_snapshot')
                    if updated == old_updated and previous != canonical: raise RedemptionError('same_timestamp_conflict')
                row.observed_order_json = dump(canonical)
                if row.manual_decision_hash and row.manual_decision_hash != fingerprint(canonical) and not row.restore_ledger_id:
                    row.state = 'review'; row.reason = 'manual_reward_evidence_changed'
            if row.first_observed_at is None: row.first_observed_at = naive()
            s.add(row)
            return row.first_observed_at
        return self.store.transaction(operation)

    def overview(self, shop, customer):
        customer = gid('Customer', customer)
        with Session(self.store.engine) as s:
            account = s.exec(select(Account).where(Account.shop == shop, Account.customer_id == customer)).first()
            if not account:
                return dict(balance_points=0, reserved_points=0, available_points=0, needs_review=False)
            balance, held = available(s, account)
            disputed = disputed_earnings(s, account)
            review=s.exec(select(Redemption.id).where(Redemption.account_id==account.id,
                Redemption.state=='review', blocking_review()).limit(1)).first() is not None
            return dict(balance_points=balance, reserved_points=held,
                        available_points=max(0, balance-held-disputed), needs_review=account.identity_hold or balance < 0 or review or disputed > 0)

    def reserve(self, shop, customer, session_hash, request_key, reward, *, now=None, eligibility=None):
        customer = gid('Customer', customer)
        if not re.fullmatch(r'[A-Za-z0-9_-]{16,80}', request_key or ''):
            raise RedemptionError('invalid_request_key')
        if not re.fullmatch(r'[a-f0-9]{64}', session_hash or ''):
            raise RedemptionError('invalid_session')
        if eligibility is not None:
            from .reward_policy import variant_ids
            custom = eligibility.get('custom_sales') is True
            if (set(eligibility) != ({'requested', 'eligible', 'custom_sales'} if custom else {'requested', 'eligible'})
                or variant_ids(eligibility['requested'], allow_empty=custom) != eligibility['requested']
                or variant_ids(eligibility['eligible'], allow_empty=custom) != eligibility['eligible']
                or (custom and eligibility['requested'] != eligibility['eligible'])
                or not set(eligibility['eligible']) <= set(eligibility['requested'])):
                raise RedemptionError('invalid_variants')
        current = naive(now).replace(microsecond=0)
        def operation(s):
            if not self.issuance_allowed():
                raise RedemptionError('redemption_unavailable')
            self.require_ready(shop, s, customer=customer, now=now)
            account = s.exec(select(Account).where(Account.shop == shop, Account.customer_id == customer).with_for_update()).first()
            if not account or account.identity_hold or discount_blocked(s, shop, customer, lock=True):
                raise RedemptionError('customer_unavailable')
            if not self.issuance_allowed():
                raise RedemptionError('redemption_unavailable')
            previous = s.exec(select(Redemption).where(Redemption.shop == shop, Redemption.request_key == request_key)).first()
            if previous:
                if (previous.customer_id != customer or previous.session_hash != session_hash
                    or previous.points != reward.points
                    or (eligibility is not None and previous.eligibility_json != dump(eligibility))):
                    raise RedemptionError('request_key_conflict')
                return previous
            # One outstanding checkout per customer, including uncertain provider calls.
            active = s.exec(select(Redemption).where(Redemption.account_id == account.id,
                blocking_review())).first()
            if active:
                raise RedemptionError('redemption_already_pending')
            balance, held = available(s, account)
            if balance-held-disputed_earnings(s, account) < reward.points:
                raise RedemptionError('insufficient_points')
            row = Redemption(shop=shop, account_id=account.id, customer_id=customer,
                session_hash=session_hash, request_key=request_key, code='DEGEN-'+uuid4().hex.upper(),
                points=reward.points, discount_cents=reward.discount_cents,
                minimum_cents=reward.minimum_cents, rule_version=reward.version,
                eligibility_json=dump(eligibility or {}),
                created_at=current, expires_at=current+timedelta(minutes=30))
            s.add(row); s.flush()
            return row
        return self.store.transaction(operation)

    def get(self, shop, id, customer=None, session_hash=None):
        with Session(self.store.engine) as s:
            row = s.exec(select(Redemption).where(Redemption.shop == shop, Redemption.id == id)).first()
            if not row or (customer is not None and row.customer_id != gid('Customer', customer)) or (
                    session_hash is not None and row.session_hash != session_hash):
                raise RedemptionError('redemption_not_found')
            return row

    def owned_pending(self, shop, customer, session_hash):
        with Session(self.store.engine) as s:
            row=s.exec(select(Redemption).where(Redemption.shop==shop,
                Redemption.customer_id==gid('Customer',customer),Redemption.session_hash==session_hash,
                blocking_review()).order_by(Redemption.id.desc()).limit(1)).first()
            return dict(redemption_id=row.id,state=row.state,request_key=row.request_key,can_cancel=row.debit_ledger_id is None,
                points=row.points,discount_cents=row.discount_cents,minimum_cents=row.minimum_cents) if row else None

    def transition(self, shop, id, state, *, provider_id=None, reason='', now=None, reservation=None):
        allowed = {'ready': ('reserved', 'ready'), 'cancelling': ('reserved', 'ready', 'cancelling', 'review'),
                   'review': HOLD_STATES + ('committed',)}
        if state not in allowed:
            raise RedemptionError('invalid_transition')
        if state == 'ready':
            reservation = reservation or self.get(shop, id)
            if reservation.shop != shop or reservation.id != id:
                raise RedemptionError('redemption_not_found')

        def operation(s):
            if state == 'ready':
                # Funding verification and the ready transition must commit together.
                row = self._issuable(s, reservation, now=now)
            else:
                row = s.exec(select(Redemption).where(
                    Redemption.shop == shop, Redemption.id == id).with_for_update()).one()
            if row.state not in allowed[state] or overridden(row):
                return row
            # Deactivation waited on the provider. An observed sale or a debit
            # under this row lock supersedes an earlier inconclusive lookup.
            if (state == 'review' and reason == 'unused_code_requires_review'
                    and (row.order_id or row.debit_ledger_id)):
                return row
            if state == 'cancelling' and row.debit_ledger_id:
                raise RedemptionError('reward_already_spent')
            if state == 'ready' and (not provider_id or naive(now) >= row.expires_at):
                raise RedemptionError('reward_expired')
            if provider_id:
                gid('DiscountCodeNode', provider_id)
                if row.provider_id and row.provider_id != provider_id:
                    raise RedemptionError('provider_identity_changed')
                row.provider_id = provider_id
            row.state = state; row.reason = reason; row.checked_at = naive(now)
            s.add(row)
            return row
        return self.store.transaction(operation)

    def settle(self, shop, id, evidence, *, now=None):
        """Trusted provider snapshot. The API has no endpoint accepting this evidence."""
        if not self.posting_allowed():
            raise RedemptionError('posting_paused')
        current = naive(now)
        order_id = gid('Order', evidence['order_id'])
        def operation(s):
            if self.policy_getter is not None:
                from .models import LoyaltyReconciliation
                policy = self.policy_getter()
                program = s.exec(select(LoyaltyReconciliation).where(
                    LoyaltyReconciliation.shop == shop).with_for_update()).first()
                if not program or not program.policy_hash or not pin_program(program, policy):
                    raise RedemptionError('program_policy_changed')
            decided = s.exec(select(Redemption).where(Redemption.shop == shop, Redemption.id == id,
                                                      Redemption.review_cause == OVERRIDDEN)).first()
            if decided is not None: return decided
            # Same ordering as the earning worker: entitlement -> account -> reservation.
            insert_missing(s, Entitlement, dict(shop=shop, order_id=order_id), ['shop','order_id'])
            order = s.exec(select(Entitlement).where(Entitlement.shop == shop, Entitlement.order_id == order_id).with_for_update()).one()
            if self.policy_getter is not None and order.policy_hash and not policy.accepts_pin(order.policy_hash):
                raise RedemptionError('program_policy_changed')
            if order.lease_token and order.lease_until and order.lease_until > current:
                raise RedemptionError('order_busy')
            account, row = _lock_checkout(s, shop, id)
            if overridden(row):
                # Decided during this attempt. Roll back the entitlement insert.
                raise RedemptionError('reward_already_decided')
            if row.review_cause.startswith(CONFLICT_PREFIX): row.review_cause = ''
            if self.policy_getter is not None and not policy.for_order(order.policy_hash).allows_customer(
                    row.customer_id, now=now):
                raise RedemptionError('customer_unavailable')
            if row.manual_decision_hash and row.state != 'restored':
                if row.manual_decision_hash != fingerprint(json.loads(row.observed_order_json)):
                    raise RedemptionError('manual_reward_evidence_changed')
                return row
            if row.state == 'restored':
                if row.order_id != order_id: raise RedemptionError('order_conflict')
                return row
            released = row.state == 'cancelled' or row.review_cause == 'late_sale_after_reviewed_release' or row.reason == 'late_sale_after_reviewed_release'
            if row.order_id and row.order_id != order_id:
                raise RedemptionError('order_conflict')
            updated=naive(evidence['updated_at']) if evidence.get('updated_at') else current
            if row.order_updated_at and updated < row.order_updated_at:
                raise RedemptionError('stale_order_snapshot')
            if evidence['customer_id'] != row.customer_id or evidence['code'] != row.code:
                raise RedemptionError('order_identity_mismatch')
            if evidence['discount_cents'] != row.discount_cents or evidence['eligible_cents'] < row.minimum_cents:
                raise RedemptionError('order_discount_mismatch')
            if evidence['currency'] != 'USD' or evidence['stacked'] or evidence['test'] or not evidence['paid']:
                raise RedemptionError('order_not_eligible')
            _check_order_owner(order, account)
            order.account_id = account.id; order.customer_id = row.customer_id
            clean = {k:evidence[k] for k in ('order_id','customer_id','code','discount_cents','eligible_cents',
                                            'currency','stacked','test','paid','full_refund','partial_refund')}
            clean['reward'] = dict(points=row.points, version=row.rule_version)
            clean['resulting_points_semantics'] = 'purchase_earning_entitlement_only'
            clean.update({k:evidence[k] for k in ('basis_hash','refunds') if k in evidence})
            previous = json.loads(row.evidence_json)
            if previous:
                if row.order_updated_at == updated and previous != clean:
                    raise RedemptionError('same_timestamp_conflict')
                if previous.get('basis_hash') != clean.get('basis_hash'):
                    raise RedemptionError('original_basis_changed')
                refunds = {r['id']:r for r in clean.get('refunds', [])}
                if any(refunds.get(r['id']) != r for r in previous.get('refunds', [])):
                    raise RedemptionError('refund_history_changed')
                if previous['partial_refund'] and not (clean['partial_refund'] or clean['full_refund']):
                    raise RedemptionError('refund_history_changed')
            if order.basis_hash and clean.get('basis_hash') != order.basis_hash:
                raise RedemptionError('original_basis_changed')
            canonical = canonical_evidence(evidence['canonical_order']) if 'canonical_order' in evidence else None
            if canonical is not None:
                if order.source_updated_at and updated < order.source_updated_at:
                    raise RedemptionError('stale_order_snapshot')
                if order.source_updated_at == updated and order.evidence_hash and order.evidence_hash != fingerprint(canonical):
                    raise RedemptionError('same_timestamp_conflict')
                old_order = json.loads(order.evidence_json)
                incoming = {r['id']:r for r in canonical['refunds']}
                if any(incoming.get(r['id']) != r for r in old_order.get('refunds', [])):
                    raise RedemptionError('refund_history_changed')
                if row.debit_ledger_id and not previous.get('basis_hash') and not order.basis_hash:
                    raise RedemptionError('original_basis_changed')
            if evidence['full_refund'] and (order.manual_hold or order.identity_hold or order.status == 'review'):
                raise RedemptionError('earning_refund_review')
            if evidence['full_refund'] and order.posted_points:
                if not clean.get('basis_hash'):
                    raise RedemptionError('earning_refund_review')
                # Revoke purchase earnings under the same account/entitlement lock
                # before restoring the reward, irrespective of worker ordering.
                self.store.post(s, order, 0, 'refund', current,
                    business_key=f'redemption:{row.id}:earning_refund', proof=clean)
            if canonical is not None and evidence['full_refund']:
                # Fence older earning snapshots, including a delayed pre-refund
                # delivery after the reward worker revoked the purchase points.
                order.evidence_json = dump(canonical); order.evidence_hash = fingerprint(canonical)
                order.source_updated_at = updated; order.basis_hash = clean['basis_hash']
            def post(delta, reason):
                order.revision += 1
                entry = Ledger(shop=shop, account_id=account.id, entitlement_id=order.id,
                    revision=order.revision, business_key=f'redemption:{row.id}:{reason}', delta=delta,
                    resulting_points=order.posted_points, reason=reason, rule_version=row.rule_version,
                    evidence_hash=fingerprint(clean), evidence_json=dump(clean), created_at=current)
                s.add(entry); s.flush()
                return entry.id
            if not row.debit_ledger_id:
                row.debit_ledger_id = post(-row.points, 'reward_redeemed')
            row.order_id = order_id; row.state = 'committed'; row.reason = ''
            row.order_updated_at = updated
            row.evidence_json = dump(clean); row.failure_count = 0
            if row.first_observed_at is None:
                row.first_observed_at = naive(evidence['observed_at']) if evidence.get('observed_at') else current
            if evidence['full_refund'] and not row.restore_ledger_id:
                row.restore_ledger_id = post(row.points, 'reward_restored'); row.state = 'restored'
            elif evidence['partial_refund']:
                row.state = 'review'; row.reason = 'partial_refund_review'
            elif released:
                row.state = 'review'; row.reason = 'late_sale_after_reviewed_release'
            if row.state == 'review':
                row.review_cause = row.reason
                if row.resolved_evidence_hash == fingerprint(clean):
                    row.state = 'committed'; row.reason = 'administrator_retained_debit'
            row.checked_at = current
            s.add(order); s.add(row)
            return row
        return self.store.transaction(operation)

    def failed(self, shop, id, exc, generation=None):
        # Never persist arbitrary exception strings or provider response bodies.
        safe = {'manual_reward_evidence_changed', 'program_policy_changed', 'posting_paused', 'order_busy', 'order_changed_retry', 'stale_order_snapshot',
                'same_timestamp_conflict', 'original_basis_changed', 'refund_history_changed',
                'earning_refund_review', 'order_payment_or_refund_review', 'order_conflict',
                'order_identity_mismatch', 'order_discount_mismatch', 'order_not_eligible',
                'identity_review', 'gift_card_discount_review', 'non_merchandise_review',
                'multiple_reward_orders_review', 'reward_discount_conflict',
                'reward_eligibility_changed', 'reward_eligibility_unverified', 'custom_sale_excluded_items',
                'order_line_scope_unverified', 'ineligible_discount_review',
                'reward_pricing_unsupported'}
        reason = str(exc) if isinstance(exc, RedemptionError) and str(exc) in safe else 'provider_retry'
        transient = reason in ('program_policy_changed', 'posting_paused', 'provider_retry', 'order_busy', 'order_changed_retry', 'stale_order_snapshot')
        def operation(s):
            row = s.exec(select(Redemption).where(Redemption.shop == shop, Redemption.id == id).with_for_update()).one()
            if row.state == 'restored' or overridden(row): return
            if (reason in CONFLICT_REASONS and row.state in HOLD_STATES and not row.order_id
                    and not row.debit_ledger_id
                    and (not row.review_cause or row.review_cause.startswith(CONFLICT_PREFIX))):
                # row.reason keeps the first failure, which can hide this conflict.
                ids = [i for i in getattr(exc, 'matched_orders', ()) if isinstance(i, str) and i.isdigit()][:2]
                marker = f'{CONFLICT_PREFIX}{reason}:' + ','.join(ids)
                row.review_cause = marker if len(marker) <= 100 else f'{CONFLICT_PREFIX}{reason}:'
            if not transient and row.manual_decision_hash and row.manual_decision_hash == fingerprint(json.loads(row.observed_order_json)):
                # The explicit decision covers this qualification failure, but a
                # concurrent or unreflected receipt must remain pending.
                if generation == row.work_generation and receipt_evidence_current(s, row, json.loads(row.observed_order_json)):
                    row.acknowledged_generation = generation
                    row.failure_count = 0
                    s.add(row)
                return
            row.failure_count += 1; row.checked_at = naive()
            if row.work_generation == row.acknowledged_generation:
                row.work_generation += 1
            if row.state != 'cancelled' and reason not in ('posting_paused', 'program_policy_changed') and (not transient or (row.state != 'committed' and row.failure_count >= 8)):
                row.state = 'review'
            # A failed retry cannot erase a previously established review reason.
            if not row.reason or row.reason == 'provider_retry': row.reason = reason
            s.add(row)
        self.store.transaction(operation)

    def pending(self, shop, limit=10, *, history_seconds=21600, read_all_orders=False):
        if not 1 <= limit <= 100: raise ValueError('invalid_limit')
        if not 30 <= history_seconds <= 21600: raise ValueError('invalid_history_interval')
        current = naive()
        with Session(self.store.engine) as s:
            # Keep capacity for both active checkouts and later refunds. A large
            # historical ledger cannot put new reservations at the queue's tail.
            active = Redemption.state.in_(('reserved','ready','cancelling'))
            due_active = or_(Redemption.checked_at.is_(None), Redemption.checked_at < current-timedelta(seconds=30))
            due_history = or_(Redemption.checked_at.is_(None), Redemption.checked_at < current-timedelta(seconds=history_seconds),
                and_(Redemption.work_generation > Redemption.acknowledged_generation, due_active))
            quota = max(1, limit-limit//5)
            query = select(Redemption).where(Redemption.shop == shop)
            ordering = (Redemption.checked_at.asc().nullsfirst(), Redemption.id)
            rows = list(s.exec(query.where(active, due_active).order_by(*ordering).limit(quota)).all())
            if len(rows) < limit:
                rows += list(s.exec(query.where(~active, Redemption.state != 'restored',
                    Redemption.review_cause != OVERRIDDEN, due_history,
                    or_(read_all_orders, and_(Redemption.debit_ledger_id.is_(None), Redemption.state != 'cancelled'),
                        Redemption.created_at >= current-timedelta(days=60), Redemption.checked_at.is_(None),
                        Redemption.work_generation > Redemption.acknowledged_generation))
                    .order_by(*ordering).limit(limit-len(rows))).all())
            return rows

    def succeeded(self, shop, id, generation=None, evidence=None):
        def operation(s):
            row = s.exec(select(Redemption).where(Redemption.shop == shop, Redemption.id == id).with_for_update()).one()
            row.failure_count = 0
            # A new receipt during the read cannot be consumed by this attempt.
            # Also wait for the provider to reflect every pending refund/update.
            caught_up = receipt_evidence_current(s, row, evidence)
            if generation is not None and row.work_generation == generation and caught_up:
                row.acknowledged_generation = generation
            if row.state != 'review' and row.reason in ('provider_retry', 'posting_paused'):
                row.reason = ''
            s.add(row)
        self.store.transaction(operation)

    def checked(self, shop, id):
        def operation(s):
            row = s.exec(select(Redemption).where(Redemption.shop == shop, Redemption.id == id).with_for_update()).one()
            row.checked_at = naive()
            s.add(row)
        self.store.transaction(operation)

    def release_cancelled(self, shop, id):
        """Cashier cancelled at the register before any sale.

        Only called after the provider confirmed the code is deactivated, has
        never been used, and no order carries it. A sale that still surfaces
        later is debited by settle() and sent to review, so the worst case is
        one reward's value pending review, never a silent loss.
        """
        def operation(s):
            _, row = _lock_checkout(s, shop, id)
            if row.state == 'cancelled': return row
            if row.state != 'cancelling' or row.debit_ledger_id or row.order_id:
                raise RedemptionError('reservation_not_releasable')
            row.state = 'cancelled'; row.reason = 'cashier_cancelled_unused'; row.checked_at = naive()
            s.add(row)
            return row
        return self.store.transaction(operation)

    def release_reviewed(self, shop, id, reference, authorize):
        """Explicit administrator attestation; never called by POS or a timer."""
        from .ops import key
        from ..models import AuditLog
        key(reference)
        def operation(s):
            actor=authorize(s,'admin.loyalty.correct')
            _, row = _lock_checkout(s, shop, id)
            if row.state=='cancelled': return row.id
            if (row.state!='review' or row.reason!='unused_code_requires_review' or
                row.expires_at>naive() or row.debit_ledger_id or row.order_id):
                raise RedemptionError('reservation_not_releasable')
            row.state='cancelled';row.reason='administrator_verified_unused';s.add(row)
            s.add(AuditLog(actor_user_id=actor.id,action='loyalty.reward_release',
                resource_key='admin.loyalty.correct',details_json=dump(dict(shop=shop,
                redemption_id=row.id,points=row.points,reference=reference,
                attestation='all_registers_synced_and_no_sale_used_reward'))))
            return row.id
        return self.store.transaction(operation)

    def resolve_reviewed(self, shop, id, reference, authorize, *, expected_hash):
        """Acknowledge reviewed evidence while retaining the existing debit."""
        from .ops import key
        from ..models import AuditLog
        key(reference)
        def operation(s):
            actor = authorize(s, 'admin.loyalty.correct')
            _, row = _lock_checkout(s, shop, id)
            if row.manual_decision_hash: raise RedemptionError('reward_not_resolvable')
            if expected_hash != fingerprint(json.loads(row.evidence_json)):
                raise RedemptionError('stale_order_snapshot')
            if row.state == 'committed' and row.reason == 'administrator_retained_debit': return row.id
            if row.state != 'review' or not row.debit_ledger_id or not row.order_id or row.restore_ledger_id:
                raise RedemptionError('reward_not_resolvable')
            previous_reason = row.reason
            row.review_cause = row.review_cause or previous_reason
            row.resolved_evidence_hash = fingerprint(json.loads(row.evidence_json))
            row.state = 'committed'; row.reason = 'administrator_retained_debit'
            s.add(row)
            s.add(AuditLog(actor_user_id=actor.id, action='loyalty.reward_resolve',
                resource_key='admin.loyalty.correct', details_json=dump(dict(
                    shop=shop, redemption_id=id, reference=reference, previous_reason=previous_reason,
                    debit_ledger_id=row.debit_ledger_id, attestation='sale_and_refunds_reviewed_keep_reward_debit'))))
            return row.id
        return self.store.transaction(operation)

    def adjudicate_reviewed(self, shop, id, expected_hash, decision, reference, authorize):
        """Explicit admin exception. Never treats an ineligible sale as eligible.

        A restore also requires purchase earnings to have been reconciled to zero;
        this action cannot conceal an outstanding earning/refund discrepancy.
        """
        from .ops import key
        from ..models import AuditLog
        from .domain import full_refund
        key(reference)
        if decision not in ('debit', 'restore'): raise RedemptionError('invalid_decision')
        def operation(s):
            actor = authorize(s, 'admin.loyalty.correct')
            initial = s.exec(select(Redemption.order_id, Redemption.customer_id).where(
                Redemption.shop == shop, Redemption.id == id)).first()
            if initial is None or not initial.order_id: raise RedemptionError('reward_not_resolvable')
            self.require_ready(shop, s, customer=initial.customer_id)
            insert_missing(s, Entitlement, dict(shop=shop, order_id=initial.order_id), ['shop','order_id'])
            order = s.exec(select(Entitlement).where(Entitlement.shop == shop, Entitlement.order_id == initial.order_id).with_for_update()).one()
            account, row = _lock_checkout(s, shop, id)
            if row.order_id != initial.order_id or row.customer_id != initial.customer_id:
                raise RedemptionError('stale_order_snapshot')
            canonical = json.loads(row.observed_order_json)
            if not canonical or fingerprint(canonical) != expected_hash:
                raise RedemptionError('stale_order_snapshot')
            if (canonical['id'] != row.order_id or canonical['customer_id'] != row.customer_id
                or canonical['test'] or canonical['currency'] != 'USD'):
                raise RedemptionError('identity_review')
            _check_order_owner(order, account)
            if self.policy_getter is not None:
                policy = self.policy_getter()
                if canonical['shop_id'] != policy.shop_id or (order.policy_hash and not policy.accepts_pin(order.policy_hash)):
                    raise RedemptionError('program_policy_changed')
                if not policy.for_order(order.policy_hash).allows_customer(row.customer_id):
                    raise RedemptionError('customer_unavailable')
            if order.lease_token and order.lease_until and order.lease_until > naive():
                raise RedemptionError('order_busy')
            if row.manual_decision_hash == expected_hash and ((decision == 'debit' and row.debit_ledger_id and not row.restore_ledger_id)
                                                            or (decision == 'restore' and row.restore_ledger_id)):
                return row.id
            if row.state != 'review' or row.restore_ledger_id: raise RedemptionError('reward_not_resolvable')
            if sum(sum(line['discounts_cents']) for line in canonical['lines']) != row.discount_cents:
                raise RedemptionError('order_discount_mismatch')
            if canonical['financial_status'] not in ('PAID','PARTIALLY_REFUNDED','REFUNDED') or canonical['outstanding_cents'] != 0:
                raise RedemptionError('order_payment_or_refund_review')
            payments = [p for p in canonical['payments'] if p['kind'] in ('SALE','CAPTURE') and p['status'] == 'SUCCESS']
            if (not payments or len({p['id'] for p in payments}) != len(payments)
                or any(p['cents'] < 0 for p in payments)
                or sum(p['cents'] for p in payments) != canonical['received_cents']
                or canonical['received_cents'] not in (canonical['total_cents'], canonical['total_cents']+canonical['payment_rounding_cents'])):
                raise RedemptionError('order_payment_or_refund_review')
            if decision == 'restore':
                if not full_refund(canonical) or order.posted_points != 0:
                    raise RedemptionError('earning_refund_review')
            elif canonical['financial_status'] == 'REFUNDED':
                raise RedemptionError('order_payment_or_refund_review')
            order.account_id = account.id; order.customer_id = row.customer_id
            proof = dict(administrator_exception=True, order_id=row.order_id,
                observed_evidence_hash=expected_hash, canonical_order=canonical, decision=decision, reference=reference,
                points=row.points, rule_version=row.rule_version)
            def post(delta, reason):
                order.revision += 1
                entry = Ledger(shop=shop, account_id=account.id, entitlement_id=order.id,
                    revision=order.revision, business_key=f'redemption:{row.id}:{reason}', delta=delta,
                    resulting_points=order.posted_points, reason=reason, rule_version=row.rule_version,
                    evidence_hash=fingerprint(proof), evidence_json=dump(proof), created_at=naive())
                s.add(entry); s.flush(); return entry.id
            if not row.debit_ledger_id: row.debit_ledger_id = post(-row.points, 'reward_redeemed')
            if decision == 'restore': row.restore_ledger_id = post(row.points, 'reward_restored')
            # Keep exception earning under explicit review, including delayed
            # pre-refund snapshots arriving after an administrator restores points.
            if decision == 'restore':
                from .review import RESOLVED, canonical_or_none, is_resolved, materially_same
                resolved = canonical_or_none(json.loads(order.evidence_json), order.order_id) if is_resolved(order) else None
                # An administrator who already closed this exact refunded order at
                # zero points has nothing further to review.
                if resolved is None or not materially_same(resolved, canonical):
                    if not order.manual_hold or order.reason == RESOLVED: order.reason = 'reward_exception_manual_hold'
                    order.manual_hold = True; order.status = 'review'
            row.state = 'restored' if row.restore_ledger_id else 'committed'
            row.reason = 'administrator_exception_'+decision
            row.manual_decision_hash = expected_hash
            row.evidence_json = dump(proof)
            row.order_updated_at = naive(canonical['updated_at'])
            s.add(order); s.add(row)
            s.add(AuditLog(actor_user_id=actor.id, action='loyalty.reward_adjudicate',
                resource_key='admin.loyalty.correct', details_json=dump(dict(
                    shop=shop, redemption_id=id, decision=decision, reference=reference,
                    evidence_hash=expected_hash, debit_ledger_id=row.debit_ledger_id,
                    restore_ledger_id=row.restore_ledger_id))))
            return row.id
        return self.store.transaction(operation)

    def override_conflict(self, shop, id, expected_hash, decision, reference, authorize):
        """Final administrator decision for a reward stuck before any order was observed.

        The matched order is unverified and may belong to someone else, so a
        forfeit is charged against an existing purchase of the same account.
        Later reconciliation never revisits either decision.
        """
        from .ops import key
        from ..models import AuditLog
        key(reference)
        if decision not in ('forfeit', 'release'): raise RedemptionError('invalid_decision')
        def operation(s):
            actor = authorize(s, 'admin.loyalty.correct')
            initial = s.exec(select(Redemption.account_id, Redemption.customer_id).where(
                Redemption.shop == shop, Redemption.id == id)).first()
            if initial is None: raise RedemptionError('redemption_not_found')
            current = naive()
            anchor = None
            if decision == 'forfeit':
                # Same ordering as settlement: program -> entitlement -> account -> reservation.
                self.require_ready(shop, s, customer=initial.customer_id)
                funded = select(Ledger.id).where(Ledger.entitlement_id == Entitlement.id,
                    Ledger.account_id == initial.account_id, Ledger.reason.not_in(REWARD_REASONS)).exists()
                anchor = s.exec(select(Entitlement).where(Entitlement.shop == shop,
                    Entitlement.account_id == initial.account_id, Entitlement.customer_id == initial.customer_id,
                    Entitlement.identity_hold.is_(False), funded,
                    or_(Entitlement.lease_until.is_(None), Entitlement.lease_until <= current))
                    .order_by(Entitlement.id).limit(1).with_for_update()).first()
            account, row = _lock_checkout(s, shop, id)
            if row.account_id != initial.account_id: raise RedemptionError('stale_order_snapshot')
            if overridden(row):
                prior = json.loads(row.evidence_json)
                if prior.get('decision') == decision and prior.get('reviewed_hash') == expected_hash:
                    return row.id
                raise RedemptionError('reward_not_resolvable')
            details = conflict_details(row)
            if details is None: raise RedemptionError('reward_not_resolvable')
            if row.expires_at > current: raise RedemptionError('reward_not_expired')
            if conflict_hash(row) != expected_hash: raise RedemptionError('stale_order_snapshot')
            if account.identity_hold: raise RedemptionError('identity_review')
            cause, matched = details
            proof = dict(administrator_override=True, decision=decision, cause=cause, previous_reason=row.reason,
                matched_order_ids=matched, reviewed_hash=expected_hash, reference=reference,
                points=row.points, rule_version=row.rule_version)
            if decision == 'forfeit':
                if anchor is None: raise RedemptionError('no_ledger_anchor')
                if anchor.account_id != account.id or anchor.customer_id != account.customer_id or anchor.identity_hold:
                    raise RedemptionError('identity_review')
                proof.update(ledger_entitlement_id=anchor.id,
                             resulting_points_semantics='purchase_earning_entitlement_only')
                latest = s.exec(select(func.max(Ledger.revision)).where(Ledger.entitlement_id == anchor.id)).one()
                anchor.revision = max(anchor.revision, latest or 0) + 1
                entry = Ledger(shop=shop, account_id=account.id, entitlement_id=anchor.id,
                    revision=anchor.revision, business_key=f'redemption:{row.id}:reward_redeemed',
                    delta=-row.points, resulting_points=anchor.posted_points, reason='reward_redeemed',
                    rule_version=row.rule_version, evidence_hash=fingerprint(proof), evidence_json=dump(proof),
                    actor_user_id=actor.id, created_at=current)
                s.add(anchor); s.add(entry); s.flush()
                row.debit_ledger_id = entry.id
                row.state = 'committed'
            else:
                row.state = 'cancelled'
            row.reason = 'administrator_override_' + decision
            row.review_cause = OVERRIDDEN
            row.evidence_json = dump(proof)
            row.manual_decision_hash = fingerprint(proof)
            row.failure_count = 0
            row.acknowledged_generation = row.work_generation
            row.checked_at = current
            s.add(row)
            s.add(AuditLog(actor_user_id=actor.id, action='loyalty.reward_override',
                resource_key='admin.loyalty.correct', details_json=dump(dict(
                    shop=shop, redemption_id=id, decision=decision, cause=cause, reference=reference,
                    points=row.points, matched_order_ids=matched, debit_ledger_id=row.debit_ledger_id,
                    attestation='reward_usage_verified_in_shopify_final_decision'))))
            return row.id
        return self.store.transaction(operation)

    def retry_reviewed(self, shop, id, reference, authorize):
        from .ops import key
        from ..models import AuditLog
        key(reference)
        def operation(s):
            actor = authorize(s, 'admin.loyalty.reconcile')
            row = s.exec(select(Redemption).where(Redemption.shop == shop, Redemption.id == id).with_for_update()).first()
            if row is None: raise RedemptionError('redemption_not_found')
            if row.state != 'review': raise RedemptionError('reward_not_in_review')
            row.checked_at = None
            row.work_generation += 1
            if row.debit_ledger_id is None and row.order_id is None:
                # An administrator requested recovery of an unresolved hold.
                # Check for a sale first, then deactivate; never release here.
                row.state = 'cancelling'
            s.add(row)
            s.add(AuditLog(actor_user_id=actor.id, action='loyalty.reward_retry',
                resource_key='admin.loyalty.reconcile', details_json=dump(dict(
                    shop=shop, redemption_id=id, reference=reference))))
            return row.id
        return self.store.transaction(operation)


async def prepare(redemptions, provider, row):
    """Creation is recoverable by unique code after a crash/uncertain response."""
    if naive() >= row.expires_at: raise RedemptionError('reward_expired')
    if row.state not in ('reserved','ready'): raise RedemptionError('redemption_not_ready')
    async def issuance_check():
        current = await asyncio.to_thread(redemptions.issuance_snapshot, row)
        if current.state not in ('reserved', 'ready'):
            raise RedemptionError('redemption_not_ready')
    provider.issuance_check = issuance_check
    await issuance_check()
    provider_id = await provider.ensure_discount(row)
    return await asyncio.to_thread(redemptions.transition, row.shop, row.id, 'ready',
                                   provider_id=provider_id, reservation=row)


async def reconcile(redemptions, provider, row, *, allow_prepare=True, cashier_cancel=False):
    if overridden(row): return row
    try:
        result = await _reconcile(redemptions, provider, row, allow_prepare=allow_prepare, cashier_cancel=cashier_cancel)
        proof = json.loads(result.observed_order_json if result.manual_decision_hash else result.evidence_json) if result and result.evidence_json != '{}' else None
        if proof is not None and result.order_updated_at:
            proof['updated_at'] = result.order_updated_at.isoformat()+'Z'
        await asyncio.to_thread(redemptions.succeeded, row.shop, row.id, row.work_generation, proof)
        if result.state == 'ready':
            # A concurrent cashier may have cancelled while order_evidence awaited I/O.
            return await asyncio.to_thread(redemptions.get, row.shop, row.id)
        return result
    except Exception as exc:
        await asyncio.to_thread(redemptions.failed, row.shop, row.id, exc, row.work_generation)
        if isinstance(exc, RedemptionError) and str(exc) == 'reward_already_decided':
            return await asyncio.to_thread(redemptions.get, row.shop, row.id)
        raise


async def _reconcile(redemptions, provider, row, *, allow_prepare=True, cashier_cancel=False):
    async def observe(evidence):
        return await asyncio.to_thread(redemptions.observe, row.shop, row.id, evidence)
    provider.observation = observe
    evidence = await provider.order_evidence(row)
    if evidence is not None:
        return await asyncio.to_thread(redemptions.settle, row.shop, row.id, evidence)
    if row.order_id and row.state != 'restored':
        raise RedemptionError('order_changed_retry')
    if row.state in ('cancelled','committed','restored'): return row
    if row.state == 'review' and row.reason != 'unused_code_requires_review': return row
    if row.state == 'cancelling' or naive() >= row.expires_at or (not allow_prepare and row.state in ('reserved','ready')):
        # Never release based on usageCount/search absence: Shopify is asynchronous.
        await provider.deactivate(row)
        # A cashier's own cancel may release the hold, but only on positive
        # confirmation: the code is deactivated with zero uses, and a second
        # order search after deactivation still finds nothing. Expiry, admin
        # retries and the background worker never take this path.
        confirm = getattr(provider, 'confirmed_unused', None)
        if cashier_cancel and row.state == 'cancelling' and confirm is not None and await confirm(row):
            evidence = await provider.order_evidence(row)
            if evidence is not None:
                return await asyncio.to_thread(redemptions.settle, row.shop, row.id, evidence)
            return await asyncio.to_thread(redemptions.release_cancelled, row.shop, row.id)
        return await asyncio.to_thread(redemptions.transition, row.shop, row.id, 'review', reason='unused_code_requires_review')
    if row.state == 'reserved': return await prepare(redemptions, provider, row)
    return row
