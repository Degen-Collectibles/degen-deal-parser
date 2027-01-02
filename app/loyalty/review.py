"""Audited administrator exits from stuck order reviews and customer merge holds.

A resolution freezes one order at an administrator-chosen amount. It never
creates a first award, never moves an order to another customer, and only
holds while Shopify's evidence stays materially unchanged.
"""
import json
from sqlalchemy import or_
from sqlmodel import select
from .domain import Review, fingerprint, gid, whole
from .models import LoyaltyAccount, LoyaltyEntitlement, LoyaltyInbox, LoyaltyLedger, LoyaltyReconciliation, LoyaltyRedemption
from .ops import key
from .service import canonical_evidence, dump, insert_missing, naive, pin_program
from ..models import AuditLog

RESOLVED = 'review_resolved'
CHANGED = 'resolved_review_changed'
MAX_DELTA = 10000
REWARD_REASONS = ('reward_redeemed', 'reward_restored')
RESOLUTION_TOPIC = 'admin/resolve'
RELEASE_TOPIC = 'admin/release-hold'
# Read failures caused by the order's own contents. A resolved order was readable
# when it was decided, so these signal a change the baseline cannot cover.
UNREADABLE = ('unsupported_currency', 'mixed_money_evidence', 'money_incomplete', 'invalid_money',
              'invalid_integer_evidence', 'canonical_incomplete', 'transactions_incomplete',
              'returns_incomplete', 'line_classification_unverified', 'connection_page_limit',
              'refund_history_incomplete', 'refund_total_mismatch', 'refund_transactions_incomplete',
              'refund_rounding_mismatch')


def reopen_unverifiable(row, topic, reason):
    """Hold resolved points when a reversal or a changed order cannot be verified."""
    if row.posted_points > 0 and (topic in ('refunds/create', 'orders/cancelled') or reason in UNREADABLE):
        row.status = 'review'
        row.reason = CHANGED
        # Keeping points again requires a successful fresh read.
        row.observed_evidence_json = '{}'


def _load(raw):
    try:
        value = json.loads(raw)
    except (TypeError, ValueError):
        return {}
    return value if isinstance(value, dict) else {}


def canonical_or_none(value, order_id):
    """Return complete canonical evidence for this order, or None."""
    try:
        clean = canonical_evidence(value)
        if clean['id'] != order_id:
            return None
        naive(clean['updated_at'])
        return clean
    except (ValueError, TypeError, KeyError, AttributeError):
        return None


def materially_same(before, after):
    strip = lambda value: {k: v for k, v in value.items() if k != 'updated_at'}
    return strip(before) == strip(after)


def is_resolved(row):
    return bool(row.manual_hold and row.reason == RESOLVED and row.status in ('eligible', 'excluded'))


def is_managed(row):
    """Resolved orders, and resolved orders reopened for another look."""
    return is_resolved(row) or bool(row.manual_hold and row.status == 'review' and row.reason == CHANGED)


def _receipt_gap(event, clean):
    """Why a delivery suggests the canonical read is behind, if it does."""
    try:
        if event.get('refund_id') and event['refund_id'] not in {r['id'] for r in clean['refunds']}:
            return 'refund_not_visible'
        if event.get('updated_at') and naive(clean['updated_at']) < naive(event['updated_at']):
            return 'stale_canonical_read'
    except (ValueError, TypeError):
        return 'incomplete_evidence'
    return None


def recheck_resolved(s, row, lease, evidence, policy, program):
    """Compare a fresh read with the resolved evidence. Returns (inbox status, reason)."""
    clean = canonical_or_none(evidence, row.order_id)
    if clean is None:
        reopen_unverifiable(row, '', 'canonical_incomplete')
        return 'review', 'incomplete_evidence'
    if lease.shop != policy.shop_domain or not pin_program(program, policy):
        return 'review', 'program_policy_changed'
    if clean['shop_id'] != policy.shop_id:
        return 'review', 'shop_mismatch'
    try:
        original_policy = policy.for_order(row.policy_hash)
    except Review:
        return 'review', 'program_policy_changed'
    updated = naive(clean['updated_at'])
    if row.source_updated_at and updated < row.source_updated_at:
        # An older snapshot says nothing new about the order.
        return 'review', 'stale_canonical_read'
    row.policy_hash = original_policy.digest()
    baseline = canonical_or_none(_load(row.evidence_json), row.order_id) if row.evidence_hash else None
    observed = dump(clean)
    event = lease.evidence or {}
    gap = _receipt_gap(event, clean)
    claimed = event.get('customer_id')
    if claimed and claimed != clean['customer_id'] and (row.posted_points or claimed != row.customer_id):
        row.identity_hold = True
        gap = gap or 'identity_reassignment'
    if baseline is not None:
        if clean['customer_id'] != baseline['customer_id']:
            row.identity_hold = True
    elif row.customer_id and clean['customer_id'] != row.customer_id:
        row.identity_hold = True
    row.observed_evidence_json = observed
    if is_resolved(row) and baseline is not None and not gap and materially_same(baseline, clean):
        row.evidence_json = observed
        row.evidence_hash = fingerprint(clean)
        row.source_updated_at = updated
        return 'done', RESOLVED
    # Keep the resolved baseline; the next administrator decision replaces it.
    row.status = 'review'
    row.reason = CHANGED
    return 'review', gap or CHANGED


def _lock_program(s, shop, policy=None):
    insert_missing(s, LoyaltyReconciliation, dict(shop=shop), ['shop'])
    program = s.exec(select(LoyaltyReconciliation).where(LoyaltyReconciliation.shop == shop).with_for_update()).one()
    if policy is not None and (policy.shop_domain != shop
                               or (program.policy_hash and not policy.accepts_pin(program.policy_hash))):
        raise Review('program_policy_changed')
    return program


def _replayed(s, shop, delivery_id, request):
    previous = s.exec(select(LoyaltyInbox).where(LoyaltyInbox.shop == shop,
                                                 LoyaltyInbox.delivery_id == delivery_id)).first()
    if previous is None:
        return False
    if previous.payload_hash != fingerprint(request):
        raise ValueError('request_key_conflict')
    return True


def _remember(s, shop, delivery_id, topic, request, current, *, order_id=None, reason='', **extra):
    # A completed admin receipt is unique per request key and exempt from
    # retention. It carries no delivery fields other workers interpret.
    s.add(LoyaltyInbox(shop=shop, delivery_id=delivery_id, topic=topic, order_id=order_id,
                       payload_hash=fingerprint(request), evidence_json=dump({**request, **extra}),
                       status='done', reason=reason, received_at=current, available_at=current,
                       completed_at=current))


def _account_query(row):
    if row.account_id:
        return select(LoyaltyAccount).where(LoyaltyAccount.id == row.account_id)
    if row.customer_id:
        return select(LoyaltyAccount).where(LoyaltyAccount.shop == row.shop,
                                            LoyaltyAccount.customer_id == row.customer_id)
    return None


def resolution_options(s, row, *, policy=None, account=None, current=None):
    """What an administrator may decide for this order. Shared by the action and the page."""
    current = current or naive()
    receipts = s.exec(select(LoyaltyInbox).where(
        LoyaltyInbox.shop == row.shop, LoyaltyInbox.order_id == row.order_id,
        or_(LoyaltyInbox.status != 'done', LoyaltyInbox.topic == RESOLUTION_TOPIC))
        .order_by(LoyaltyInbox.id)).all()
    parked = [r for r in receipts if r.status == 'review']
    events = [_load(r.evidence_json) for r in parked]
    busy = bool((row.lease_until and row.lease_until > current)
                or any(r.status in ('queued', 'processing') for r in receipts))

    clean = canonical_or_none(_load(row.observed_evidence_json), row.order_id)
    if clean is not None and ((policy is not None and clean['shop_id'] != policy.shop_id)
                              or (row.source_updated_at and naive(clean['updated_at']) < row.source_updated_at)):
        clean = None

    attachment = _load(row.attachment_json)
    identity = bool(row.identity_hold or row.reason == 'identity_reassignment'
                    or any(r.reason == 'identity_reassignment' for r in parked)
                    or any(r.topic == RESOLUTION_TOPIC and _load(r.evidence_json).get('identity_conflict')
                           for r in receipts))
    if clean is not None:
        seen = clean['customer_id']
        if (row.customer_id and seen != row.customer_id) or any(
                e.get('customer_id') and e['customer_id'] != seen for e in events):
            identity = True
    if attachment.get('customer_id') and row.customer_id and attachment['customer_id'] != row.customer_id:
        identity = True
    if account is not None and row.account_id and account.customer_id != row.customer_id:
        identity = True

    awarded = bool(row.account_id and row.basis_hash and (row.posted_points > 0 or s.exec(
        select(LoyaltyLedger.id).where(LoyaltyLedger.entitlement_id == row.id,
                                       LoyaltyLedger.reason.not_in(REWARD_REASONS)).limit(1)).first() is not None))

    limit = None
    if identity:
        limit = 'identity'
    elif not awarded:
        limit = 'never_awarded'
    elif clean is None or clean['customer_id'] != row.customer_id:
        limit = 'no_evidence'
    elif any(_receipt_gap(e, clean) for e in events):
        limit = 'outdated_evidence'
    else:
        limit = _reward_limit(s, row, clean)
    if limit is None and policy is not None:
        try:
            allowed = bool(row.policy_hash) and policy.for_order(row.policy_hash).allows_customer(row.customer_id)
        except Review:
            allowed = False
        if not allowed:
            limit = 'outside_pilot'

    ceiling = 0 if limit else max(row.candidate_points, row.posted_points)
    low = max(0, row.posted_points - MAX_DELTA)
    high = min(ceiling, row.posted_points + MAX_DELTA)
    return dict(evidence=clean, parked=parked, busy=busy, identity=identity, limit=limit,
                low=low, high=high, possible=low <= high,
                account_hold=bool(account is not None and account.identity_hold))


def _reward_limit(s, row, clean):
    reward = s.exec(select(LoyaltyRedemption).where(
        LoyaltyRedemption.shop == row.shop, LoyaltyRedemption.order_id == row.order_id)).first()
    if reward is None:
        return None
    if reward.restore_ledger_id:
        # Points on a restored reward's order stay withheld permanently.
        return 'reward_restored'
    seen = canonical_or_none(_load(reward.observed_order_json), row.order_id)
    if seen is not None and naive(seen['updated_at']) > naive(clean['updated_at']) and not materially_same(seen, clean):
        return 'outdated_evidence'
    if reward.review_cause == 'partial_refund_review':
        refunds = {r['id']: r for r in clean['refunds']}
        confirmed = _load(reward.evidence_json).get('refunds')
        if (not confirmed or any(refunds.get(r.get('id')) != r for r in confirmed)
                or (reward.order_updated_at and reward.order_updated_at > naive(clean['updated_at']))):
            return 'outdated_evidence'
    return None


def page_options(s, row, policy=None):
    query = _account_query(row)
    account = s.exec(query).first() if query is not None else None
    return resolution_options(s, row, policy=policy, account=account)


def resolve_review(store, shop, entitlement_id, expected_revision, evidence_hash, target,
                   request_key, reference, authorize, *, policy, posting_allowed=True):
    key(request_key); key(reference); whole(target); whole(expected_revision)
    if not isinstance(evidence_hash, str) or len(evidence_hash) != 64:
        raise ValueError('invalid_evidence_hash')
    current = naive()
    request = dict(entitlement_id=entitlement_id, expected_revision=expected_revision,
                   evidence_hash=evidence_hash, target_points=target, reference=reference)
    delivery_id = 'resolve:' + request_key

    def operation(s):
        actor = authorize(s, 'admin.loyalty.correct')
        # Same lock order as posting: program -> entitlement -> account.
        program = _lock_program(s, shop, policy)
        row = s.exec(select(LoyaltyEntitlement).where(LoyaltyEntitlement.id == entitlement_id,
                                                      LoyaltyEntitlement.shop == shop).with_for_update()).first()
        if row is None:
            raise ValueError('unknown_entitlement')
        if _replayed(s, shop, delivery_id, request):
            return row.id
        if row.policy_hash:
            policy.for_order(row.policy_hash)
        if row.revision != expected_revision:
            raise Review('revision_conflict')
        if row.lease_until and row.lease_until > current:
            raise Review('order_busy')
        if row.status != 'review' and not row.identity_hold:
            raise Review('order_not_in_review')
        if fingerprint(json.loads(row.observed_evidence_json)) != evidence_hash:
            raise Review('canonical_evidence_changed')
        query = _account_query(row)
        account = s.exec(query.with_for_update()).first() if query is not None else None
        options = resolution_options(s, row, policy=policy, account=account, current=current)
        if options['busy']:
            raise Review('order_busy')
        if options['account_hold']:
            raise Review('identity_merge_review')
        if target > 0 and options['limit']:
            raise Review({'identity': 'identity_reassignment', 'never_awarded': 'new_award_not_allowed',
                          'outside_pilot': 'outside_customer_pilot'}.get(options['limit'], 'evidence_not_usable'))
        if target > 0 and not program.policy_hash:
            raise Review('program_policy_changed')
        if not options['low'] <= target <= options['high']:
            raise ValueError('resolution_out_of_bounds')
        before, previous_reason, previous_hash = row.posted_points, row.reason, row.evidence_hash
        if target != before and not posting_allowed:
            raise Review('posting_paused')

        clean = options['evidence']
        if clean is not None:
            row.evidence_json = dump(clean)
            row.evidence_hash = fingerprint(clean)
            row.source_updated_at = naive(clean['updated_at'])
        if target != before:
            store.post(s, row, target, RESOLVED, current, business_key='resolution:' + request_key, actor=actor.id)
        else:
            row.revision += 1
        row.manual_hold = True
        row.identity_hold = False
        row.status = 'eligible' if target > 0 else 'excluded'
        row.reason = RESOLVED
        row.lease_token = None; row.lease_until = None
        s.add(row)
        for receipt in options['parked']:
            receipt.status = 'done'
            receipt.completed_at = receipt.completed_at or current
            receipt.lease_token = None; receipt.lease_until = None
            s.add(receipt)
        _remember(s, shop, delivery_id, RESOLUTION_TOPIC, request, current, order_id=row.order_id,
                  reason=RESOLVED, identity_conflict=options['identity'])
        s.add(AuditLog(actor_user_id=actor.id, action='loyalty.resolve_review', resource_key='admin.loyalty.correct',
                       details_json=dump({**request, 'shop': shop, 'order_id': row.order_id,
                                          'customer_id': row.customer_id, 'request_key': request_key,
                                          'before_points': before, 'previous_reason': previous_reason,
                                          'previous_evidence_hash': previous_hash,
                                          'resolved_evidence_hash': row.evidence_hash,
                                          'identity_conflict': options['identity'], 'revision': row.revision,
                                          'closed_receipts': len(options['parked'])})))
        s.flush()
        return row.id
    return store.transaction(operation)


def _merge_customers(receipt):
    ids = _load(receipt.evidence_json).get('merge_ids')
    if not isinstance(ids, list):
        return set()
    try:
        return {gid('Customer', value) for value in ids}
    except Review:
        return set()


def open_merges(s, shop):
    rows = s.exec(select(LoyaltyInbox).where(LoyaltyInbox.shop == shop, LoyaltyInbox.status == 'review',
                                             LoyaltyInbox.order_id.is_(None)).order_by(LoyaltyInbox.id)).all()
    return [(r, _merge_customers(r)) for r in rows]


def hold_token(account, merges):
    related = [r.id for r, customers in merges if account.customer_id in customers]
    return fingerprint(['identity-hold', account.id, account.customer_id, related])


def held_accounts(s, shop, customer=None, limit=50):
    query = select(LoyaltyAccount).where(LoyaltyAccount.shop == shop, LoyaltyAccount.identity_hold.is_(True))
    if customer:
        query = query.where(LoyaltyAccount.customer_id == customer)
    accounts = s.exec(query.order_by(LoyaltyAccount.id).limit(limit)).all()
    if not accounts:
        return []
    merges = open_merges(s, shop)
    result = []
    for account in accounts:
        related = [(r, c) for r, c in merges if account.customer_id in c]
        others = sorted({x for _, c in related for x in c} - {account.customer_id})
        result.append(dict(id=account.id, customer_id=account.customer_id, others=others,
                           received_at=related[-1][0].received_at if related else None,
                           token=hold_token(account, merges)))
    return result


def release_identity_hold(store, shop, account_id, expected_hash, attested, request_key, reference, authorize):
    key(request_key); key(reference)
    if attested is not True:
        raise ValueError('attestation_required')
    current = naive()
    request = dict(account_id=account_id, hold_hash=expected_hash, reference=reference)
    delivery_id = 'release-hold:' + request_key

    def operation(s):
        actor = authorize(s, 'admin.loyalty.correct')
        _lock_program(s, shop)
        account = s.exec(select(LoyaltyAccount).where(LoyaltyAccount.id == account_id,
                                                      LoyaltyAccount.shop == shop).with_for_update()).first()
        if account is None:
            raise ValueError('unknown_account')
        if _replayed(s, shop, delivery_id, request):
            return account.id
        if not account.identity_hold:
            raise Review('account_not_held')
        # Read after the account lock: a merge commits its receipt and hold together.
        merges = open_merges(s, shop)
        if hold_token(account, merges) != expected_hash:
            raise Review('identity_hold_changed')
        related = [r for r, customers in merges if account.customer_id in customers]
        account.identity_hold = False
        s.add(account)
        for receipt in related:
            receipt.status = 'done'; receipt.completed_at = current
            s.add(receipt)
        # Let orders paused only by this hold recalculate without waiting for a sweep.
        waiting = s.exec(select(LoyaltyEntitlement.id, LoyaltyEntitlement.order_id).where(
            LoyaltyEntitlement.shop == shop, LoyaltyEntitlement.customer_id == account.customer_id,
            LoyaltyEntitlement.status == 'review', LoyaltyEntitlement.reason == 'identity_merge_review',
            LoyaltyEntitlement.manual_hold.is_(False), LoyaltyEntitlement.identity_hold.is_(False))
            .order_by(LoyaltyEntitlement.id).limit(100)).all()
        for id, order_id in waiting:
            job = {'order_id': order_id, 'entitlement_id': id}
            insert_missing(s, LoyaltyInbox, dict(shop=shop, delivery_id=f'hold-recheck:{request_key}:{id}',
                topic='admin/hold-recheck', order_id=order_id, payload_hash=fingerprint(job),
                evidence_json=dump(job), received_at=current, available_at=current), ['shop', 'delivery_id'])
        _remember(s, shop, delivery_id, RELEASE_TOPIC, request, current, reason='identity_hold_released')
        s.add(AuditLog(actor_user_id=actor.id, action='loyalty.release_identity_hold',
                       resource_key='admin.loyalty.correct',
                       details_json=dump({**request, 'shop': shop, 'customer_id': account.customer_id,
                                          'request_key': request_key,
                                          'closed_receipt_ids': [r.id for r in related],
                                          'rechecked_orders': len(waiting),
                                          'attestation': 'merge_verified_in_shopify_and_points_stay_on_this_account'})))
        s.flush()
        return account.id
    return store.transaction(operation)
