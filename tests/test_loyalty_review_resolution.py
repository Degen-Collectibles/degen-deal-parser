"""Administrator exits from stuck order reviews, merge holds and reward conflicts."""
import asyncio
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from datetime import datetime, timedelta, timezone
import json
import re
from types import SimpleNamespace
from uuid import uuid4

import pytest
from sqlmodel import SQLModel, Session, select

from app.loyalty import ops as actions, redemption as ledger, redemption_shopify as provider_module, review
from app.loyalty.domain import Review, fingerprint
from app.loyalty.levels import LevelDiscountBlocked, authorize_level_discount
from app.loyalty.models import LoyaltyAccount, LoyaltyEntitlement, LoyaltyInbox, LoyaltyLedger, LoyaltyReconciliation, LoyaltyRedemption
from app.loyalty.queries import ledger_snapshot
from app.loyalty.redemption import Redemptions, RedemptionError, conflict_details, conflict_hash, reconcile
from app.loyalty.reward_policy import Reward
from app.loyalty.service import canonical_evidence, naive
from app.models import AuditLog, RolePermission, User
from test_loyalty_domain import order, refund, POLICY, SALE
from test_loyalty_ops import ops, login
from test_loyalty_pos import configuration
from test_loyalty_service import store

SHOP = POLICY.shop_domain
CUST = 'gid://shopify/Customer/3'
OTHER = 'gid://shopify/Customer/4'
V = 'gid://shopify/ProductVariant/11'
ADMIN = lambda *a: SimpleNamespace(id=None)


@pytest.fixture
def db(store):
    SQLModel.metadata.create_all(store.engine, tables=[User.__table__, AuditLog.__table__])
    return store


def at(minutes):
    return (SALE + timedelta(minutes=minutes)).isoformat()


def queue(db, oid, topic='orders/updated', now=SALE, **extra):
    return db.receive(SHOP, uuid4().hex, topic, dict(order_id=oid, **extra), 'a' * 64, now)


def earn(db, sale, now=SALE, **extra):
    queue(db, sale['id'], now=now, **extra)
    return db.finish(db.claim(SHOP, now=now), deepcopy(sale), POLICY, posting=True, now=now)


def ent(db, oid):
    with Session(db.engine) as s:
        return s.exec(select(LoyaltyEntitlement).where(LoyaltyEntitlement.order_id == oid)).one()


def change(db, model, id, **values):
    with Session(db.engine) as s:
        row = s.get(model, id)
        for k, v in values.items():
            setattr(row, k, v)
        s.add(row); s.commit()


def rows(db, model, *where):
    with Session(db.engine) as s:
        return s.exec(select(model).where(*where).order_by(model.id)).all()


def audits(db, action):
    return rows(db, AuditLog, AuditLog.action == action)


def digest(row):
    return fingerprint(json.loads(row.observed_evidence_json))


def resolve(db, oid, target, **kw):
    row = kw.pop('row', None) or ent(db, oid)
    args = dict(expected_revision=row.revision, evidence_hash=digest(row), request_key=uuid4().hex,
                reference='case-1', authorize=ADMIN, policy=POLICY)
    args.update(kw)
    return review.resolve_review(db, SHOP, row.id, args.pop('expected_revision'), args.pop('evidence_hash'),
                                 target, args.pop('request_key'), args.pop('reference'), args.pop('authorize'), **args)


def disputed(db, amount=5000, oid='gid://shopify/Order/20'):
    sale = order(amount, id=oid)
    earn(db, sale)
    sale.update(updated_at=at(1), financial_status='PARTIALLY_REFUNDED', refunds=[refund(1000, lines=[], adjustments=True)])
    earn(db, sale)
    assert ent(db, oid).reason == 'refund_allocation_unverified'
    return sale


def tier(db):
    settings = configuration(shopify_store_domain=SHOP, loyalty_shop_domain=SHOP, loyalty_location_ids='2',
                             loyalty_launch_at=POLICY.launch_at.isoformat(), loyalty_levels_enabled=True,
                             loyalty_levels_start_at=POLICY.launch_at.isoformat())
    return authorize_level_discount(db.engine, settings, SHOP, '3', 'a' * 64, expected_level_name='Silver',
                                    expected_discount_bps=250, line_count=1, now=SALE + timedelta(days=30))


def blocked(db):
    snapshot = ledger_snapshot(db.engine, SHOP, '3')[0]['needs_review']
    overview = Redemptions(db).overview(SHOP, CUST)['needs_review']
    try:
        tier(db); level = False
    except LevelDiscountBlocked:
        level = True
    return snapshot, overview, level


def deny(*_):
    raise PermissionError('denied')


# A. Order review resolution

def test_resolution_posts_delta_closes_receipts_and_unblocks_member(db):
    earn(db, order(150000))
    sale = disputed(db)
    row = ent(db, sale['id'])
    actions.correct(db, SHOP, row.id, row.revision, 45, 'k1', 'refund_review', 'case', ADMIN, policy=POLICY)
    earn(db, sale)
    assert blocked(db) == (True, True, True)
    resolve(db, sale['id'], 40, request_key='r1')
    row = ent(db, sale['id'])
    assert (row.status, row.reason, row.posted_points, row.manual_hold, row.identity_hold) == (
        'eligible', 'review_resolved', 40, True, False)
    assert row.evidence_hash == fingerprint(canonical_evidence(sale))
    assert json.loads(row.evidence_json) == canonical_evidence(sale)
    assert row.source_updated_at == naive(sale['updated_at'])
    entry = rows(db, LoyaltyLedger, LoyaltyLedger.business_key == 'resolution:r1')[0]
    assert (entry.delta, entry.reason, entry.evidence_hash) == (-5, 'review_resolved', row.evidence_hash)
    assert all(r.status == 'done' and r.completed_at for r in rows(db, LoyaltyInbox))
    details = json.loads(audits(db, 'loyalty.resolve_review')[0].details_json)
    assert (details['before_points'], details['target_points'], details['previous_reason']) == (45, 40, 'manual_correction_hold')
    assert blocked(db) == (False, False, False)
    assert Redemptions(db).overview(SHOP, CUST)['available_points'] == 1540
    assert db.rebuild_check(SHOP) == []


def test_resolution_is_idempotent_bounded_and_fenced(db):
    sale = disputed(db)
    row = ent(db, sale['id'])
    with pytest.raises(PermissionError): resolve(db, sale['id'], 50, authorize=deny)
    with pytest.raises(Review, match='revision_conflict'): resolve(db, sale['id'], 50, expected_revision=row.revision + 1)
    with pytest.raises(Review, match='canonical_evidence_changed'): resolve(db, sale['id'], 50, evidence_hash='0' * 64)
    with pytest.raises(ValueError, match='out_of_bounds'): resolve(db, sale['id'], 51)
    with pytest.raises(ValueError): resolve(db, sale['id'], 50, request_key='bad key')
    with pytest.raises(Review, match='posting_paused'): resolve(db, sale['id'], 40, posting_allowed=False)
    change(db, LoyaltyEntitlement, row.id, lease_until=naive() + timedelta(minutes=5))
    with pytest.raises(Review, match='order_busy'): resolve(db, sale['id'], 50)
    change(db, LoyaltyEntitlement, row.id, lease_until=None)
    pending = queue(db, sale['id'])
    with pytest.raises(Review, match='order_busy'): resolve(db, sale['id'], 50)
    change(db, LoyaltyInbox, pending, status='processing')
    with pytest.raises(Review, match='order_busy'): resolve(db, sale['id'], 50)
    change(db, LoyaltyInbox, pending, status='review')
    # Keeping the same amount writes no ledger entry but is still idempotent.
    with ThreadPoolExecutor(2) as pool:
        assert list(pool.map(lambda _: resolve(db, sale['id'], 50, row=row, request_key='same', posting_allowed=False), range(2))) == [row.id] * 2
    with pytest.raises(ValueError, match='request_key_conflict'): resolve(db, sale['id'], 10, row=row, request_key='same')
    with pytest.raises(Review, match='revision_conflict'): resolve(db, sale['id'], 50, row=row)
    with pytest.raises(Review, match='order_not_in_review'): resolve(db, sale['id'], 50)
    assert ent(db, sale['id']).revision == row.revision + 1
    assert len(audits(db, 'loyalty.resolve_review')) == 1
    assert len(rows(db, LoyaltyLedger)) == 1


def test_resolution_delta_is_capped_like_corrections(db):
    sale = disputed(db, amount=2_000_000)
    with pytest.raises(ValueError, match='out_of_bounds'): resolve(db, sale['id'], 9999)
    resolve(db, sale['id'], 10000)
    assert ent(db, sale['id']).posted_points == 10000


def test_never_posted_order_resolves_only_at_zero(db):
    earn(db, order(150000))
    late = order(2000, id='gid://shopify/Order/21')
    earn(db, late, now=SALE + timedelta(days=8))
    assert ent(db, late['id']).reason == 'attachment_outside_window'
    assert blocked(db) == (True, False, True)
    with pytest.raises(Review, match='new_award_not_allowed'): resolve(db, late['id'], 5)
    resolve(db, late['id'], 0)
    row = ent(db, late['id'])
    assert (row.status, row.account_id, row.posted_points) == ('excluded', None, 0)
    assert blocked(db) == (False, False, False)


def test_shadow_order_cannot_become_a_new_award(db):
    sale = order()
    queue(db, sale['id'])
    db.finish(db.claim(SHOP, now=SALE), sale, POLICY, posting=False, now=SALE)
    sale.update(edited=True, updated_at=at(1))
    earn(db, sale)
    row = ent(db, sale['id'])
    assert row.account_id and row.basis_hash and row.candidate_points == 20
    with pytest.raises(Review, match='new_award_not_allowed'): resolve(db, sale['id'], 20)


def test_never_fetched_order_closes_at_zero_and_reopens_when_seen(db):
    sale = order()
    id = queue(db, sale['id'])
    change(db, LoyaltyInbox, id, attempts=7)
    db.fail(db.claim(SHOP, now=SALE), now=SALE)
    with pytest.raises(Review): resolve(db, sale['id'], 1)
    resolve(db, sale['id'], 0)
    assert ent(db, sale['id']).status == 'excluded'
    assert rows(db, LoyaltyInbox, LoyaltyInbox.id == id)[0].status == 'done'
    assert earn(db, sale) == 0
    row = ent(db, sale['id'])
    assert (row.status, row.reason, row.customer_id) == ('review', 'resolved_review_changed', None)
    resolve(db, sale['id'], 0)
    earn(db, sale)
    assert ent(db, sale['id']).reason == 'review_resolved'


def test_positive_points_need_usable_current_evidence(db):
    sale = disputed(db)
    row = ent(db, sale['id'])
    change(db, LoyaltyEntitlement, row.id, observed_evidence_json='{}')
    with pytest.raises(Review, match='evidence_not_usable'): resolve(db, sale['id'], 50)
    # An older read replaces the observation but cannot be accepted.
    earn(db, order(5000, id=sale['id'], updated_at=at(-1)))
    assert ent(db, sale['id']).reason == 'stale_canonical_read'
    with pytest.raises(Review, match='evidence_not_usable'): resolve(db, sale['id'], 50)
    earn(db, sale, topic='refunds/create', refund_id='gid://shopify/Refund/77')
    with pytest.raises(Review, match='evidence_not_usable'): resolve(db, sale['id'], 50)
    resolve(db, sale['id'], 0)
    assert db.balance(SHOP, CUST) == 0 and db.rebuild_check(SHOP) == []


def test_reassigned_order_resolves_only_at_zero_and_keeps_identity(db):
    sale = order()
    earn(db, sale)
    sale.update(customer_id=OTHER, updated_at=at(1))
    earn(db, sale)
    before = ent(db, sale['id'])
    with pytest.raises(Review, match='identity_reassignment'): resolve(db, sale['id'], 20)
    resolve(db, sale['id'], 0)
    row = ent(db, sale['id'])
    assert (row.customer_id, row.account_id, row.identity_hold, row.posted_points) == (CUST, before.account_id, False, 0)
    earn(db, sale, customer_id=CUST)
    assert ent(db, sale['id']).reason == 'review_resolved'
    sale.update(customer_id=CUST, updated_at=at(2))
    earn(db, sale)
    assert ent(db, sale['id']).reason == 'resolved_review_changed'
    with pytest.raises(Review, match='identity_reassignment'): resolve(db, sale['id'], 20)
    assert db.balance(SHOP, OTHER) == 0 and db.rebuild_check(SHOP) == []


@pytest.mark.parametrize('edit', [
    lambda o: o['refunds'].append(refund(500, 31)),
    lambda o: o.update(edited=True),
    lambda o: o.update(customer_id=OTHER),
])
def test_resolved_order_survives_same_evidence_and_reopens_on_change(db, edit):
    sale = disputed(db)
    resolve(db, sale['id'], 40)
    sale['updated_at'] = at(5)
    assert earn(db, sale, updated_at=at(5)) == 0
    row = ent(db, sale['id'])
    assert (row.status, row.reason, row.source_updated_at) == ('eligible', 'review_resolved', naive(at(5)))
    assert rows(db, LoyaltyInbox)[-1].status == 'done'
    edit(sale); sale['updated_at'] = at(6)
    for _ in range(2):
        assert earn(db, sale) == 0
        row = ent(db, sale['id'])
        assert (row.status, row.reason, row.manual_hold, row.posted_points) == ('review', 'resolved_review_changed', True, 40)
        assert row.customer_id == CUST and row.identity_hold == (sale['customer_id'] == OTHER)
    resolve(db, sale['id'], 0)
    assert ent(db, sale['id']).status == 'excluded'


def test_unseen_refund_receipt_reopens_but_stale_read_does_not(db):
    sale = disputed(db)
    resolve(db, sale['id'], 40)
    earn(db, order(5000, id=sale['id']))
    row = ent(db, sale['id'])
    assert row.reason == 'review_resolved' and digest(row) == row.evidence_hash
    assert rows(db, LoyaltyInbox)[-1].reason == 'stale_canonical_read'
    earn(db, sale, topic='refunds/create', refund_id='gid://shopify/Refund/77')
    assert ent(db, sale['id']).reason == 'resolved_review_changed'


def test_fetch_failure_keeps_resolution_and_correction_reopens(db):
    sale = disputed(db)
    resolve(db, sale['id'], 40)
    id = queue(db, sale['id'])
    db.fail(db.claim(SHOP, now=SALE), now=SALE)
    assert rows(db, LoyaltyInbox, LoyaltyInbox.id == id)[0].status == 'queued'
    change(db, LoyaltyInbox, id, attempts=7)
    later = SALE + timedelta(hours=1)
    db.fail(db.claim(SHOP, now=later), 'older_order_access_unverified', now=later)
    receipt = rows(db, LoyaltyInbox, LoyaltyInbox.id == id)[0]
    assert (receipt.status, receipt.reason) == ('review', 'older_order_access_unverified')
    row = ent(db, sale['id'])
    assert (row.status, row.reason, row.lease_token) == ('eligible', 'review_resolved', None)
    actions.correct(db, SHOP, row.id, row.revision, 30, 'k2', 'refund_review', 'case', ADMIN, policy=POLICY)
    row = ent(db, sale['id'])
    assert (row.status, row.reason) == ('review', 'manual_correction_hold')
    earn(db, sale)
    assert ent(db, sale['id']).status == 'review'


# B. Account merge holds

def merge(db, other=OTHER, status='completed'):
    return db.receive(SHOP, uuid4().hex, 'customers/merge', {'merge_ids': [CUST, other], 'merge_status': status}, 'c' * 64, SALE)


def hold_for(db, customer=CUST):
    with Session(db.engine) as s:
        found = review.held_accounts(s, SHOP, customer)
    return found[0] if found else None


def release(db, hold, **kw):
    args = dict(expected_hash=hold['token'], attested=True, request_key=uuid4().hex, reference='merge-1', authorize=ADMIN)
    args.update(kw)
    return review.release_identity_hold(db, SHOP, hold['id'], **args)


def test_release_identity_hold_is_attested_audited_and_idempotent(db):
    earn(db, order(150000))
    first = merge(db)
    unrelated = db.receive(SHOP, 'x', 'customers/merge', {'merge_ids': ['gid://shopify/Customer/8', 'gid://shopify/Customer/9'],
                                                         'merge_status': 'completed'}, 'c' * 64, SALE)
    sale = order(2000, id='gid://shopify/Order/30')
    earn(db, sale)
    assert ent(db, sale['id']).reason == 'identity_merge_review'
    with pytest.raises(Review, match='identity_merge_review'): resolve(db, sale['id'], 0)
    hold = hold_for(db)
    assert hold['others'] == [OTHER]
    with pytest.raises(ValueError, match='attestation_required'): release(db, hold, attested=False)
    with pytest.raises(PermissionError): release(db, hold, authorize=deny)
    second = merge(db, 'gid://shopify/Customer/5')
    with pytest.raises(Review, match='identity_hold_changed'): release(db, hold)
    hold = hold_for(db)
    for _ in range(2): release(db, hold, request_key='h1')
    with pytest.raises(ValueError, match='request_key_conflict'): release(db, hold, request_key='h1', reference='other')
    with pytest.raises(Review, match='account_not_held'): release(db, hold)
    status = {r.id: r.status for r in rows(db, LoyaltyInbox)}
    assert (status[first], status[second], status[unrelated]) == ('done', 'done', 'review')
    assert hold_for(db) is None and hold_for(db, OTHER)
    assert len(audits(db, 'loyalty.release_identity_hold')) == 1
    now = datetime.now(timezone.utc) + timedelta(seconds=1)
    assert db.finish(db.claim(SHOP, now=now), sale, POLICY, posting=True, now=now) == 20
    assert blocked(db) == (False, False, False)
    # Replaying the old request cannot clear a later hold.
    merge(db)
    release(db, hold, request_key='h1')
    assert hold_for(db)


# C. Rewards stuck before observation

class Shop:
    def __init__(self, monkeypatch, sale, code):
        self.sale, self.code, self.extra, self.many = sale, code, [], False
        monkeypatch.setattr(provider_module, 'Reader', lambda *a, **k: self)

    async def order(self, *a):
        return deepcopy(self.sale)

    async def query(self, q, v):
        if 'RewardOrders' in q:
            nodes = [{'id': self.sale['id']}] + ([{'id': 'gid://shopify/Order/98'}] if self.many else [])
            return {'orders': {'nodes': nodes, 'pageInfo': {'hasNextPage': False}}}
        return {'order': {'id': self.sale['id'], 'updatedAt': self.sale['updated_at'],
                          'lineItems': {'nodes': [{'id': self.sale['lines'][0]['id'], 'variant': {'id': V}}], 'pageInfo': {'hasNextPage': False}},
                          'discountApplications': {'nodes': [{'code': self.code}] + self.extra, 'pageInfo': {'hasNextPage': False}}}}

    def provider(self):
        p = provider_module.DiscountProvider(None, SHOP, 'x', '1', '2')
        p.query = self.query
        return p


def reward_sale():
    sale = order(9000, id='gid://shopify/Order/99')
    sale['lines'][0].update(original_cents=10000, discounts_cents=[1000])
    return sale


def full(sale):
    sale.update(financial_status='REFUNDED', updated_at=at(5), refunds=[refund(9000)])
    sale['refunds'][0]['lines'][0]['quantity'] = 1


def reserve(rewards):
    row = rewards.reserve(SHOP, CUST, 'a' * 64, 'review_request_0001', Reward(), now=SALE,
                          eligibility={'requested': [V], 'eligible': [V]})
    return rewards.transition(SHOP, row.id, 'ready', provider_id='1', now=SALE)


def stuck(db, monkeypatch, kind='stacked'):
    earn(db, order(150000, id='gid://shopify/Order/50'))
    rewards = Redemptions(db, policy_getter=lambda: POLICY)
    row = reserve(rewards)
    shop = Shop(monkeypatch, reward_sale(), row.code)
    if kind == 'stacked': shop.extra = [{'__typename': 'ManualDiscountApplication'}]
    if kind == 'reassigned': shop.sale['customer_id'] = OTHER
    if kind == 'many': shop.many = True
    with pytest.raises(RedemptionError):
        asyncio.run(reconcile(rewards, shop.provider(), row))
    return rewards, rewards.get(SHOP, row.id), shop


def override(rewards, row, decision, **kw):
    return rewards.override_conflict(SHOP, row.id, kw.get('hash', conflict_hash(row)), decision, 'case-9', kw.get('authorize', ADMIN))


@pytest.mark.parametrize('kind,cause', [('stacked', 'reward_discount_conflict'), ('reassigned', 'order_identity_mismatch'),
                                        ('many', 'multiple_reward_orders_review')])
@pytest.mark.parametrize('decision', ['forfeit', 'release'])
def test_conflict_override_is_final(db, monkeypatch, kind, cause, decision):
    rewards, row, shop = stuck(db, monkeypatch, kind)
    found, matched = conflict_details(row)
    assert found == cause and shop.sale['id'] in matched
    assert rewards.overview(SHOP, CUST)['needs_review']
    for _ in range(2): assert override(rewards, row, decision) == row.id
    with pytest.raises(RedemptionError): override(rewards, row, 'release' if decision == 'forfeit' else 'forfeit')
    expected = 1000 if decision == 'forfeit' else 1500
    final = rewards.get(SHOP, row.id)
    assert final.state == ('committed' if decision == 'forfeit' else 'cancelled') and final.order_id is None
    assert rewards.overview(SHOP, CUST) == dict(balance_points=expected, reserved_points=0, available_points=expected, needs_review=False)
    assert len(audits(db, 'loyalty.reward_override')) == 1
    # Later and in-flight worker attempts, failing or succeeding, change nothing.
    change(db, LoyaltyRedemption, row.id, checked_at=None)
    assert rewards.pending(SHOP, read_all_orders=True) == []
    with pytest.raises(RedemptionError): asyncio.run(reconcile(rewards, shop.provider(), row))
    shop.extra, shop.many, shop.sale = [], False, reward_sale()
    monkeypatch.setattr(ledger, 'naive', lambda v=None: naive(v or SALE))
    for attempt in (row, final):
        assert asyncio.run(reconcile(rewards, shop.provider(), attempt)).state == final.state
    full(shop.sale)
    asyncio.run(reconcile(rewards, shop.provider(), row))
    rewards.failed(SHOP, row.id, RedemptionError('reward_discount_conflict'))
    rewards.transition(SHOP, row.id, 'review', reason='x')
    after = rewards.get(SHOP, row.id)
    assert (after.state, after.reason, after.order_id, after.evidence_json) == (final.state, final.reason, None, final.evidence_json)
    assert db.balance(SHOP, CUST) == expected and db.rebuild_check(SHOP) == []
    assert not rows(db, LoyaltyEntitlement, LoyaltyEntitlement.order_id == shop.sale['id'])


def test_conflict_override_guards(db, monkeypatch):
    rewards, row, _ = stuck(db, monkeypatch)
    with pytest.raises(PermissionError): override(rewards, row, 'release', authorize=deny)
    with pytest.raises(RedemptionError, match='invalid_decision'): override(rewards, row, 'debit')
    with pytest.raises(RedemptionError, match='stale_order_snapshot'): override(rewards, row, 'release', hash='0' * 64)
    with pytest.raises(RedemptionError, match='posting_paused'): override(Redemptions(db, posting_allowed=lambda: False), row, 'forfeit')
    monkeypatch.setattr(ledger, 'naive', lambda v=None: naive(v or SALE))
    with pytest.raises(RedemptionError, match='reward_not_expired'): override(rewards, row, 'release')
    monkeypatch.setattr(ledger, 'naive', naive)
    change(db, LoyaltyAccount, row.account_id, identity_hold=True)
    with pytest.raises(RedemptionError, match='identity_review'): override(rewards, row, 'forfeit')
    change(db, LoyaltyAccount, row.account_id, identity_hold=False)
    change(db, LoyaltyRedemption, row.id, reason='provider_retry', review_cause='')
    with pytest.raises(RedemptionError, match='reward_not_resolvable'): override(rewards, rewards.get(SHOP, row.id), 'release')
    # Rows stuck before conflicts were recorded remain resolvable.
    change(db, LoyaltyRedemption, row.id, reason='reward_discount_conflict')
    override(rewards, rewards.get(SHOP, row.id), 'forfeit')
    assert db.balance(SHOP, CUST) == 1000


def test_masked_conflict_is_resolvable_and_clears_once_observed(db, monkeypatch):
    earn(db, order(150000))
    rewards = Redemptions(db)
    row = reserve(rewards)
    rewards.failed(SHOP, row.id, RedemptionError('order_changed_retry'))
    rewards.failed(SHOP, row.id, ledger.conflict_error('reward_discount_conflict', ['gid://shopify/Order/99']))
    assert conflict_details(rewards.get(SHOP, row.id)) == ('reward_discount_conflict', ['gid://shopify/Order/99'])
    rewards.observe(SHOP, row.id, dict(order_id='gid://shopify/Order/99', customer_id=CUST, code=row.code))
    saved = rewards.get(SHOP, row.id)
    assert saved.review_cause == '' and conflict_details(saved) is None


# Routes and page

def form(html, action):
    body = re.search(r'<form[^>]*action="%s">(.*?)</form>' % re.escape(action), html, re.S)
    assert body, action
    return dict(re.findall(r'<input type="hidden" name="([^"]+)" value="([^"]*)"', body.group(1)))


def post(c, path, data):
    return c.post(path, data=data, follow_redirects=False).status_code


def revoke(db):
    with Session(db.engine) as s:
        s.add(RolePermission(role='admin', resource_key='admin.loyalty.correct', is_allowed=False)); s.commit()


def test_resolve_route(ops):
    c, db, uid, settings = ops
    sale = disputed(db)
    path = '/loyalty/resolve-review'
    assert post(c, path, {}) in (401, 403)
    login(c)
    data = dict(form(c.get('/loyalty').text, path), target_points='40', reference='case-1', confirmed='yes')
    assert post(c, path, {**data, 'csrf_token': 'bad'}) == 403
    assert post(c, path, {**data, 'confirmed': 'no'}) == 400
    assert post(c, path, {**data, 'evidence_hash': '0' * 64}) == 409
    assert post(c, path, {**data, 'target_points': '500'}) == 400
    settings.loyalty_posting_enabled = False
    assert post(c, path, data) == 503
    settings.loyalty_posting_enabled = True
    assert post(c, path, data) == 303 and post(c, path, data) == 303
    assert ent(db, sale['id']).posted_points == 40
    assert [a.actor_user_id for a in audits(db, 'loyalty.resolve_review')] == [uid]
    assert 'Review resolved by an administrator' in c.get('/loyalty').text
    revoke(db)
    assert post(c, path, data) == 403


def test_release_hold_route(ops):
    c, db, uid, _ = ops
    merge(db)
    login(c)
    path = '/loyalty/release-identity-hold'
    data = dict(form(c.get('/loyalty?customer_id=3').text, path), reference='merge-1', attested='yes')
    assert post(c, path, {**data, 'csrf_token': 'bad'}) == 403
    assert post(c, path, {k: v for k, v in data.items() if k != 'attested'}) == 400
    assert post(c, path, {**data, 'hold_hash': '0' * 64}) == 409
    assert post(c, path, data) == 303 and post(c, path, data) == 303
    assert hold_for(db) is None
    assert [a.actor_user_id for a in audits(db, 'loyalty.release_identity_hold')] == [uid]
    revoke(db)
    assert 'Customer merge holds' not in c.get('/loyalty').text
    assert post(c, path, data) == 403


def test_override_route(ops, monkeypatch):
    c, db, uid, _ = ops
    rewards, row, _ = stuck(db, monkeypatch)
    login(c)
    path = '/loyalty/rewards/override'
    html = c.get('/loyalty').text
    assert 'order 99' in html
    data = dict(form(html, path), decision='forfeit', reference='case-2', override_verified='yes')
    assert post(c, path, {**data, 'csrf_token': 'bad'}) == 403
    assert post(c, path, {**data, 'override_verified': 'no'}) == 400
    assert post(c, path, {**data, 'evidence_hash': '0' * 64}) == 409
    assert post(c, path, data) == 303 and post(c, path, data) == 303
    assert rewards.get(SHOP, row.id).reason == 'administrator_override_forfeit'
    assert [a.actor_user_id for a in audits(db, 'loyalty.reward_override')] == [uid]
    revoke(db)
    assert post(c, path, data) == 403


def test_resolved_order_refund_offers_restore_only(ops, monkeypatch):
    c, db, _, _ = ops
    earn(db, order(150000, id='gid://shopify/Order/50'))
    rewards = Redemptions(db, policy_getter=lambda: POLICY)
    row = reserve(rewards)
    shop = Shop(monkeypatch, reward_sale(), row.code)
    monkeypatch.setattr(ledger, 'naive', lambda v=None: naive(v or SALE))
    earn(db, shop.sale)
    assert asyncio.run(reconcile(rewards, shop.provider(), row)).state == 'committed'
    e = ent(db, shop.sale['id'])
    actions.correct(db, SHOP, e.id, e.revision, 80, 'k1', 'refund_review', 'case', ADMIN, policy=POLICY)
    resolve(db, shop.sale['id'], 80)
    rewards.failed(SHOP, row.id, RedemptionError('original_basis_changed'))
    login(c)
    assert 'Restore refunded reward points' not in c.get('/loyalty').text
    full(shop.sale)
    with pytest.raises(RedemptionError, match='earning_refund_review'):
        asyncio.run(reconcile(rewards, shop.provider(), rewards.get(SHOP, row.id)))
    html = c.get('/loyalty').text
    assert 'Restore refunded reward points' in html and 'value="debit"' not in html
    path = '/loyalty/rewards/adjudicate'
    data = dict(form(html, path), reference='refund-1', exception_verified='yes')
    assert data['decision'] == 'restore'
    assert post(c, path, data) == 409
    earn(db, shop.sale)
    assert ent(db, shop.sale['id']).reason == 'resolved_review_changed'
    resolve(db, shop.sale['id'], 0)
    assert post(c, path, data) == 303
    assert rewards.get(SHOP, row.id).state == 'restored'
    assert ent(db, shop.sale['id']).reason == 'review_resolved'
    assert db.rebuild_check(SHOP) == []


def test_restore_reopens_an_older_resolution(db, monkeypatch):
    earn(db, order(150000))
    rewards = Redemptions(db, policy_getter=lambda: POLICY)
    row = reserve(rewards)
    shop = Shop(monkeypatch, reward_sale(), row.code)
    monkeypatch.setattr(ledger, 'naive', lambda v=None: naive(v or SALE))
    earn(db, shop.sale)
    asyncio.run(reconcile(rewards, shop.provider(), row))
    e = ent(db, shop.sale['id'])
    actions.correct(db, SHOP, e.id, e.revision, 0, 'k1', 'refund_review', 'case', ADMIN, policy=POLICY)
    resolve(db, shop.sale['id'], 0)
    full(shop.sale)
    with pytest.raises(RedemptionError): asyncio.run(reconcile(rewards, shop.provider(), rewards.get(SHOP, row.id)))
    rewards.adjudicate_reviewed(SHOP, row.id, fingerprint(canonical_evidence(shop.sale)), 'restore', 'case', ADMIN)
    e = ent(db, shop.sale['id'])
    assert (e.status, e.reason) == ('review', 'reward_exception_manual_hold')
    resolve(db, shop.sale['id'], 0)
    assert ent(db, shop.sale['id']).status == 'excluded'


def test_scan_alert_for_admins_only(ops):
    c, db, _, settings = ops
    login(c)
    scan = rows(db, LoyaltyReconciliation)[0]
    change(db, LoyaltyReconciliation, scan.id, status='idle', completed_through=naive() - timedelta(minutes=10))
    assert 'Shopify order scan' not in c.get('/loyalty').text
    change(db, LoyaltyReconciliation, scan.id, completed_through=naive() - timedelta(hours=2))
    assert 'more than an hour behind' in c.get('/loyalty').text
    change(db, LoyaltyReconciliation, scan.id, status='review', reason='reconciliation_fetch_failed')
    assert 'stopped with an error' in c.get('/loyalty').text
    settings.loyalty_processing_enabled = False
    assert 'Shopify order scan' not in c.get('/loyalty').text
    settings.loyalty_processing_enabled = True
    revoke(db)
    assert 'Shopify order scan' in c.get('/loyalty').text
    with Session(db.engine) as s:
        s.add(RolePermission(role='admin', resource_key='admin.loyalty.reconcile', is_allowed=False)); s.commit()
    assert 'Shopify order scan' not in c.get('/loyalty').text


def test_resolved_member_gets_a_member_code_again(db):
    from app.loyalty import customer_account
    settings = configuration(shopify_store_domain=SHOP, loyalty_shop_domain=SHOP, loyalty_member_scan_enabled=True,
                             loyalty_member_code_secret='k' * 64, loyalty_location_ids='2',
                             loyalty_launch_at=POLICY.launch_at.isoformat())
    sale = disputed(db)
    resolve(db, sale['id'], 40)
    assert customer_account.issue_member_code_if_open(db.engine, settings, SHOP, '3', identification_only=False)


@pytest.mark.parametrize('topic,reason', [
    ('refunds/create', 'canonical_fetch_failed'), ('reconciliation', 'refund_total_mismatch')])
def test_unverifiable_refund_reopens_resolved_order(db, topic, reason):
    sale = disputed(db)
    resolve(db, sale['id'], 40)
    id = queue(db, sale['id'], topic=topic)
    db.fail(db.claim(SHOP, now=SALE), reason, now=SALE)
    assert ent(db, sale['id']).reason == 'review_resolved'
    change(db, LoyaltyInbox, id, attempts=7)
    later = SALE + timedelta(hours=1)
    db.fail(db.claim(SHOP, now=later), reason, now=later)
    row = ent(db, sale['id'])
    assert (row.status, row.reason) == ('review', 'resolved_review_changed')
    assert Redemptions(db).overview(SHOP, CUST)['needs_review']
    with pytest.raises(Review, match='evidence_not_usable'): resolve(db, sale['id'], 40)
    earn(db, sale, now=later)
    resolve(db, sale['id'], 40)
    assert ent(db, sale['id']).reason == 'review_resolved'


def test_unreadable_evidence_reopens_resolved_order(db):
    sale = disputed(db)
    resolve(db, sale['id'], 40)
    queue(db, sale['id'])
    db.finish(db.claim(SHOP, now=SALE), {'id': sale['id']}, POLICY, posting=True, now=SALE)
    assert ent(db, sale['id']).reason == 'resolved_review_changed'