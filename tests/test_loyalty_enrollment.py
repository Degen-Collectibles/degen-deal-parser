"""Expansion of a pinned invitation-only shop. No Shopify or customer data required."""
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
import json

import pytest
from sqlmodel import SQLModel, Session, select

from app.loyalty import member_codes, ops
from app.loyalty.config import pilot_allows, pilot_matches_program, policy_from_settings
from app.loyalty.levels import LevelDiscountBlocked, authorize_level_discount
from app.loyalty.domain import RULE_VERSION, Review, fingerprint, gid
from app.loyalty.models import LoyaltyEntitlement, LoyaltyInbox, LoyaltyReconciliation
from app.loyalty.reconciliation import Reconciler
from app.loyalty.redemption import Redemptions, RedemptionError
from app.loyalty.reward_policy import Reward
from app.loyalty.service import PILOT_EXCLUSION, canonical_evidence
from app.models import AuditLog, User
from test_loyalty_customer import make_client, mock_shopify_oauth
from test_loyalty_domain import POLICY, SALE, order, refund
from test_loyalty_mobile import URL, pilot
from test_loyalty_redemption import CUSTOMER, SHOP, evidence, reserve
from test_loyalty_service import claim, store


SECOND = '4@2026-09-11T12:00:00Z'
THIRD = SECOND + ',5@2026-09-11T12:00:00Z'
LATER = SALE + timedelta(minutes=1)


def settings(additions=None, **changes):
    return pilot(**{
        'loyalty_shop_domain': SHOP, 'shopify_store_domain': SHOP, 'loyalty_location_ids': '2',
        'loyalty_launch_at': POLICY.launch_at.isoformat(), 'loyalty_pilot_customer_ids': '3',
        'loyalty_pilot_enrollments': additions, **changes,
    })


def program_pin(store):
    with Session(store.engine) as session:
        return session.exec(select(LoyaltyReconciliation.policy_hash)).first()


def process(store, policy, key, customer='3', oid='10', *, now=SALE, **changes):
    sale = order(100000, id=gid('Order', oid), customer_id=gid('Customer', customer), **changes)
    receipt = dict(order_id=sale['id'], customer_id=sale['customer_id'], updated_at=sale['updated_at'])
    store.receive(SHOP, key, 'orders/create', receipt, 'a'*64, now)
    return store.finish(claim(store, now), sale, policy, posting=True, now=now)


@pytest.mark.parametrize('bad', [
    '', ' ', '4', '9007199254740992@2026-09-11T12:00:00Z', '0@2026-09-11T12:00:00Z', '0' + SECOND, SECOND + ',', SECOND + ',' + SECOND,
    '3@2026-09-11T12:00:00Z', '4@2026-09-09T12:00:00Z', '4@2026-09-31T12:00:00Z',
    SECOND[:-1], SECOND[:-1] + '-07:00', SECOND + ',5@2026-09-11T11:00:00Z',
    ','.join(f'{i}@2026-09-11T12:00:00Z' for i in range(4, 24)),
])
def test_malformed_extension_denies_everyone(bad):
    config = settings(bad)
    assert not pilot_allows(config, '3') and not pilot_allows(config, '4')
    with pytest.raises(Review, match='invalid_pilot'):
        policy_from_settings(config)


def test_owner_and_invited_sign_in_before_first_new_purchase(store, monkeypatch):
    original = settings()
    first = policy_from_settings(original)
    assert first.digest() == fingerprint([SHOP, POLICY.shop_id, sorted(POLICY.locations),
                                          POLICY.launch_at.isoformat(), RULE_VERSION, [CUSTOMER]])
    assert pilot_matches_program(store.engine, original) and program_pin(store) is None
    assert process(store, first, 'owner') == 1000
    owner_code = member_codes.issue(store.engine, original, SHOP, '3')
    config = settings(SECOND)
    expanded = policy_from_settings(config)
    rewards = Redemptions(store, policy_getter=lambda: expanded)
    assert pilot_matches_program(store.engine, config) and rewards.issuance_ready(SHOP)
    mock_shopify_oauth(monkeypatch, '4')
    app = make_client(store, config)
    auth = {'Authorization': 'Bearer token-for-4'}
    response = app.get(URL, headers=auth)
    assert response.status_code == 200
    assert response.json()['scan_available'] and not response.json()['snapshot']['needs_review']
    assert response.json()['snapshot']['available_points'] == 0
    code = member_codes.issue(store.engine, config, SHOP, '4')
    assert member_codes.resolve(store.engine, config, SHOP, owner_code) == '3'
    assert program_pin(store) == first.digest()  # sign-in, balance, code and readiness never migrate pins
    assert process(store, expanded, 'second', '4', '11') == 1000
    assert program_pin(store) == expanded.digest()
    assert member_codes.resolve(store.engine, config, SHOP, code) == '4'
    assert app.get(URL, headers=auth).json()['snapshot']['available_points'] == 1000
    assert rewards.overview(SHOP, '3')['available_points'] == 1000
    assert not rewards.overview(SHOP, '4')['needs_review']
    assert rewards.reserve(SHOP, '4', 'a'*64, 'second_member_0001', Reward(), now=SALE).points == 500


def test_old_pins_and_refunds_survive_second_and_third_enrollment(store):
    first, second, third = [policy_from_settings(settings(v)) for v in (None, SECOND, THIRD)]
    assert process(store, first, 'owner', oid='99') == 1000
    assert process(store, first, 'excluded', '4', '11') == 0
    assert process(store, second, 'recheck', '4', '11') == 0
    assert process(store, second, 'invited', '4', '12') == 1000
    assert process(store, second, 'excluded5', '5', '13') == 0
    scanner = Reconciler(store, third)
    lease = scanner.claim(now=LATER)
    assert lease and program_pin(store) == third.digest()
    scanner.page(lease, [], False, None, now=LATER)
    assert process(store, third, 'owner-repeat', oid='99', now=LATER) == 0
    assert process(store, third, 'old4', '4', '11', now=LATER) == 0
    assert process(store, third, 'old5', '5', '13', now=LATER) == 0
    assert process(store, third, 'third', '5', '14', now=LATER) == 1000
    rewards = Redemptions(store, policy_getter=lambda: third)
    row = reserve(rewards)
    with Session(store.engine) as s:
        basis = s.exec(select(LoyaltyEntitlement.basis_hash).where(
            LoyaltyEntitlement.order_id == gid('Order', '99'))).one()
    rewards.settle(SHOP, row.id, evidence(row, basis_hash=basis), now=LATER)
    assert store.balance(SHOP, CUSTOMER) == 500
    rewards.settle(SHOP, row.id, evidence(row, basis_hash=basis, full_refund=True), now=LATER + timedelta(seconds=1))
    # Full return restores the customer's redemption and reverses those earnings atomically.
    assert store.balance(SHOP, CUSTOMER) == 0
    for member, oid in [('3', '99'), ('4', '12')]:
        for suffix, delta in [('refund', 0 if member == '3' else -1000), ('repeat', 0)]:
            assert process(store, third, member + suffix, member, oid, now=LATER,
                           updated_at=LATER.isoformat(), refunds=[refund(100000)]) == delta
        assert store.balance(SHOP, gid('Customer', member)) == 0
    assert store.balance(SHOP, gid('Customer', '5')) == 1000
    assert store.rebuild_check(SHOP) == []
    with Session(store.engine) as s:
        rows = {row.order_id: row for row in s.exec(select(LoyaltyEntitlement))}
        assert all(row.status != 'review' for row in rows.values())
        assert rows[gid('Order', '11')].policy_hash == first.digest()
        assert rows[gid('Order', '13')].policy_hash == second.digest()


def test_unseen_pre_invite_orders_never_earn(store):
    policy = policy_from_settings(settings(SECOND))
    before = (SALE - timedelta(seconds=1)).isoformat()
    payments = order(100000)['payments']
    payments[0]['processed_at'] = before
    for i, fields in enumerate([dict(created_at=before), dict(processed_at=before), dict(payments=payments)]):
        assert process(store, policy, f'late-{i}', '4', 20 + i, now=LATER, **fields) == 0
    assert process(store, policy, 'boundary', '4', '23', now=LATER) == 1000
    assert store.balance(SHOP, gid('Customer', '4')) == 1000
    with Session(store.engine) as s:
        assert sum(r.reason == 'outside_customer_pilot' for r in s.exec(select(LoyaltyEntitlement))) == 3


def test_corrections_require_the_current_program_and_original_order_scope(store):
    SQLModel.metadata.create_all(store.engine, tables=[User.__table__, AuditLog.__table__])
    first = policy_from_settings(settings())
    second = policy_from_settings(settings(SECOND))
    assert process(store, first, 'owner') == 1000
    assert process(store, second, 'new', '4', '11') == 1000
    with Session(store.engine) as s:
        actor = User(username='synthetic', password_hash='unused', role='admin')
        s.add(actor)
        s.commit()
        s.refresh(actor)
        s.expunge(actor)
        rows = {r.customer_id: r.id for r in s.exec(select(LoyaltyEntitlement))}

    def correct(policy, customer):
        return ops.correct(store, SHOP, rows[gid('Customer', customer)], 1, 990, 'correct-' + customer,
                           'refund_review', 'test-case', lambda s, p: actor, policy=policy)

    with pytest.raises(Review, match='program_policy_changed'):
        correct(first, '3')  # owner still listed, but the second participant was removed
    assert store.balance(SHOP, CUSTOMER) == 1000 and program_pin(store) == second.digest()
    assert correct(second, '3') == 2
    assert correct(second, '4') == 2
    assert store.balance(SHOP, CUSTOMER) == store.balance(SHOP, gid('Customer', '4')) == 990
    assert store.rebuild_check(SHOP) == []


def test_future_enrollment_is_not_immediately_active(store, monkeypatch):
    config = settings('4@2099-09-11T12:00:00Z')
    future = policy_from_settings(config)
    assert not pilot_allows(config, '4') and not future.allows_customer('4')
    assert process(store, future, 'early', '4') == 0
    assert program_pin(store) == future.digest()
    mock_shopify_oauth(monkeypatch, '4')
    response = make_client(store, config).get(URL, headers={'Authorization': 'Bearer token-for-4'})
    assert response.status_code == 403
    assert not pilot_matches_program(store.engine, settings(SECOND))


def test_only_exact_append_may_advance_pin(store):
    second = policy_from_settings(settings(SECOND))
    assert process(store, second, 'owner') == 1000
    for changed in [
        settings(), settings(loyalty_pilot_customer_ids='3,4'),
        settings(loyalty_pilot_enabled=False, loyalty_pilot_customer_ids=None),
        settings(SECOND, loyalty_pilot_customer_ids='5'), settings(SECOND, loyalty_location_ids='2,3'),
        settings(SECOND, loyalty_launch_at='2026-09-10T12:00:01Z'), settings(SECOND, loyalty_shop_id='2'),
        settings('4@2026-09-11T12:00:01Z'), settings('5@2026-09-11T12:00:00Z'),
    ]:
        altered = policy_from_settings(changed)
        assert not pilot_matches_program(store.engine, changed)
        rewards = Redemptions(store, policy_getter=lambda: altered)
        assert not rewards.issuance_ready(SHOP)
        with pytest.raises(RedemptionError, match='program_policy_changed'):
            rewards.require_ready(SHOP)
        assert Reconciler(store, altered).claim(now=LATER) is None
        assert program_pin(store) == second.digest()
    assert not pilot_allows(settings(SECOND, loyalty_pilot_enabled=False, loyalty_pilot_customer_ids=None), '4')
    assert process(store, policy_from_settings(settings()), 'removed', oid='15') == 0
    assert store.balance(SHOP, CUSTOMER) == 1000 and program_pin(store) == second.digest()


def test_competing_additions_cannot_replace_each_other(store):
    owner = policy_from_settings(settings())
    assert process(store, owner, 'owner') == 1000
    branches = [policy_from_settings(settings(v)) for v in (SECOND, '5@2026-09-11T12:00:00Z')]

    def admit(policy):
        try:
            Redemptions(store, policy_getter=lambda: policy).require_ready(SHOP)
        except RedemptionError as exc:
            assert str(exc) == 'program_policy_changed'
            return False
        return True

    with ThreadPoolExecutor(max_workers=2) as pool:
        winners = list(pool.map(admit, branches))
    assert sum(winners) == 1
    winner = branches[winners.index(True)]
    assert program_pin(store) == winner.digest()
    assert store.balance(SHOP, CUSTOMER) == 1000 and store.rebuild_check(SHOP) == []


def test_append_during_checkout_and_declined_stale_resume(store):
    first, second = (policy_from_settings(settings(v)) for v in (None, SECOND))
    assert process(store, first, 'owner') == 1000
    original = Redemptions(store, policy_getter=lambda: first)
    expanded = Redemptions(store, policy_getter=lambda: second)
    row = reserve(original)
    # The discount was requested before a new employee joined. Rechecking
    # funding against an extended cohort must not advance a pin from a read.
    assert expanded.transition(SHOP, row.id, 'ready', provider_id='1', now=LATER).state == 'ready'
    assert program_pin(store) == first.digest()
    assert process(store, second, 'employee', '4', '11') == 1000
    with pytest.raises(RedemptionError, match='program_policy_changed'):
        original.settle(SHOP, row.id, evidence(row), now=LATER)
    assert original.overview(SHOP, CUSTOMER)['reserved_points'] == 500
    expanded.settle(SHOP, row.id, evidence(row), now=LATER)
    assert store.balance(SHOP, CUSTOMER) == 500 and store.balance(SHOP, gid('Customer', '4')) == 1000
    assert store.rebuild_check(SHOP) == []


def test_pre_invite_review_cannot_widen_on_replay(store):
    first, second = (policy_from_settings(settings(v)) for v in (None, SECOND))
    sale = order(100000, customer_id=gid('Customer', '4'))
    receipt = dict(order_id=sale['id'], customer_id=sale['customer_id'], updated_at=LATER.isoformat())
    store.receive(SHOP, 'stale', 'orders/updated', receipt, 'a'*64, SALE)
    assert store.finish(claim(store), sale, first, posting=True, now=SALE) == 0
    with Session(store.engine) as s:
        assert s.exec(select(LoyaltyEntitlement)).one().reason == 'stale_canonical_read'
    assert process(store, second, 'retry', '4', now=LATER, updated_at=LATER.isoformat()) == 0
    with Session(store.engine) as s:
        row = s.exec(select(LoyaltyEntitlement)).one()
        assert row.reason == 'outside_customer_pilot' and row.policy_hash == first.digest()
        assert json.loads(row.evidence_json)['lines']  # Never compact a prior review.
    assert program_pin(store) == second.digest() and store.rebuild_check(SHOP) == []


def test_invite_time_applies_to_levels_and_reservations(store):
    config = settings(SECOND, loyalty_levels_enabled=True, loyalty_levels_start_at=POLICY.launch_at.isoformat())
    policy = policy_from_settings(config)
    assert process(store, policy, 'employee', '4') == 1000
    rewards = Redemptions(store, policy_getter=lambda: policy)
    before = SALE - timedelta(seconds=1)
    with pytest.raises(RedemptionError, match='customer_unavailable'):
        rewards.reserve(SHOP, '4', 'a'*64, 'second_member_0001', Reward(), now=before)

    def authorize(now):
        return authorize_level_discount(store.engine, config, SHOP, '4', 'a'*64,
                                        expected_level_name='Silver', expected_discount_bps=250,
                                        line_count=1, now=now)

    with pytest.raises(LevelDiscountBlocked, match='account_not_eligible'):
        authorize(before)
    assert authorize(LATER)[1]['name'] == 'Silver'


def test_outside_pilot_keeps_replay_guards_without_shopping_details(store):
    owner = policy_from_settings(settings())
    expanded = policy_from_settings(settings(SECOND))
    assert process(store, owner, 'outsider', '4') == 0
    sale = order(100000, customer_id=gid('Customer', '4'))
    with Session(store.engine) as s:
        row = s.exec(select(LoyaltyEntitlement)).one()
        event = s.exec(select(LoyaltyInbox)).one()
        assert row.reason == 'outside_customer_pilot' and row.customer_id == sale['customer_id']
        assert row.observed_evidence_json == PILOT_EXCLUSION and row.attachment_json == '{}'
        assert json.loads(row.evidence_json) == {'created_at': sale['created_at']}
        assert row.evidence_hash == fingerprint(canonical_evidence(sale))
        assert row.policy_hash == owner.digest()
        assert json.loads(event.evidence_json) == {'updated_at': sale['updated_at']}
        assert event.order_id == sale['id'] and event.payload_hash == 'a'*64
        event_id = event.id
    assert store.receive(SHOP, 'outsider', 'orders/create', {}, 'a'*64, SALE) == event_id
    with pytest.raises(ValueError, match='delivery_conflict'):
        store.receive(SHOP, 'outsider', 'orders/create', {}, 'b'*64, SALE)
    assert process(store, expanded, 'replay', '4', now=LATER) == 0
    assert Reconciler(store, expanded).recover_known(now=SALE + timedelta(days=1)) == 0
    assert process(store, expanded, 'same-timestamp', '4', now=LATER, edited=True) == 0
    with Session(store.engine) as s:
        row = s.exec(select(LoyaltyEntitlement)).one()
        assert row.reason == 'same_timestamp_conflict'
        assert json.loads(row.observed_evidence_json)['edited']
    assert Reconciler(store, expanded).recover_known(now=SALE + timedelta(days=1)) == 1


def test_minimized_order_still_detects_identity_change_and_merge(store):
    policy = policy_from_settings(settings())
    assert process(store, policy, 'one', '4') == 0
    assert process(store, policy, 'two', '5', '11') == 0
    assert process(store, policy, 'changed', '3', now=LATER, updated_at=LATER.isoformat()) == 0
    with Session(store.engine) as s:
        row = s.exec(select(LoyaltyEntitlement).where(LoyaltyEntitlement.order_id == gid('Order', '10'))).one()
        assert row.identity_hold and row.reason == 'identity_reassignment'
        assert row.customer_id == gid('Customer', '4')
    store.receive(SHOP, 'merge', 'customers/merge', {
        'merge_ids': [gid('Customer', '5'), gid('Customer', '6')], 'merge_status': 'completed',
    }, 'b'*64, LATER)
    assert Reconciler(store, policy).recover_known(now=LATER + timedelta(days=1)) == 2
    assert store.balance(SHOP, CUSTOMER) == 0


def test_keep_evidence_for_late_attachment_refund_and_future_member(store):
    policy = policy_from_settings(settings('4@2099-09-11T12:00:00Z'))
    sale = order(100000, customer_id=None)
    store.receive(SHOP, 'unattached', 'orders/create', {'order_id': sale['id']}, 'a'*64, SALE)
    assert store.finish(claim(store), sale, policy, posting=True, now=SALE) == 0
    assert process(store, policy, 'scheduled', '4', '11') == 0
    assert process(store, policy, 'return', '5', '12', refunds=[refund(100000)]) == 0
    with Session(store.engine) as s:
        rows = s.exec(select(LoyaltyEntitlement)).all()
        assert len(rows) == 3 and all(json.loads(r.evidence_json)['lines'] for r in rows)
    assert process(store, policy, 'attached', now=LATER, updated_at=LATER.isoformat()) == 1000
    assert store.balance(SHOP, CUSTOMER) == 1000
    assert Reconciler(store, policy).recover_known(now=LATER + timedelta(days=1)) == 3
