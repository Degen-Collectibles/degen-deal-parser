"""Checkout races using real POS endpoints and isolated database connections."""
import asyncio
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from threading import Event

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import event

from app.loyalty.config import policy_from_settings
from app.loyalty.redemption import RedemptionError, reconcile
from app.loyalty.redemption_shopify import DiscountProvider, LOOKUP, USAGE
from app.routers.loyalty_redemption import build_router
from test_loyalty_domain import order, refund, SALE
from test_loyalty_pos import configuration, token, SHOP as REGISTER_SHOP
from test_loyalty_redemption import CancelProvider, cancelling, evidence, funded, reserve, CUSTOMER, SHOP
from test_loyalty_redemption_api import PATH
from test_loyalty_service import claim, finish, store


RESERVE = dict(action='reserve', reward_points=500, request_key='concurrent_cashier_1',
               variant_ids=['gid://shopify/ProductVariant/11'])


class LocalProvider(DiscountProvider):
    """Use real deactivation and unused checks with a simulated outstanding create."""
    def __init__(self):
        super().__init__(None, REGISTER_SHOP, 'synthetic', '1', '2')

    async def eligibility(self, ids):
        return {'requested': ids, 'eligible': ids}

    async def ensure_discount(self, row):
        return 'gid://shopify/DiscountCodeNode/1'

    async def order_evidence(self, row):
        return None

    async def query(self, query, variables):
        assert query in (LOOKUP, USAGE)
        return {'codeDiscountNodeByCode': None}


def post_purchase(store, settings, *, refunded=False, posting=True):
    purchase = order(60000, customer_id='gid://shopify/Customer/101')
    at = SALE
    if refunded:
        at += timedelta(minutes=1)
        purchase.update(financial_status='REFUNDED', refunds=[refund(60000)], updated_at=at.isoformat())
        purchase['refunds'][0]['lines'][0]['quantity'] = 1
    receipt = dict(order_id=purchase['id'], customer_id=purchase['customer_id'], updated_at=at.isoformat())
    store.receive(REGISTER_SHOP, 'refund' if refunded else 'sale', 'orders/updated', receipt, 'a'*64, at)
    return store.finish(store.claim(REGISTER_SHOP, now=at), purchase, policy_from_settings(settings),
                        posting=posting, now=at)


def register(store, provider):
    settings = configuration(
        loyalty_redemption_enabled=True, loyalty_redemption_all_staff_enabled=True,
        loyalty_redemption_provider_verified=True, loyalty_location_ids='2',
        loyalty_launch_at='2026-01-01T00:00:00Z', loyalty_processing_enabled=True,
        loyalty_posting_enabled=True, loyalty_read_access_verified=True, loyalty_budget_cents=0,
        loyalty_exception_owner='fixture', loyalty_evidence_retention_days=30,
        loyalty_ledger_retention_days=30, loyalty_backup_retention_days=30)
    assert post_purchase(store, settings) == 600
    app = FastAPI()
    app.include_router(build_router(store.engine, settings, lambda _: provider()))
    return settings, TestClient(app, headers={'Authorization': 'Bearer ' + token()})


@pytest.mark.parametrize('phase', ['create', 'refresh'])
@pytest.mark.parametrize('action', ['cancel', 'refund', 'paused_refund', 'queued_refund', 'processing_cancel'])
def test_register_during_provider_wait(store, phase, action):
    waiting, resume = Event(), Event()

    class Delayed(LocalProvider):
        async def pause(self):
            waiting.set()
            assert await asyncio.to_thread(resume.wait, 20)

        async def ensure_discount(self, row):
            if phase == 'create':
                await self.pause()
            return await super().ensure_discount(row)

        async def order_evidence(self, row):
            if phase == 'refresh' and row.state == 'ready':
                await self.pause()
            return None

    settings, client = register(store, Delayed)
    request = RESERVE
    if phase == 'refresh':
        ready = client.post(PATH, json=RESERVE).json()
        assert ready['state'] == 'ready'
        request = dict(action='refresh', redemption_id=ready['redemption_id'])
    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(client.post, PATH, json=request)
        try:
            assert waiting.wait(20)
            if action == 'cancel':
                rid = client.get(PATH).json()['pending']['redemption_id']
                cancelled = client.post(PATH, json=dict(action='cancel', redemption_id=rid))
                assert cancelled.status_code == 200 and not cancelled.json()['code']
                assert cancelled.json()['state'] == 'review'
            elif action == 'refund':
                assert post_purchase(store, settings, refunded=True) == -600
            elif action == 'paused_refund':
                # Processing observed a refund while ledger posting was paused.
                assert post_purchase(store, settings, refunded=True, posting=False) == 0
            else:
                topic = 'refunds/create' if action == 'queued_refund' else 'orders/cancelled'
                event = dict(order_id=order()['id'])
                if action == 'queued_refund':
                    event['refund_id'] = refund(60000)['id']
                store.receive(REGISTER_SHOP, action, topic, event, 'b'*64, SALE)
                if action == 'processing_cancel':
                    assert store.claim(REGISTER_SHOP, now=SALE) is not None
        finally:
            resume.set()
        result = future.result(timeout=20)
    assert not result.json().get('code')
    if action != 'cancel':
        assert result.status_code == 409 and result.json()['error'] == 'insufficient_points'
    else:
        assert result.status_code == 200 and result.json()['state'] == 'review'
    assert client.get(PATH).json()['reserved_points'] == 500
    assert store.rebuild_check(REGISTER_SHOP) == []


def test_pending_reversals_only_withhold_the_affected_purchase_once(store):
    rewards = funded(store)
    other = order(60000, id='gid://shopify/Order/852')
    store.receive(SHOP, 'another-sale', 'orders/create', dict(order_id=other['id']), 'b'*64, SALE)
    assert finish(store, claim(store), other) == 600
    for key in ('one', 'two'):
        store.receive(SHOP, key, 'refunds/create', dict(order_id=order()['id']), 'c'*64, SALE)
    assert rewards.overview(SHOP, CUSTOMER) == dict(
        balance_points=1600, reserved_points=0, available_points=600, needs_review=True)
    assert reserve(rewards).state == 'reserved'
    assert store.rebuild_check(SHOP) == []


@pytest.mark.parametrize('partial', [False, True])
def test_uncertain_cancellation_preserves_concurrent_settlement(store, partial):
    rewards = funded(store)
    row = cancelling(rewards)

    class SaleDuringDeactivation(CancelProvider):
        async def deactivate(self, current):
            rewards.settle(SHOP, current.id, evidence(current, partial_refund=partial))

    result = asyncio.run(reconcile(rewards, SaleDuringDeactivation(unused=False), row, cashier_cancel=True))
    expected = ('review', 'partial_refund_review') if partial else ('committed', '')
    for current in (result, rewards.get(SHOP, row.id)):
        assert (current.state, current.reason) == expected
        assert current.debit_ledger_id and not current.restore_ledger_id
    assert rewards.overview(SHOP, row.customer_id)['reserved_points'] == 0
    assert store.rebuild_check(SHOP) == []


@pytest.mark.parametrize('switch', ['loyalty_redemption_enabled', 'loyalty_redemption_all_staff_enabled',
                                    'loyalty_redemption_provider_verified'])
def test_issuance_switch_changed_during_provider_call(store, switch):
    class Paused(LocalProvider):
        async def ensure_discount(self, row):
            setattr(settings, switch, False)
            return await super().ensure_discount(row)

    settings, client = register(store, Paused)
    result = client.post(PATH, json=RESERVE)
    assert result.status_code == 503 and not result.json().get('code')
    setattr(settings, switch, True)
    assert client.get(PATH).json()['reserved_points'] == 500


def test_cancel_reads_the_settled_row_after_obtaining_account_lock(store):
    if store.engine.dialect.name != 'postgresql':
        pytest.skip('SQLite takes the writer lock before the first read')
    rewards = funded(store)
    row = reserve(rewards)
    rewards.transition(SHOP, row.id, 'cancelling')
    waiting, resume = Event(), Event()

    def delay_account_lock(conn, cursor, sql, params, context, many):
        if not waiting.is_set() and 'FROM loyalty_account ' in sql and 'FOR UPDATE' in sql:
            waiting.set()
            assert resume.wait(20)

    event.listen(store.engine, 'before_cursor_execute', delay_account_lock)
    try:
        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(rewards.release_cancelled, SHOP, row.id)
            try:
                assert waiting.wait(20)
                assert rewards.settle(SHOP, row.id, evidence(row)).state == 'committed'
            finally:
                resume.set()
            with pytest.raises(RedemptionError, match='reservation_not_releasable'):
                future.result(timeout=20)
    finally:
        event.remove(store.engine, 'before_cursor_execute', delay_account_lock)
    assert rewards.get(SHOP, row.id).state == 'committed'
    assert store.rebuild_check(SHOP) == []


@pytest.mark.parametrize('topic', ['refunds/create', 'orders/cancelled'])
def test_pending_reversal_cannot_back_a_tier_discount(store, topic, monkeypatch):
    from datetime import datetime
    import json
    from app.loyalty import levels
    from sqlmodel import Session, select
    from app.loyalty.models import LoyaltyEntitlement, LoyaltyLevelDiscountAudit
    from app.routers import loyalty_pos

    settings, client = register(store, LocalProvider)
    settings.loyalty_levels_enabled = True
    settings.loyalty_levels_start_at = '2026-01-01T00:00:00Z'
    client.app.include_router(loyalty_pos.build_router(store.engine, settings))

    class TierClock(datetime):
        @classmethod
        def now(cls, tz=None):
            return (SALE + timedelta(days=1)).astimezone(tz)

    monkeypatch.setattr(levels, 'datetime', TierClock)
    path = PATH.removesuffix('/rewards')
    oid = 'gid://shopify/Order/737'
    with Session(store.engine) as s:
        s.add(LoyaltyEntitlement(shop=REGISTER_SHOP, customer_id='gid://shopify/Customer/101',
                                 order_id=oid, net_cents=100000, status='eligible',
                                 evidence_json=json.dumps({'processed_at': SALE.isoformat()})))
        s.commit()
    tier = dict(line_count=1, level_name='Silver', discount_bps=250)
    # The first response may still be on its way to the register.
    assert client.post(path+'/level-discount', json=tier).status_code == 200
    store.receive(REGISTER_SHOP, 'tier-reversal', topic, dict(order_id=oid), 'b'*64, SALE)
    for processing in (False, True):
        if processing:
            assert store.claim(REGISTER_SHOP, now=SALE).order_id == oid
        snapshot = client.get(path).json()
        status = client.post(path+'/level-discount', json=tier).status_code
        # The unrelated 600-dollar purchase remains visible and spendable.
        assert (snapshot['level']['spend'], snapshot['level_discount_available'], status) == (60000, False, 409)
        assert client.get(PATH).json()['available_points'] == 600
    with Session(store.engine) as s:
        assert len(s.exec(select(LoyaltyLevelDiscountAudit)).all()) == 1


@pytest.mark.parametrize('full', [True, False])
def test_refund_settlement_before_earning_worker_withholds_only_stale_purchase(store, full):
    from app.loyalty.levels import customer_level
    from test_loyalty_refund_recovery import earn, proof

    rewards = funded(store)
    row = reserve(rewards)
    at = SALE + timedelta(minutes=1)
    purchase = order(100000, updated_at=at.isoformat(), refunds=[refund(100000 if full else 10000)],
                     financial_status='REFUNDED' if full else 'PARTIALLY_REFUNDED')
    purchase['refunds'][0]['lines'][0]['quantity'] = int(full)
    rewards.settle(SHOP, row.id, proof(row, purchase), now=at)

    def spend():
        return customer_level(store.engine, SHOP, '3', start_at=SALE-timedelta(days=1), now=at)['spend']

    snapshot = rewards.overview(SHOP, CUSTOMER)
    assert (spend(), snapshot['available_points'], snapshot['reserved_points']) == (0, 0, 0)
    assert snapshot['balance_points'] == (0 if full else 500)
    # A newer timestamp is not proof that an already confirmed refund vanished.
    for offset in (0, 1):
        missing = order(100000, updated_at=(at + timedelta(seconds=offset)).isoformat())
        assert earn(store, missing, f'missing-{offset}') == 0
        assert spend() == 0 and rewards.overview(SHOP, CUSTOMER)['available_points'] == 0
    store.receive(SHOP, 'worker', 'refunds/create', dict(order_id=purchase['id']), 'c'*64, at)
    assert finish(store, claim(store, at), purchase, now=at) == (0 if full else -100)
    assert spend() == (0 if full else 90000)
    assert rewards.overview(SHOP, CUSTOMER)['available_points'] == (0 if full else 400)
    assert store.rebuild_check(SHOP) == []


@pytest.mark.parametrize('change', ['closed', 'deletion', 'merge', 'revoked'])
def test_attached_customer_is_not_an_issuance_grant(store, change):
    from datetime import datetime, timezone
    import json
    from sqlmodel import Session, select
    from app.loyalty import customer_account, member_codes
    from app.loyalty.models import LoyaltyEntitlement, LoyaltyLevelDiscountAudit, RewardsDeletionRequest
    from app.routers import loyalty_pos
    from test_loyalty_member_codes import enabled

    shop = REGISTER_SHOP
    gid = 'gid://shopify/Customer/101'
    settings, client = register(store, LocalProvider)
    settings.loyalty_levels_enabled = True
    settings.loyalty_levels_start_at = '2026-01-01T00:00:00Z'
    client.app.include_router(loyalty_pos.build_router(store.engine, settings))
    with Session(store.engine) as s:
        s.add(LoyaltyEntitlement(shop=shop, customer_id=gid, order_id='gid://shopify/Order/737',
                                 net_cents=100000, status='eligible',
                                 evidence_json=json.dumps({'processed_at': datetime.now(timezone.utc).isoformat()})))
        s.commit()
    path = PATH.removesuffix('/rewards')
    level = client.get(path).json()['level']
    tier = dict(line_count=1, level_name=level['name'], discount_bps=level['rate_bps'])
    assert client.post(path+'/level-discount', json=tier).status_code == 200
    assert client.get(PATH).json()['issuance_enabled']
    cards = enabled(loyalty_location_ids='2', loyalty_launch_at='2026-01-01T00:00:00Z')
    card = member_codes.issue(store.engine, cards, shop, '101')
    assert member_codes.resolve(store.engine, cards, shop, card) == '101'
    if change == 'closed':
        customer_account.close_account(store.engine, shop, '101')
    elif change == 'deletion':
        # A deletion request alone must suffice, even if the closure flag is missing.
        with Session(store.engine) as s:
            s.add(RewardsDeletionRequest(shop=shop, customer='101'))
            s.commit()
    elif change == 'merge':
        store.receive(shop, 'merge', 'customers/merge', dict(merge_ids=[gid], merge_status='completed'), 'b'*64)
    else:
        assert member_codes.revoke(store.engine, shop, '101')
    assert member_codes.resolve(store.engine, cards, shop, card) is None
    snapshot = client.get(path).json()
    assert snapshot['balance_points'] == '600' and not snapshot.get('level_discount_available')
    assert client.post(path+'/level-discount', json=tier).status_code == 409
    with Session(store.engine) as s:
        assert len(s.exec(select(LoyaltyLevelDiscountAudit)).all()) == 1
    assert not client.get(PATH).json()['issuance_enabled']
    for body in (dict(action='eligibility', variant_ids=RESERVE['variant_ids']), RESERVE):
        answer = client.post(PATH, json=body)
        assert answer.status_code == 409 and not answer.json().get('code')
    assert client.get(PATH).json()['reserved_points'] == 0
    if change in ('closed', 'revoked'):
        if change == 'closed':
            customer_account.reopen_account(store.engine, shop, '101')
        assert member_codes.issue(store.engine, cards, shop, '101') != card
        assert member_codes.resolve(store.engine, cards, shop, card) is None
        assert client.post(PATH, json=RESERVE).json()['state'] == 'ready'


@pytest.mark.parametrize('phase', ['eligibility', 'prepare', 'refresh'])
def test_close_during_provider_call_cannot_issue_or_release(store, phase):
    from app.loyalty.customer_account import close_account

    class Closing(LocalProvider):
        async def eligibility(self, ids):
            if phase == 'eligibility':
                close_account(store.engine, REGISTER_SHOP, '101')
            return await super().eligibility(ids)

        async def ensure_discount(self, row):
            if phase == 'prepare':
                close_account(store.engine, REGISTER_SHOP, '101')
            return await super().ensure_discount(row)

        async def order_evidence(self, row):
            if phase == 'refresh':
                close_account(store.engine, REGISTER_SHOP, '101', request_deletion=True)
            return None

    _, client = register(store, Closing)
    result = client.post(PATH, json=RESERVE)
    if phase == 'refresh':
        result = client.post(PATH, json=dict(action='refresh', redemption_id=result.json()['redemption_id']))
    assert result.status_code == 409 and not result.json().get('code')
    state = client.get(PATH).json()
    assert not state['issuance_enabled']
    if phase == 'eligibility':
        assert state['pending'] is None and state['reserved_points'] == 0
        return
    assert state['reserved_points'] == 500
    rid = state['pending']['redemption_id']
    for body in (RESERVE, dict(action='refresh', redemption_id=rid)):
        denied = client.post(PATH, json=body)
        assert denied.status_code == 409 and not denied.json().get('code')
    cancel = client.post(PATH, json=dict(action='cancel', redemption_id=rid))
    assert cancel.json()['state'] == 'review' and not cancel.json().get('code')
    assert client.get(PATH).json()['reserved_points'] == 500
    assert store.rebuild_check(REGISTER_SHOP) == []


def test_closed_account_concurrent_sale_and_refund_replays_reconcile_once(store):
    from threading import Barrier
    from app.loyalty.customer_account import close_account

    callbacks = Barrier(2, timeout=20)
    refunded = False

    class Concurrent(LocalProvider):
        async def order_evidence(self, row):
            await asyncio.to_thread(callbacks.wait)
            return evidence(row, customer_id=row.customer_id, full_refund=refunded,
                            updated_at=SALE + timedelta(minutes=int(refunded)))

    _, client = register(store, Concurrent)
    ready = client.post(PATH, json=RESERVE).json()
    request = dict(action='refresh', redemption_id=ready['redemption_id'])
    close_account(store.engine, REGISTER_SHOP, '101', request_deletion=True)
    with ThreadPoolExecutor(max_workers=2) as pool:
        for refunded, expected, balance in [(False, 'committed', 100), (True, 'restored', 600)]:
            futures = [pool.submit(client.post, PATH, json=request) for _ in range(2)]
            for future in futures:
                response = future.result(timeout=30)
                assert response.status_code == 200, response.json().get('error')
                assert response.json()['state'] == expected and response.json()['code'] is None
            overview = client.get(PATH).json()
            assert not overview['issuance_enabled'] and overview['reserved_points'] == 0
            assert overview['balance_points'] == balance
            assert store.rebuild_check(REGISTER_SHOP) == []


def test_sale_observation_between_ready_and_overview_suppresses_issuance(store):
    from app.loyalty.redemption import Redemptions

    _, client = register(store, LocalProvider)
    ready = client.post(PATH, json=RESERVE).json()
    rid = ready['redemption_id']
    assert client.post(PATH, json=dict(action='refresh', redemption_id=rid)).json()['code']
    assert client.get(PATH).json()['issuance_enabled']
    rewards = Redemptions(store)
    row = rewards.get(REGISTER_SHOP, rid)
    rewards.observe(REGISTER_SHOP, rid, evidence(row, customer_id=row.customer_id))
    overview = client.get(PATH).json()
    assert not overview['issuance_enabled'] and overview['reserved_points'] == 500
    assert overview['pending']['redemption_id'] == rid and 'code' not in overview['pending']
