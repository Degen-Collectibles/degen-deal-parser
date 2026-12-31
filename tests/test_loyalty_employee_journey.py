"""Private employee trial across the customer, register and signed receipt boundaries.

Only Shopify is simulated. Each run starts with an empty database, no seed points,
and a register that learns which account to use by reading the member's QR image.
"""
import asyncio
import base64
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import cv2
import httpx
import numpy as np
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlmodel import Session, select

from app.loyalty import redemption, redemption_shopify as provider, worker
from app.loyalty.config import policy_from_settings
from app.loyalty.domain import fingerprint
from app.loyalty.models import LoyaltyEntitlement, LoyaltyInbox, LoyaltyLedger, LoyaltyRedemption
from app.loyalty.reward_policy import Reward
from app.loyalty.service import PILOT_EXCLUSION, canonical_evidence, naive
from app.routers import loyalty_member, loyalty_pos, loyalty_redemption, rewards_customer
from app.routers import shopify_loyalty_webhooks as hooks
from test_loyalty_customer import BASE, customer_settings, mock_shopify_oauth, sign_in
from test_loyalty_domain import refund
from test_loyalty_pos import SHOP, token
from test_loyalty_register_flow import CUSTOMER, RegisterShop, VARIANT, purchase
from test_loyalty_service import store
from test_loyalty_webhook import SECRET, send


class EmployeeShop(RegisterShop):
    """The cashier can also abandon the cart before the second tender."""
    deactivated = False

    async def query(self, query, variables):
        if 'RewardOrders' in query and 'gid://shopify/Order/12' not in self.orders:
            assert variables == {'query': 'discount_code:' + self.code}
            return {'orders': {'nodes': [], 'pageInfo': {'hasNextPage': False}}}
        if query == provider.DEACTIVATE:
            assert variables == {'id': self.discount['id']}
            self.deactivated = True
            return {'discountCodeDeactivate': {'codeDiscountNode': variables, 'userErrors': []}}
        if query == provider.USAGE:
            assert self.deactivated and variables == {'code': self.code}
            return {'codeDiscountNodeByCode': {
                'id': self.discount['id'],
                'codeDiscount': dict(title=self.discount['codeDiscount']['title'],
                                     status='EXPIRED', asyncUsageCount=0)}}
        return await super().query(query, variables)


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    def no_network(*args, **kwargs):
        pytest.fail('Employee trial attempted to contact an external provider')

    # Allow the in-process ASGI and Customer Account mock transports only.
    monkeypatch.setattr(httpx.HTTPTransport, 'handle_request', no_network)
    monkeypatch.setattr(httpx.AsyncHTTPTransport, 'handle_async_request', no_network)


@pytest.mark.parametrize('abandon_cart', [True, False], ids=['cancel', 'redeem-refund'])
def test_employee_checkout_from_sign_in_to_reconciled_balance(store, monkeypatch, abandon_cart):
    base = datetime.now(timezone.utc).replace(microsecond=0) - timedelta(minutes=3)
    settings = customer_settings(
        loyalty_native_app_enabled=True, loyalty_wallet_enrollment_enabled=False,
        loyalty_pilot_enabled=True, loyalty_pilot_customer_ids='101,102', loyalty_location_ids='2',
        loyalty_launch_at=(base - timedelta(days=1)).isoformat(), shopify_webhook_secret=SECRET,
        loyalty_receiving_enabled=True, loyalty_processing_enabled=True, loyalty_posting_enabled=True,
        loyalty_receipt_retention_days=30, loyalty_evidence_retention_days=30,
        loyalty_ledger_retention_days=30, loyalty_backup_retention_days=30, loyalty_budget_cents=0,
        loyalty_read_access_verified=True, loyalty_exception_owner='fixture',
        loyalty_redemption_enabled=True, loyalty_redemption_all_staff_enabled=True,
        loyalty_redemption_provider_verified=True)
    shop = EmployeeShop()
    policy = policy_from_settings(settings)
    monkeypatch.setattr(hooks, 'settings', settings)
    monkeypatch.setattr(hooks, 'store', store)
    monkeypatch.setattr(provider, 'Reader', lambda *args, **kwargs: shop)

    def discount_provider(client):
        api = provider.DiscountProvider(client, SHOP, 'synthetic', '1', '2')
        api.query = shop.query
        return api

    app = FastAPI()
    app.include_router(hooks.router)
    for module in (rewards_customer, loyalty_member, loyalty_pos):
        app.include_router(module.build_router(store.engine, settings))
    app.include_router(loyalty_redemption.build_router(store.engine, settings, discount_provider))

    with TestClient(app, base_url=BASE) as browser, TestClient(app, base_url=BASE) as phone, TestClient(app) as pos:
        pos.headers['Authorization'] = 'Bearer ' + token()

        def mobile(customer):
            with monkeypatch.context() as identity:
                mock_shopify_oauth(identity, customer)
                return phone.get('/rewards/app/mobile', headers={'Authorization': f'Bearer token-for-{customer}'})

        def scan(image):
            pixels = cv2.imdecode(np.frombuffer(image, np.uint8), cv2.IMREAD_GRAYSCALE)
            code, _, _ = cv2.QRCodeDetector().detectAndDecode(pixels)
            if not code:  # Some valid masks evade the default detector. Never retry a wrong value.
                code, _, _ = cv2.QRCodeDetectorAruco().detectAndDecode(pixels)
            assert code
            assert browser.post(loyalty_member.PATH, json={'code': code}).status_code == 401
            match = pos.post(loyalty_member.PATH, json={'code': code})
            assert match.status_code == 200
            return match.json()['customer_id']

        def deliver(record, key, topic='orders/paid'):
            shop.orders[record['id']] = record
            number = int(record['id'].split('/')[-1])
            customer = int(record['customer_id'].split('/')[-1])
            if topic == 'refunds/create':
                payload = {'id': int(record['refunds'][-1]['id'].split('/')[-1]), 'order_id': number}
            else:
                payload = {'id': number, 'customer': {'id': customer}, 'updated_at': record['updated_at']}
            headers = {'x-shopify-shop-domain': SHOP, 'x-shopify-topic': topic,
                       'x-shopify-webhook-id': key, 'x-shopify-event-id': key}
            invalid = send(pos, payload, **headers, **{'x-shopify-hmac-sha256': 'bad'})
            assert invalid.status_code == 401
            receipt = send(pos, payload, **headers)
            assert receipt.status_code == 200 and receipt.json()['accepted']
            assert send(pos, payload, **headers).json() == receipt.json()
            assert asyncio.run(worker.process_one(store, shop, policy, settings))
            assert not asyncio.run(worker.process_one(store, shop, policy, settings))
            with Session(store.engine) as session:
                event = session.get(LoyaltyInbox, receipt.json()['receipt_id'])
                assert (event.topic, event.order_id, event.attempts, event.status) == (topic, record['id'], 1, 'done')

        def check_balance(points, reserved=0):
            page = browser.get('/rewards/app/')
            assert f'<h1>{points} <small>points' in page.text
            profile = mobile(employee).json()
            assert profile['redemption_available'] and not profile['earning_paused']
            snapshot = profile['snapshot']
            assert int(snapshot['balance_points']) == points
            assert snapshot['available_points'] == points - reserved and snapshot['reserved_points'] == reserved
            assert not snapshot['updates_pending'] and not snapshot['needs_review']
            assert int(pos.get(customer_path).json()['balance_points']) == points
            status = pos.get(rewards_path).json()
            assert status['available_points'] == points - reserved and status['reserved_points'] == reserved
            assert int(mobile(other).json()['snapshot']['balance_points']) == 20

        # Use the web sign-in an employee can access without TestFlight.
        with monkeypatch.context() as identity:
            mock_shopify_oauth(identity, '101')
            assert 'Show my member code' in sign_in(browser).text
        employee = scan(browser.get('/rewards/app/card.png').content)
        other = scan(base64.b64decode(mobile('102').json()['native_card']))
        assert (employee, other) == ('101', '102')
        assert scan(base64.b64decode(mobile(employee).json()['native_card'])) == employee
        customer_path = f'/api/loyalty/pos/customers/{employee}'
        rewards_path = customer_path + '/rewards'
        reservation = dict(action='reserve', reward_points=500, variant_ids=[VARIANT],
                           request_key='employee_checkout_01')

        # An outsider's real-looking receipt grants neither points nor a benefit.
        assert mobile('103').status_code == 403
        outside = dict(purchase(14, base, 50000), customer_id='gid://shopify/Customer/103')
        deliver(outside, 'outside')
        assert store.balance(SHOP, outside['customer_id']) == 0
        denied = pos.post('/api/loyalty/pos/customers/103/rewards', json=reservation)
        assert denied.status_code == 409 and denied.json()['error'] == 'customer_unavailable'
        deliver(dict(purchase(13, base, 2000), customer_id=f'gid://shopify/Customer/{other}'), 'other')
        check_balance(0)
        first = dict(purchase(11, base, 50000), customer_id=f'gid://shopify/Customer/{employee}')
        deliver(first, 'paid')
        deliver(first, 'updated', 'orders/updated')
        check_balance(500)

        with monkeypatch.context() as clock:
            clock.setattr(redemption, 'naive', lambda value=None: naive(value or base + timedelta(seconds=30)))
            row = pos.post(rewards_path, json=reservation).json()
            assert row['state'] == 'ready' and row['code'] == shop.code and row['discount_cents'] == 1000
            assert pos.post(rewards_path, json=reservation).json() == row
        check_balance(500, reserved=500)
        refresh = dict(action='refresh', redemption_id=row['redemption_id'])
        assert pos.post(f'/api/loyalty/pos/customers/{other}/rewards', json=refresh).status_code == 409

        if abandon_cart:
            result = pos.post(rewards_path, json=dict(refresh, action='cancel')).json()
            assert shop.deactivated and result['state'] == 'cancelled' and result['code'] is None
            # A delayed register retry cannot revive the cancelled code or hold.
            replay = pos.post(rewards_path, json=reservation)
            assert replay.status_code == 409 and replay.json()['error'] == 'redemption_not_ready'
            assert pos.post(rewards_path, json=refresh).json() == result
            deliver(first, 'after-cancel', 'orders/updated')
            expected = [20, 500]
        else:
            sale = purchase(12, base + timedelta(minutes=1), 9000, discount=1000)
            sale['lines'][0]['quantity'] = 2
            deliver(sale, 'discounted')
            for _ in range(2):
                assert pos.post(rewards_path, json=refresh).json()['state'] == 'committed'
            check_balance(90)
            # Return one of two $45 items. Reduce earnings but leave the spent
            # reward in review without a second hold on the remaining points.
            partial, remainder = refund(4500, rid=30), refund(4500, rid=31)
            partial['lines'][0]['quantity'] = remainder['lines'][0]['quantity'] = 1
            sale.update(financial_status='PARTIALLY_REFUNDED', updated_at=(base + timedelta(seconds=90)).isoformat(),
                        refunds=[partial])
            deliver(sale, 'partial', 'refunds/create')
            assert pos.post(rewards_path, json=refresh).json()['state'] == 'review'
            with Session(store.engine) as session:
                assert session.get(LoyaltyRedemption, row['redemption_id']).reason == 'partial_refund_review'
            check_balance(45)
            sale.update(financial_status='REFUNDED', updated_at=(base + timedelta(minutes=2)).isoformat(),
                        refunds=[partial, remainder])
            deliver(sale, 'returned', 'refunds/create')
            for _ in range(2):
                assert pos.post(rewards_path, json=refresh).json()['state'] == 'restored'
            expected = [-500, -45, -45, 20, 90, 500, 500]
        check_balance(500)
        assert store.rebuild_check(SHOP) == []
        with Session(store.engine) as session:
            assert sorted(session.exec(select(LoyaltyLedger.delta))) == expected


@pytest.mark.parametrize('held', [False, True], ids=['excluded-first', 'already-flagged'])
@pytest.mark.parametrize('returned', [False, True], ids=['paid', 'refunded'])
def test_reward_cannot_reassign_retained_order_identity(store, monkeypatch, held, returned):
    """Reward reconciliation runs before the earning worker sees the new customer."""
    base = datetime.now(timezone.utc).replace(microsecond=0) - timedelta(minutes=4)
    policy = policy_from_settings(customer_settings(
        loyalty_pilot_enabled=True, loyalty_pilot_customer_ids='101,102', loyalty_location_ids='2',
        loyalty_launch_at=(base - timedelta(days=1)).isoformat()))
    rewards = redemption.Redemptions(store, policy_getter=lambda: policy)
    outsider = 'gid://shopify/Customer/103'

    def process(record, key, seconds):
        at = base + timedelta(seconds=seconds)
        event = dict(order_id=record['id'], customer_id=record['customer_id'], updated_at=record['updated_at'])
        store.receive(SHOP, key, 'orders/updated', event, fingerprint(event), at)
        return store.finish(store.claim(SHOP, now=at), record, policy, posting=True, now=at)

    assert process(purchase(11, base, 50000), 'fund', 10) == 500
    row = rewards.reserve(SHOP, '101', 'a'*64, 'employee_trial_01', Reward.for_points(500),
                          eligibility={'eligible': [VARIANT], 'requested': [VARIANT]},
                          now=base + timedelta(seconds=15))
    row = rewards.transition(SHOP, row.id, 'ready', provider_id='1', now=base + timedelta(seconds=16))
    sale = purchase(12, base + timedelta(minutes=1), 9000, discount=1000)
    if held:
        # A prior reassignment remains on hold even after the provider changes
        # back to the original employee and customer IDs now match again.
        assert process(sale, 'original', 63) == 90
    changed = dict(sale, customer_id=outsider, updated_at=(base + timedelta(seconds=64)).isoformat())
    assert process(changed, 'outside', 65) == 0
    with Session(store.engine) as session:
        retained = session.exec(select(LoyaltyEntitlement).where(LoyaltyEntitlement.order_id == sale['id'])).one()
        assert retained.identity_hold is held
        if not held:
            assert retained.observed_evidence_json == PILOT_EXCLUSION and retained.account_id is None
        retained_id = retained.id

    sale['updated_at'] = (base + timedelta(seconds=67)).isoformat()
    if returned:
        sale.update(financial_status='REFUNDED', refunds=[refund(9000)])
        sale['refunds'][0]['lines'][0]['quantity'] = 1
    shop = RegisterShop()
    shop.orders[sale['id']] = sale
    shop.code = row.code
    api = provider.DiscountProvider(None, SHOP, 'synthetic', '1', '2')
    api.query = shop.query
    monkeypatch.setattr(provider, 'Reader', lambda *args, **kwargs: shop)
    with pytest.raises(redemption.RedemptionError, match='identity_review'):
        asyncio.run(redemption.reconcile(rewards, api, row))
    assert rewards.get(SHOP, row.id).state == 'review'
    with pytest.raises(redemption.RedemptionError, match='identity_review'):
        rewards.adjudicate_reviewed(SHOP, row.id, fingerprint(canonical_evidence(sale)),
                                     'restore' if returned else 'debit', 'case-01',
                                     lambda *_: SimpleNamespace(id=1))
    assert process(sale, 'delayed', 80) == 0
    with Session(store.engine) as session:
        retained = session.get(LoyaltyEntitlement, retained_id)
        assert retained.customer_id == (CUSTOMER if held else outsider)
        assert retained.identity_hold and retained.reason == 'identity_reassignment'
        assert sorted(session.exec(select(LoyaltyLedger.delta))) == ([90, 500] if held else [500])
    assert rewards.overview(SHOP, '101')['reserved_points'] == 500
    assert store.balance(SHOP, outsider) == 0 and store.rebuild_check(SHOP) == []
