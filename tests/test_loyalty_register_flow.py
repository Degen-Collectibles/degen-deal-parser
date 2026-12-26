"""Register pilot rehearsal. Signed local deliveries and an in-memory Shopify double."""
import asyncio
from datetime import datetime, timedelta, timezone

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlmodel import Session, select

from app.loyalty import redemption, redemption_shopify as provider, worker
from app.loyalty.config import policy_from_settings
from app.loyalty.models import LoyaltyLedger
from app.loyalty.service import naive
from app.routers import loyalty_redemption, shopify_loyalty_webhooks as hooks
from test_loyalty_domain import order, refund
from test_loyalty_pos import SHOP, configuration, token
from test_loyalty_redemption_api import PATH
from test_loyalty_redemption_provider import fixture as discount_fixture
from test_loyalty_service import store
from test_loyalty_webhook import SECRET, send


CUSTOMER = 'gid://shopify/Customer/101'
VARIANT = 'gid://shopify/ProductVariant/11'


def purchase(number, paid, cents, discount=0):
    created = paid + timedelta(seconds=2)
    record = order(cents, id=f'gid://shopify/Order/{number}', customer_id=CUSTOMER,
                   created_at=created.isoformat(), updated_at=created.isoformat(),
                   processed_at=(paid + timedelta(seconds=1)).isoformat())
    record['payments'][0]['processed_at'] = paid.isoformat()
    record['lines'][0].update(original_cents=cents + discount, discounts_cents=[discount])
    return record


class RegisterShop:
    """Respond only to the known catalog, discount and order queries."""
    def __init__(self):
        self.orders = {}
        self.discount = None
        self.code = None

    async def order(self, order_id, shop_id):
        assert shop_id == 'gid://shopify/Shop/1'
        return self.orders[order_id]

    async def query(self, query, variables):
        if query == provider.CATALOG:
            assert variables['ids'] == [VARIANT]
            return {'shop': dict(id='gid://shopify/Shop/1', myshopifyDomain=SHOP,
                                 currencyCode='USD', taxesIncluded=False),
                    'nodes': [{'__typename': 'ProductVariant', 'id': VARIANT,
                               'inventoryItem': {'requiresShipping': True}, 'product': {'isGiftCard': False}}]}
        if query == provider.LOOKUP:
            assert not self.code or self.code == variables['code']
            return {'codeDiscountNodeByCode': self.discount}
        if query == provider.CREATE:
            assert self.discount is None
            spec = variables['input']
            assert spec['context']['customers']['add'] == [CUSTOMER]
            assert spec['customerGets']['value']['discountAmount']['amount'] == '10.00'
            assert spec['minimumRequirement']['subtotal']['greaterThanOrEqualToSubtotal'] == '50.00'
            assert spec['usageLimit'] == 1 and not any(spec['combinesWith'].values())
            self.code = spec['code']
            _, self.discount = discount_fixture()
            details = self.discount['codeDiscount']
            details.update({key: spec[key] for key in ('title', 'startsAt', 'endsAt')})
            details['context']['customers'] = [{'id': CUSTOMER}]
            details['minimumRequirement']['greaterThanOrEqualToSubtotal']['amount'] = '50.00'
            return {'discountCodeBasicCreate': {'codeDiscountNode': {'id': self.discount['id']}, 'userErrors': []}}
        sale = self.orders['gid://shopify/Order/12']
        if 'RewardOrders' in query:
            assert variables == {'query': 'discount_code:' + self.code}
            return {'orders': {'nodes': [{'id': sale['id']}], 'pageInfo': {'hasNextPage': False}}}
        assert 'RewardOrderDiscount' in query and variables == {'id': sale['id']}
        return {'order': {'id': sale['id'], 'updatedAt': sale['updated_at'],
                          'lineItems': {'nodes': [{'id': sale['lines'][0]['id'], 'variant': {'id': VARIANT}}],
                                        'pageInfo': {'hasNextPage': False}},
                          'discountApplications': {'nodes': [{'__typename': 'DiscountCodeApplication', 'code': self.code}],
                                                   'pageInfo': {'hasNextPage': False}}}}


@pytest.mark.parametrize('settle_first', [True, False])
def test_register_earn_redeem_refund_and_duplicate_events(store, monkeypatch, settle_first):
    base = datetime.now(timezone.utc).replace(microsecond=0) - timedelta(minutes=3)
    settings = configuration(
        loyalty_receiving_enabled=True, loyalty_processing_enabled=True, loyalty_posting_enabled=False,
        loyalty_pilot_enabled=True, loyalty_pilot_customer_ids='101', loyalty_location_ids='2',
        loyalty_launch_at=(base - timedelta(days=1)).isoformat(), shopify_webhook_secret=SECRET,
        loyalty_receipt_retention_days=30, loyalty_evidence_retention_days=30,
        loyalty_ledger_retention_days=30, loyalty_backup_retention_days=30, loyalty_budget_cents=0,
        loyalty_read_access_verified=True, loyalty_exception_owner='fixture',
        loyalty_redemption_enabled=False, loyalty_redemption_all_staff_enabled=True,
        loyalty_redemption_provider_verified=True)
    policy = policy_from_settings(settings)
    shop = RegisterShop()
    monkeypatch.setattr(hooks, 'settings', settings)
    monkeypatch.setattr(hooks, 'store', store)
    monkeypatch.setattr(provider, 'Reader', lambda *args, **kwargs: shop)

    def fake_provider(client):
        result = provider.DiscountProvider(client, SHOP, 'synthetic', '1', '2')
        result.query = shop.query
        return result

    app = FastAPI()
    app.include_router(hooks.router)
    app.include_router(loyalty_redemption.build_router(store.engine, settings, fake_provider))
    with TestClient(app) as client:
        auth = {'Authorization': 'Bearer ' + token()}

        def deliver(record, key, topic='orders/paid'):
            shop.orders[record['id']] = record
            number = int(record['id'].split('/')[-1])
            payload = ({'id': 30, 'order_id': number} if topic == 'refunds/create' else
                       {'id': number, 'customer': {'id': 101}, 'updated_at': record['updated_at']})
            headers = {'x-shopify-shop-domain': SHOP, 'x-shopify-topic': topic,
                       'x-shopify-webhook-id': key, 'x-shopify-event-id': key}
            for _ in range(2):
                assert send(client, payload, **headers).status_code == 200
            assert asyncio.run(worker.process_one(store, shop, policy, settings))
            assert not asyncio.run(worker.process_one(store, shop, policy, settings))

        # A signed duplicate receipt never creates a duplicate ledger entry.
        first = purchase(11, base, 50000)
        deliver(first, 'preview')
        assert store.balance(SHOP, CUSTOMER) == 0
        settings.loyalty_posting_enabled = True
        deliver(first, 'paid')
        deliver(first, 'updated', 'orders/updated')
        assert store.balance(SHOP, CUSTOMER) == 500

        settings.loyalty_redemption_enabled = True
        reservation = dict(action='reserve', reward_points=500, variant_ids=[VARIANT],
                           request_key='synthetic_checkout_01')
        # Use a fixed reservation time before the second tender, with no sleeps.
        with monkeypatch.context() as clock:
            clock.setattr(redemption, 'naive', lambda value=None: naive(value or base + timedelta(seconds=30)))
            row = client.post(PATH, json=reservation, headers=auth)
            assert row.status_code == 200, row.text
            assert row.json()['state'] == 'ready' and row.json()['code'] == shop.code
            assert client.post(PATH, json=reservation, headers=auth).json() == row.json()
        status = client.get(PATH, headers=auth).json()
        assert status['reserved_points'] == 500 and status['available_points'] == 0
        assert status['issuance_enabled']
        refresh = dict(action='refresh', redemption_id=row.json()['redemption_id'])

        def reconcile(expected):
            result = client.post(PATH, json=refresh, headers=auth)
            assert result.status_code == 200, result.text
            assert result.json()['state'] == expected and result.json()['code'] is None

        sale = purchase(12, base + timedelta(minutes=1), 9000, discount=1000)
        shop.orders[sale['id']] = sale
        if settle_first:
            reconcile('committed')
        deliver(sale, 'paid-second')
        reconcile('committed')
        assert store.balance(SHOP, CUSTOMER) == 90
        sale.update(financial_status='REFUNDED', updated_at=(base + timedelta(minutes=2)).isoformat(),
                    refunds=[refund(9000)])
        sale['refunds'][0]['lines'][0]['quantity'] = 1
        if settle_first:
            reconcile('restored')
        deliver(sale, 'returned', 'refunds/create')
        reconcile('restored')
        assert store.balance(SHOP, CUSTOMER) == 500
        assert store.rebuild_check(SHOP) == []
        with Session(store.engine) as session:
            assert sorted(session.exec(select(LoyaltyLedger.delta))) == [-500, -90, 90, 500, 500]
