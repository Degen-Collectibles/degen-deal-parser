"""Pilot isolation at the canonical order, POS and signed customer boundaries."""
from dataclasses import replace
from datetime import timedelta
from urllib.parse import parse_qs, urlsplit

import pytest

from app.loyalty import member_codes, wallet, readiness
from app.loyalty.config import pilot_customers, pilot_allows, policy_from_settings
from app.loyalty.domain import Review
from app.loyalty.levels import authorize_level_discount, LevelDiscountBlocked
from app.loyalty.redemption import Redemptions, RedemptionError
from app.loyalty.reward_policy import Reward
from test_loyalty_customer import customer_settings, make_client, mock_shopify_oauth, sign_in
from test_loyalty_domain import POLICY, SALE, order, refund
from test_loyalty_pos import SHOP, configuration, client, token, PATH, add_entry
from test_loyalty_redemption import CUSTOMER, reserve, evidence
from test_loyalty_service import store, receipt, claim

PILOT = dict(loyalty_pilot_enabled=True, loyalty_pilot_customer_ids='101')


@pytest.mark.parametrize('raw', [None, '', ' ', '101,', '101,,102', '0', '0101', '*', '1e3',
                                 '101,abc', '9007199254740992', 'gid://shopify/Customer/101'])
def test_invalid_configuration_denies_every_customer(raw):
    settings = configuration(loyalty_pilot_enabled=True, loyalty_pilot_customer_ids=raw)
    with pytest.raises(Review, match='invalid_pilot'):
        pilot_customers(settings)
    assert not readiness.ready(None, settings, None)
    assert not pilot_allows(settings, '101')


def test_scope_is_explicit_and_pinned():
    assert pilot_allows(configuration(), '102')
    assert not pilot_allows(configuration(loyalty_pilot_customer_ids='101'), '101')
    settings = configuration(**PILOT, loyalty_launch_at='2026-01-01T00:00:00Z', loyalty_location_ids='2')
    policy = policy_from_settings(settings)
    assert policy.pilot_customers == {'gid://shopify/Customer/101'}
    assert policy.digest() != replace(policy, pilot_customers=None).digest()
    settings.loyalty_pilot_customer_ids = '101, 102'
    assert pilot_allows(settings, 'gid://shopify/Customer/102')
    assert not pilot_allows(settings, '10')


def test_earn_redeem_return_and_refund(store):
    shop = POLICY.shop_domain
    policy = replace(POLICY, pilot_customers=frozenset({CUSTOMER}))
    receipt(store)
    assert store.finish(claim(store), order(100000), policy, posting=True, now=SALE) == 1000
    rewards = Redemptions(store, policy_getter=lambda: policy)
    with pytest.raises(RedemptionError, match='customer_unavailable'):
        rewards.reserve(shop, '4', 'a'*64, 'outside_request_0001', Reward(), now=SALE)
    row = reserve(rewards)
    rewards.settle(shop, row.id, evidence(row), now=SALE)
    assert store.balance(shop, CUSTOMER) == 500
    later = SALE + timedelta(minutes=1)
    rewards.settle(shop, row.id, evidence(row, full_refund=True), now=later)
    assert store.balance(shop, CUSTOMER) == 1000
    sale = order(100000, updated_at=later.isoformat(), refunds=[refund(100000)])
    for key, delta in [('refund', -1000), ('repeat', 0)]:
        receipt(store, key)
        assert store.finish(claim(store), sale, policy, posting=True, now=later) == delta
    assert store.balance(shop, CUSTOMER) == 0
    assert store.rebuild_check(shop) == []


def test_outside_order_cannot_earn_even_after_unrestricted_replay(store):
    policy = replace(POLICY, pilot_customers=frozenset({'gid://shopify/Customer/4'}))
    for key, current in [('outside', policy), ('replay', POLICY)]:
        receipt(store, key)
        assert store.finish(claim(store), order(), current, posting=True, now=SALE) == 0
    assert store.balance(POLICY.shop_domain, CUSTOMER) == 0


def test_customer_callback_and_existing_session(store, monkeypatch):
    settings = customer_settings(**PILOT)
    mock_shopify_oauth(monkeypatch, customer_id='101')
    c = make_client(store, settings)
    landing = c.get('/rewards/app/').text
    assert 'Private pilot' in landing and 'Earn 1 point' not in landing and 'Point rewards' not in landing
    assert 'points</small>' in sign_in(c).text
    settings.loyalty_pilot_customer_ids = '102'
    path = '/rewards/app/'
    assert 'Sign in to see my points' in c.get(path).text
    assert c.get(path+'card.png').status_code == 403
    start = c.get(path+'login', follow_redirects=False)
    state = parse_qs(urlsplit(start.headers['location']).query)['state'][0]
    assert c.get(path+'callback', params={'state':state, 'code':'synthetic'}).status_code == 403


def test_pos_reads_retained_but_benefits_restricted(store):
    settings = customer_settings(**PILOT)
    c = client(store.engine, settings)
    headers = {'Authorization':'Bearer '+token()}
    assert c.get(PATH, headers=headers).json()['wallet_card_available']
    outside = c.get(PATH.replace('101','102'), headers=headers).json()
    assert outside['posting_paused'] and not outside['wallet_card_available']
    assert not outside['rewards_available'] and 'level' not in outside
    with pytest.raises(LevelDiscountBlocked):
        authorize_level_discount(store.engine, settings, SHOP, '102', 'a'*64,
                                 expected_level_name='Gold', expected_discount_bps=500, line_count=1)


def test_prior_cards_and_links_do_not_bypass_pilot(store):
    settings = customer_settings()
    code = member_codes.issue(store.engine, settings, SHOP, '102')
    link, _ = wallet.create(store.engine, settings, SHOP, '102', 'a'*64)
    settings = settings.model_copy(update=PILOT)
    assert member_codes.resolve(store.engine, settings, SHOP, code) is None
    assert not wallet.valid(store.engine, settings, link)
    assert wallet.consume(store.engine, settings, link, 'apple') is None
    with pytest.raises(wallet.WalletError):
        wallet.create(store.engine, settings, SHOP, '102', 'a'*64)
    with pytest.raises(member_codes.MemberCodeError):
        member_codes.issue(store.engine, settings, SHOP, '102')



def test_two_funded_customers_only_participant_can_reserve(store):
    from test_loyalty_redemption_api import client as checkout

    for customer in ('101', '102'):
        add_entry(store.engine, 1000, customer=customer)
    c = checkout(store, **PILOT)
    headers = {'Authorization': 'Bearer ' + token()}
    body = {'action': 'reserve', 'reward_points': 500, 'request_key': 'pilot_request_0001',
            'variant_ids': ['gid://shopify/ProductVariant/11']}
    outside = PATH.replace('101', '102') + '/rewards'
    denied = c.post(outside, headers=headers, json=body)
    assert denied.status_code == 409 and denied.json()['error'] == 'customer_unavailable'
    assert c.post(PATH + '/rewards', headers=headers, json=body).status_code == 200
    assert c.post(outside, headers=headers, json=body).status_code == 409
    assert Redemptions(store).overview(SHOP, '102')['reserved_points'] == 0
    assert Redemptions(store).overview(SHOP, '101')['reserved_points'] == 500
