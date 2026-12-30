"""Mobile identification when loyalty is temporarily unavailable."""
import pytest
from sqlmodel import Session, select

from app.loyalty import customer_account, member_codes
from app.loyalty.models import LoyaltyEntitlement, LoyaltyMemberCode, LoyaltyRedemption
from app.loyalty.redemption import Redemptions
from app.loyalty.reward_policy import Reward
from app.routers import rewards_customer as rewards
from test_loyalty_customer import make_client, mock_shopify_oauth, sign_in
from test_loyalty_mobile import AUTH, CLOSE, URL, pilot
from test_loyalty_pos import add_entry
from test_loyalty_service import store


def set_order(store, number, **fields):
    with Session(store.engine) as session:
        row = session.exec(select(LoyaltyEntitlement).where(
            LoyaltyEntitlement.order_id == f'gid://shopify/Order/{number}')).one()
        for key, value in fields.items():
            setattr(row, key, value)
        session.commit()


@pytest.mark.parametrize('status,reason', [
    ('review', 'canonical_fetch_failed'), ('review', 'edit_or_exchange_review'),
    ('pending', 'awaiting_canonical'), ('shadow', 'calculated'),
])
def test_only_identification_survives_linked_order_delay(store, monkeypatch, status, reason):
    mock_shopify_oauth(monkeypatch)
    monkeypatch.setattr(rewards, 'platforms', lambda _: ['apple'])
    monkeypatch.setattr(rewards, 'wallet_gates', lambda _: [])
    monkeypatch.setattr(rewards, 'redemption_gates', lambda _: [])
    monkeypatch.setattr(Redemptions, 'issuance_ready', lambda *_: True)
    settings = pilot()
    client = make_client(store, settings)
    add_entry(store.engine, 520)
    add_entry(store.engine, 100, customer='102', hold=True)
    set_order(store, 2, status='review', identity_hold=True)
    before = client.get(URL, headers=AUTH).json()
    assert before['redemption_available'] and before['wallet_available']
    assert before['identification_only'] is False
    set_order(store, 1, status=status, reason=reason)
    data = client.get(URL, headers=AUTH).json()
    assert data['snapshot']['needs_review' if status == 'review' else 'updates_pending']
    assert data['identification_only'] is True and data['scan_available'] is True
    assert data['native_card'] == before['native_card']
    assert not data['wallet_available'] and not data['redemption_available']
    assert 'adventure' not in data and 'level' not in data
    assert reason not in str(data)
    code = member_codes.issue(store.engine, settings, settings.loyalty_shop_domain, '101')
    assert member_codes.resolve(store.engine, settings, settings.loyalty_shop_domain, code) == '101'
    assert client.post(URL + '/delete', headers=CLOSE).status_code == 200
    assert client.get(URL, headers=AUTH).status_code == 410
    assert member_codes.resolve(store.engine, settings, settings.loyalty_shop_domain, code) is None


@pytest.mark.parametrize('other_hold', [
    {'reason': 'identity_reassignment'}, {'identity_hold': True}, {'manual_hold': True},
    {'reason': 'unrecognized'}, {'account_id': None}, {'customer_id': 'gid://shopify/Customer/102'},
])
def test_safe_hold_cannot_mask_ambiguous_order(store, monkeypatch, other_hold):
    mock_shopify_oauth(monkeypatch)
    for number in (1, 2):
        add_entry(store.engine, 520)
        set_order(store, number, status='review', reason='canonical_fetch_failed')
    set_order(store, 2, **other_hold)
    data = make_client(store, pilot()).get(URL, headers=AUTH).json()
    assert data['snapshot']['needs_review'] and data['identification_only'] is False
    assert not data['scan_available'] and 'native_card' not in data
    with Session(store.engine) as session:
        assert session.exec(select(LoyaltyMemberCode)).first() is None


@pytest.mark.parametrize('blocker', ['disabled', 'merge', 'negative', 'redemption'])
def test_order_delay_respects_other_gates(store, monkeypatch, blocker):
    mock_shopify_oauth(monkeypatch)
    settings = pilot(loyalty_member_scan_enabled=blocker != 'disabled')
    add_entry(store.engine, -1 if blocker == 'negative' else 520, hold=blocker == 'merge')
    if blocker == 'redemption':
        Redemptions(store).reserve(settings.loyalty_shop_domain, '101', 'a' * 64,
                                   'synthetic_checkout_00001', Reward.for_points(250))
        with Session(store.engine) as session:
            row = session.exec(select(LoyaltyRedemption)).one()
            row.state = 'review'
            session.commit()
    set_order(store, 1, status='review', reason='canonical_fetch_failed')
    data = make_client(store, settings).get(URL, headers=AUTH).json()
    assert data['snapshot']['needs_review'] and data['identification_only'] is False
    assert not data['scan_available'] and 'native_card' not in data
    assert not data['wallet_available'] and not data['redemption_available']


@pytest.mark.parametrize('change', ['new_hold', 'reassignment', 'closure'])
def test_mobile_rechecks_before_issuing_code(store, monkeypatch, change):
    mock_shopify_oauth(monkeypatch)
    add_entry(store.engine, 520)
    if change != 'new_hold':
        set_order(store, 1, status='review', reason='canonical_fetch_failed')
    issue = customer_account.issue_member_code_if_open

    def interleave(engine, settings, shop, customer, **kwargs):
        if change == 'closure':
            customer_account.close_account(engine, shop, customer)
        else:
            set_order(store, 1, status='review', identity_hold=True, reason='identity_reassignment')
        return issue(engine, settings, shop, customer, **kwargs)

    monkeypatch.setattr(customer_account, 'issue_member_code_if_open', interleave)
    response = make_client(store, pilot()).get(URL, headers=AUTH)
    assert response.status_code == {'new_hold': 503, 'reassignment': 200, 'closure': 410}[change]
    assert 'native_card' not in response.json()
    with Session(store.engine) as session:
        assert session.exec(select(LoyaltyMemberCode)).first() is None


def test_employee_web_qr_rechecks_holds_and_shows_accurate_status(store, monkeypatch):
    mock_shopify_oauth(monkeypatch)
    monkeypatch.setattr(rewards, 'redemption_gates', lambda _: [])
    monkeypatch.setattr(Redemptions, 'issuance_ready', lambda *_: True)
    add_entry(store.engine, 520)
    client = make_client(store, pilot())
    page = sign_in(client)
    assert 'Ready at register' in page.text
    assert client.get('/rewards/app/card.png').status_code == 200
    # A stale QR image request must not bypass a new hold on the order.
    set_order(store, 1, status='review', reason='identity_reassignment', identity_hold=True)
    assert client.get('/rewards/app/card.png').status_code == 403
    page = client.get('/rewards/app/')
    assert 'Ready at register' not in page.text and 'Show my member code' not in page.text
    assert 'Ask the cashier to apply' not in page.text
    set_order(store, 1, status='pending', reason='awaiting_canonical', identity_hold=False)
    page = client.get('/rewards/app/')
    assert 'This code identifies you' in page.text and 'Ready at register' not in page.text
    assert client.get('/rewards/app/card.png').status_code == 200


def test_enabled_flags_alone_do_not_promise_earning(store, monkeypatch):
    mock_shopify_oauth(monkeypatch)
    settings = pilot(loyalty_exception_owner='')
    assert settings.loyalty_processing_enabled and settings.loyalty_posting_enabled
    client = make_client(store, settings)
    assert client.get(URL, headers=AUTH).json()['earning_paused']
    assert 'earning is currently paused' in sign_in(client).text
