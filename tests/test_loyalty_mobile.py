from test_loyalty_customer import customer_settings, make_client, mock_shopify_oauth
from test_loyalty_pos import add_entry
from test_loyalty_service import store

URL = '/rewards/app/mobile'
AUTH = {'Authorization': 'Bearer token-for-101'}
CLOSE = {**AUTH, 'X-Confirm-Closure': 'close-rewards-account'}


def pilot(**changes):
    return customer_settings(**dict(dict(loyalty_native_app_enabled=True, loyalty_pilot_enabled=True,
                                         loyalty_pilot_customer_ids='101'), **changes))


def test_mobile_restricted(store, monkeypatch):
    mock_shopify_oauth(monkeypatch)
    for settings in (customer_settings(), pilot(loyalty_native_app_enabled=False),
                     customer_settings(loyalty_native_app_enabled=True)):
        assert make_client(store, settings).get(URL, headers=AUTH).status_code == 503
    client = make_client(store, pilot(loyalty_pilot_customer_ids='102'))
    assert client.get(URL).status_code == 401
    assert client.get(URL + '?customer=102', headers=AUTH).status_code == 401
    assert client.get(URL, headers=list(AUTH.items()) * 2).status_code == 401
    assert client.get(URL, headers=AUTH).status_code == 403
    assert client.post(URL + '/delete', headers=CLOSE).status_code == 403


def test_mobile_dashboard_and_closure(store, monkeypatch):
    add_entry(store.engine, 520, customer='101')
    add_entry(store.engine, 2000, customer='102')
    mock_shopify_oauth(monkeypatch)
    client = make_client(store, pilot(loyalty_posting_enabled=False))
    response = client.get(URL, headers=AUTH)
    assert response.status_code == 200 and 'no-store' in response.headers['cache-control']
    data = response.json()
    assert data['pilot'] and data['earning_paused'] and not data['redemption_available']
    assert 'level' not in data and 'customer_id' not in data['snapshot']
    assert int(data['snapshot']['available_points']) == 520
    assert data['native_card'].startswith('iVBOR')
    assert client.post(URL + '/delete', headers=AUTH).status_code == 400
    assert client.post(URL + '/delete', headers=CLOSE).status_code == 200
    assert client.get(URL, headers=AUTH).status_code == 410


def test_merge_hold_blocks_existing_and_new_codes_but_keeps_balance_visible(store, monkeypatch):
    import pytest
    from app.loyalty import member_codes
    settings = pilot()
    shop = settings.loyalty_shop_domain
    mock_shopify_oauth(monkeypatch)
    add_entry(store.engine, 520, customer='101')
    client = make_client(store, settings)
    code = member_codes.issue(store.engine, settings, shop, '101')
    assert member_codes.resolve(store.engine, settings, shop, code) == '101'
    store.receive(shop, 'test-merge', 'customers/merge', {
        'merge_ids': ['gid://shopify/Customer/101', 'gid://shopify/Customer/102'],
        'merge_status': 'completed',
    }, 'd' * 64)
    assert member_codes.resolve(store.engine, settings, shop, code) is None
    with pytest.raises(member_codes.MemberCodeError, match='member_access_blocked'):
        member_codes.issue(store.engine, settings, shop, '101')
    data = client.get(URL, headers=AUTH).json()
    assert data['snapshot']['needs_review'] and int(data['snapshot']['balance_points']) == 520
    assert 'adventure' not in data
    assert not data['scan_available'] and 'native_card' not in data


def test_deletion_request_is_authenticated_idempotent_and_cannot_be_reopened(store, monkeypatch):
    import pytest
    from sqlalchemy import text
    from app.loyalty import customer_account, member_codes
    mock_shopify_oauth(monkeypatch)
    settings = pilot()
    shop = settings.loyalty_shop_domain
    client = make_client(store, settings)
    code = member_codes.issue(store.engine, settings, shop, '101')
    url = URL + '/delete'
    headers = {'X-Confirm-Closure': 'request-rewards-deletion'}
    assert client.post(url, headers=headers).status_code == 401
    assert client.post(url, headers=AUTH).status_code == 400
    for _ in range(2):
        assert client.post(url, headers={**AUTH, **headers}).status_code == 202
    assert member_codes.resolve(store.engine, settings, shop, code) is None
    with store.engine.connect() as conn:
        assert conn.execute(text('SELECT shop, customer FROM rewards_deletion_request')).all() == [(shop, '101')]
    assert client.get(URL, headers=AUTH).status_code == 409
    with pytest.raises(ValueError, match='deletion_pending'):
        customer_account.reopen_account(store.engine, shop, '101')
    assert not customer_account.is_closed(store.engine, shop, '102')
