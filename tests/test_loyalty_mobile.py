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
