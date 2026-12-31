"""A changed base cohort or rewritten enrollment cannot confer access on a pinned shop."""
import pytest
from pydantic import SecretStr

from app.loyalty import member_codes, readiness, wallet
from app.loyalty.config import policy_from_settings
from test_loyalty_customer import customer_settings, make_client, mock_shopify_oauth
from test_loyalty_enrollment import SECOND, SHOP, process, program_pin, settings
from test_loyalty_mobile import URL
from test_loyalty_pos import PATH, client as pos_client, token as staff_token
from test_loyalty_service import store


def test_pilot_health_checks_qr_readiness_before_promising_scans(store):
    base = customer_settings(
        loyalty_pilot_enabled=True, loyalty_pilot_customer_ids='101',
        loyalty_native_app_enabled=True, loyalty_processing_enabled=False,
        loyalty_posting_enabled=False, loyalty_wallet_enrollment_enabled=False,
    )
    assert readiness.ready(store.engine, base, None)
    for change in ({'loyalty_member_code_secret': SecretStr('')}, {'loyalty_pos_read_enabled': False},
                   {'loyalty_pos_all_staff_enabled': False}):
        assert not readiness.ready(store.engine, base.model_copy(update=change), None)
    paused = base.model_copy(update={'loyalty_member_scan_enabled': False, 'loyalty_member_code_secret': SecretStr('')})
    assert readiness.ready(store.engine, paused, None)
    assert not readiness.ready(store.engine, paused.model_copy(update={'loyalty_wallet_enrollment_enabled': True}), None)


def test_pinned_access_survives_append_only(store, monkeypatch):
    mock_shopify_oauth(monkeypatch, '4')
    owner = settings()
    assert process(store, policy_from_settings(owner), 'first') == 1000
    expanded = settings(SECOND)
    client = make_client(store, expanded)
    auth = {'Authorization': 'Bearer token-for-4'}
    assert client.get(URL, headers=auth).status_code == 200
    code = member_codes.issue(store.engine, expanded, SHOP, '4')
    token, _ = wallet.create(store.engine, expanded, SHOP, '4', 's' * 64)
    assert wallet.valid(store.engine, expanded, token)
    assert program_pin(store) == policy_from_settings(owner).digest()
    assert process(store, policy_from_settings(expanded), 'second', '4', '11') == 1000
    pin = program_pin(store)
    headers = {'Authorization': 'Bearer ' + staff_token(dest=f'https://{SHOP}', iss=f'https://{SHOP}/admin')}
    path = PATH.replace('101', '4')
    assert pos_client(store.engine, expanded).get(path, headers=headers).json()['wallet_card_available']
    for changed in (settings(loyalty_pilot_customer_ids='3,4'), settings('4@2026-09-11T11:59:59Z'),
                    settings(loyalty_pilot_customer_ids='4')):
        app = make_client(store, changed)
        assert app.get(URL, headers=auth).status_code == 503
        assert app.get('/rewards/app/login', follow_redirects=False).status_code == 503
        assert member_codes.resolve(store.engine, changed, SHOP, code) is None
        with pytest.raises(member_codes.MemberCodeError):
            member_codes.issue(store.engine, changed, SHOP, '4')
        assert not wallet.valid(store.engine, changed, token)
        assert wallet.consume(store.engine, changed, token, 'apple') is None
        with pytest.raises(wallet.WalletError):
            wallet.create(store.engine, changed, SHOP, '4', 's' * 64)
        staff = pos_client(store.engine, changed).get(path, headers=headers)
        assert staff.status_code == 200
        data = staff.json()
        assert int(data['balance_points']) == 1000 and data['posting_paused']
        assert not data['wallet_card_available'] and not data['rewards_available'] and 'level' not in data
        assert program_pin(store) == pin
    assert member_codes.resolve(store.engine, expanded, SHOP, code) == '4'
    assert wallet.consume(store.engine, expanded, token, 'apple') == '4'
    assert client.get(URL, headers=auth).status_code == 200
