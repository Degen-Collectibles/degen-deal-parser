"""Read-only customer rewards web app: PKCE sign-in, isolation, capabilities, revocation, and readiness."""
from types import SimpleNamespace
from urllib.parse import parse_qs, urlsplit

import httpx
import pytest
from cryptography.fernet import Fernet
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import text

from app.loyalty import customer_account, member_codes, readiness, wallet
from app.loyalty.models import LoyaltyWalletCard
from app.loyalty.redemption import Redemptions
from app.loyalty.reward_policy import Reward
from app.loyalty.schema import schema_ready
from app.routers import rewards_customer as rewards
from test_loyalty_pos import SHOP, add_entry, configuration
from test_loyalty_service import store

BASE = 'https://cards.example.test'
KEY = 'a' * 64


def customer_settings(**changes):
    return configuration(**{
        'loyalty_customer_app_enabled': True,
        'loyalty_card_base_url': BASE,
        'loyalty_customer_client_id': 'dev-headless-client',
        'loyalty_customer_session_key': Fernet.generate_key().decode(),
        'loyalty_member_scan_enabled': True,
        'loyalty_member_code_secret': KEY,
        'loyalty_wallet_enrollment_enabled': True,
        'loyalty_processing_enabled': True,
        'loyalty_posting_enabled': True,
        **changes,
    })


def make_client(store, settings):
    app = FastAPI()
    app.include_router(rewards.build_router(store.engine, settings))
    return TestClient(app, base_url=BASE)


def mock_shopify_oauth(monkeypatch, customer_id='101', counters=None):
    original = httpx.Client

    def provider(request):
        if counters is not None:
            counters[request.url.path] = counters.get(request.url.path, 0) + 1
        if request.url.path.endswith('/openid-configuration'):
            data = {
                'authorization_endpoint': 'https://accounts.example.test/start',
                'token_endpoint': 'https://accounts.example.test/token',
            }
        elif request.url.path.endswith('/customer-account-api'):
            data = {'graphql_api': 'https://accounts.example.test/graphql'}
        elif request.url.path == '/token':
            assert 'code_verifier=' in request.content.decode()
            data = {'access_token': f'token-for-{customer_id}', 'expires_in': 600}
        else:
            assert request.headers['authorization'] == f'token-for-{customer_id}'
            data = {'data': {'customer': {'id': f'gid://shopify/Customer/{customer_id}'}}}
        return httpx.Response(200, json=data)

    monkeypatch.setattr(rewards.httpx, 'Client', lambda **kw: original(transport=httpx.MockTransport(provider), **kw))


def sign_in(client):
    start = client.get(rewards.ROOT + '/login', follow_redirects=False)
    assert start.status_code == 303
    args = parse_qs(urlsplit(start.headers['location']).query)
    assert args['code_challenge_method'] == ['S256']
    finished = client.get(rewards.ROOT + '/callback', params={'state': args['state'][0], 'code': 'auth-code-123'})
    assert finished.status_code == 200
    return finished


def test_customer_page_reached_through_app_without_staff_session(monkeypatch):
    from app import main
    monkeypatch.setattr(main.settings, 'loyalty_customer_app_enabled', False)
    client = TestClient(main.app)
    page = client.get(rewards.ROOT + '/', follow_redirects=False)
    assert page.status_code == 503 and 'Degen Rewards' in page.text
    assert client.get('/static/rewards-customer.css').status_code == 200


def test_pkce_signin_cross_customer_isolation_and_discovery_cache(store, monkeypatch):
    settings = customer_settings()
    add_entry(store.engine, 300, customer='101')
    add_entry(store.engine, 900, customer='102')
    counters = {}
    mock_shopify_oauth(monkeypatch, customer_id='101', counters=counters)
    client = make_client(store, settings)

    # Signed-out behavior and browser Referrer-Policy (must allow same-origin Origin on POST).
    assert client.get(rewards.ROOT + '/card.png').status_code == 403
    signed_out = client.get(rewards.ROOT + '/')
    assert signed_out.status_code == 200 and 'Sign in to see my points' in signed_out.text
    assert signed_out.headers['referrer-policy'] == 'same-origin'

    # OAuth state mismatch & missing code are refused; scope minimizes data (no email).
    start = client.get(rewards.ROOT + '/login', follow_redirects=False)
    params = parse_qs(urlsplit(start.headers['location']).query)
    assert params['scope'] == ['openid customer-account-api:full']
    state = params['state'][0]
    assert client.get(rewards.ROOT + '/callback', params={'state': 'wrong', 'code': 'abc'}).status_code == 401
    assert client.get(rewards.ROOT + '/callback', params={'state': state, 'code': ''}).status_code == 401

    # Valid PKCE callback signs in customer 101 only.
    page = client.get(rewards.ROOT + '/callback', params={'state': state, 'code': 'abc'})
    assert page.status_code == 200
    assert '300 <small>points' in page.text and '900 <small>points' not in page.text

    # Customer 101 cannot view customer 102 via query tampering or forged cookies.
    tampered = client.get(rewards.ROOT + '/?customer=102')
    assert tampered.status_code == 200
    assert '300 <small>points' in tampered.text and '900 <small>points' not in tampered.text

    # Tampered/wrong-key session cookie drops back to signed-out view.
    forged_client = make_client(store, settings)
    forged_client.cookies.set(rewards.SESSION, Fernet(Fernet.generate_key()).encrypt(b'{"customer":"102"}').decode())
    assert 'Sign in to see my points' in forged_client.get(rewards.ROOT + '/').text
    assert forged_client.get(rewards.ROOT + '/card.png').status_code == 403

    # QR code decodes exclusively to customer 101.
    qr_response = client.get(rewards.ROOT + '/card.png')
    assert qr_response.status_code == 200 and qr_response.headers['content-type'] == 'image/png'
    cv2 = pytest.importorskip('cv2')
    numpy = pytest.importorskip('numpy')
    png = cv2.imdecode(numpy.frombuffer(qr_response.content, numpy.uint8), cv2.IMREAD_GRAYSCALE)
    code, _, _ = cv2.QRCodeDetector().detectAndDecode(png)
    if not code:  # Some valid masks evade the default detector. Never retry a wrong value.
        code, _, _ = cv2.QRCodeDetectorAruco().detectAndDecode(png)
    assert member_codes.resolve(store.engine, settings, SHOP, code) == '101'

    # Second login on the same app reuses cached discovery documents.
    sign_in(TestClient(client.app, base_url=BASE))
    assert counters['/.well-known/openid-configuration'] == 1
    assert counters['/.well-known/customer-account-api'] == 1


def test_unauth_flood_and_spoofed_xff_do_not_bypass_limit_or_starve_members(store, monkeypatch):
    settings = customer_settings(loyalty_pos_session_requests=3)
    add_entry(store.engine, 500, customer='101')
    mock_shopify_oauth(monkeypatch, customer_id='101')
    app = FastAPI()
    app.include_router(rewards.build_router(store.engine, settings))

    member = TestClient(app, base_url=BASE)
    sign_in(member)

    # Rotating fake X-Forwarded-For values from an untrusted peer must NOT bypass the per-IP limit.
    attacker = TestClient(app, base_url=BASE)
    statuses = [
        attacker.get(
            rewards.ROOT + '/login',
            headers={'X-Forwarded-For': f'203.0.113.{i}'},
            follow_redirects=False,
        ).status_code
        for i in range(1, 6)
    ]
    assert 429 in statuses

    # Authenticated customer on their own budget is completely unaffected.
    assert member.get(rewards.ROOT + '/').status_code == 200
    assert member.get(rewards.ROOT + '/card.png').status_code == 200


def test_capability_flags_control_reward_readiness_and_copy(store, monkeypatch):
    settings = customer_settings(
        loyalty_redemption_enabled=False,
        loyalty_processing_enabled=False,
        loyalty_posting_enabled=False,
        loyalty_member_scan_enabled=False,
    )
    add_entry(store.engine, 600, customer='101')
    mock_shopify_oauth(monkeypatch, customer_id='101')
    client = make_client(store, settings)

    signed_out = client.get(rewards.ROOT + '/').text
    assert 'not active yet' in signed_out
    assert 'Ready at register' not in signed_out

    signed_in = sign_in(client).text
    assert 'Not active yet' in signed_in
    assert 'Ready at register' not in signed_in
    assert 'Show my member code' not in signed_in

    # Turn on redemption with full gates and reserve 250 points (leaving 350 available).
    enabled_settings = customer_settings(
        loyalty_redemption_enabled=True,
        loyalty_redemption_all_staff_enabled=True,
        loyalty_redemption_provider_verified=True,
        loyalty_location_ids='2',
        loyalty_launch_at='2026-01-01T00:00:00Z',
        loyalty_read_access_verified=True,
        loyalty_budget_cents=0,
        loyalty_exception_owner='test-owner',
        loyalty_evidence_retention_days=30,
        loyalty_ledger_retention_days=30,
        loyalty_backup_retention_days=30,
    )
    Redemptions(store).reserve(SHOP, '101', 'a' * 64, 'synthetic_checkout_00001', Reward.for_points(250))
    c2 = make_client(store, enabled_settings)
    page = sign_in(c2).text
    assert '350 points available' in page and '250 reserved at checkout' in page
    assert 'Ready at register' in page
    assert '150 more needed' in page


def test_account_closure_enforces_origin_revokes_pos_qr_and_wallet_cards_and_supports_reopen(store, monkeypatch):
    settings = customer_settings()
    add_entry(store.engine, 300, customer='101')
    mock_shopify_oauth(monkeypatch, customer_id='101')
    client = make_client(store, settings)

    # Issue a member code, an enrollment link, and a wallet card for customer 101.
    original_code = member_codes.issue(store.engine, settings, SHOP, '101')
    assert member_codes.resolve(store.engine, settings, SHOP, original_code) == '101'
    enrollment_token, _ = wallet.create(store.engine, settings, SHOP, '101', 's' * 64)
    assert wallet.valid(store.engine, settings, enrollment_token)
    with store.engine.begin() as conn:
        conn.execute(text(
            "INSERT INTO loyalty_wallet_card (shop, customer_id, platform, serial, created_at) "
            "VALUES (:shop, :cid, 'apple', :serial, CURRENT_TIMESTAMP)"
        ), {'shop': SHOP, 'cid': 'gid://shopify/Customer/101', 'serial': 'c' * 32})

    # Unauthenticated and missing/null/wrong-Origin POSTs are rejected.
    assert client.post(rewards.ROOT + '/delete').status_code == 403
    assert client.post(rewards.ROOT + '/delete', headers={'Origin': 'null'}).status_code == 403
    assert client.post(rewards.ROOT + '/delete', headers={'Origin': 'https://evil.example'}).status_code == 403
    assert client.post(rewards.ROOT + '/delete', headers={'Origin': BASE}).status_code == 401
    assert client.post(rewards.ROOT + '/logout').status_code == 403
    assert client.post(rewards.ROOT + '/logout', headers={'Origin': 'null'}).status_code == 403

    # Sign in and close web account with valid Origin.
    sign_in(client)
    closed = client.post(rewards.ROOT + '/delete', headers={'Origin': BASE})
    assert closed.status_code == 200 and 'revoked' in closed.text

    # Immediately revoked at POS: old QR code, wallet card, and live enrollment link all stop working.
    assert member_codes.resolve(store.engine, settings, SHOP, original_code) is None
    import pytest
    with pytest.raises(wallet.WalletError):
        wallet.create(store.engine, settings, SHOP, '101', 's' * 64)
    with pytest.raises(member_codes.MemberCodeError):
        member_codes.issue(store.engine, settings, SHOP, '101')
    assert not wallet.valid(store.engine, settings, enrollment_token)
    with store.engine.connect() as conn:
        revoked_at = conn.execute(text("SELECT revoked_at FROM loyalty_wallet_card WHERE serial = :s"), {'s': 'c' * 32}).scalar_one()
    assert revoked_at is not None

    # Signing in again shows 410 closed state and blocks /card.png.
    reauth = make_client(store, settings)
    start = reauth.get(rewards.ROOT + '/login', follow_redirects=False)
    state = parse_qs(urlsplit(start.headers['location']).query)['state'][0]
    after = reauth.get(rewards.ROOT + '/callback', params={'state': state, 'code': 'abc'})
    assert after.status_code == 410 and 'Reopen my rewards web access' in after.text
    assert reauth.get(rewards.ROOT + '/card.png').status_code == 403

    # Explicit reopen restores access and issues a new generation code; old QR remains permanently dead.
    assert reauth.post(rewards.ROOT + '/reopen').status_code == 403
    reopened = reauth.post(rewards.ROOT + '/reopen', headers={'Origin': BASE})
    assert reopened.status_code == 200 and '300 <small>points' in reopened.text
    new_code = member_codes.issue(store.engine, settings, SHOP, '101')
    assert new_code != original_code
    assert member_codes.resolve(store.engine, settings, SHOP, original_code) is None
    assert member_codes.resolve(store.engine, settings, SHOP, new_code) == '101'

    # Clean logout with valid Origin clears session.
    out = reauth.post(rewards.ROOT + '/logout', headers={'Origin': BASE})
    assert out.status_code == 200 and 'Sign in to see my points' in out.text
    assert reauth.get(rewards.ROOT + '/card.png').status_code == 403


def test_schema_and_readiness_validate_customer_web_table_and_settings(store):
    assert schema_ready(store.engine, include_customer=True)
    valid_cfg = customer_settings(loyalty_processing_enabled=False, loyalty_posting_enabled=False)
    assert readiness.ready(store.engine, valid_cfg, SimpleNamespace())
    bad_cfg = customer_settings(
        loyalty_processing_enabled=False,
        loyalty_posting_enabled=False,
        loyalty_customer_session_key='not-a-fernet-key',
    )
    assert not readiness.ready(store.engine, bad_cfg, SimpleNamespace())
    assert 'customer_session_key_invalid' in customer_account.gates(bad_cfg)

    assert not readiness.ready(store.engine, customer_settings(
        loyalty_native_app_enabled=True, loyalty_pilot_enabled=False,
        loyalty_processing_enabled=False, loyalty_posting_enabled=False), SimpleNamespace())

    # Dropping rewards_app_member must fail readiness when customer web is enabled.
    with store.engine.begin() as conn:
        conn.execute(text('DROP TABLE rewards_app_member'))
    assert not schema_ready(store.engine, include_customer=True)
    assert not readiness.ready(store.engine, valid_cfg, SimpleNamespace())
    assert schema_ready(store.engine, include_customer=False)
    assert not readiness.ready(store.engine, customer_settings(
        loyalty_customer_app_enabled=False, loyalty_member_scan_enabled=True,
        loyalty_processing_enabled=False, loyalty_posting_enabled=False), SimpleNamespace())


def test_atomic_card_issuance_cannot_issue_code_for_closed_account_and_races_cleanly_with_closure(store):
    from concurrent.futures import ThreadPoolExecutor

    settings = customer_settings()
    # Serialized race: close_account vs issue_member_code_if_open must never leave a closed account with an active QR.
    with ThreadPoolExecutor(4) as pool:
        futures = [pool.submit(customer_account.close_account, store.engine, SHOP, '101')] + [
            pool.submit(customer_account.issue_member_code_if_open, store.engine, settings, SHOP, '101')
            for _ in range(5)
        ]
        results = [f.result() for f in futures]
    assert customer_account.is_closed(store.engine, SHOP, '101')
    # After closure completes, issuing returns None and no previously returned code resolves.
    assert customer_account.issue_member_code_if_open(store.engine, settings, SHOP, '101') is None
    for code in results[1:]:
        if code is not None:
            assert member_codes.resolve(store.engine, settings, SHOP, code) is None

    # Reopen and race close_account against wallet enrollment claim on a live link.
    customer_account.reopen_account(store.engine, SHOP, '101')
    token, _ = wallet.create(store.engine, settings, SHOP, '101', 's' * 64)
    with ThreadPoolExecutor(2) as pool:
        f_close = pool.submit(customer_account.close_account, store.engine, SHOP, '101')
        f_consume = pool.submit(wallet.consume, store.engine, settings, token, 'apple')
        f_close.result()
        f_consume.result()
    assert customer_account.is_closed(store.engine, SHOP, '101')
    assert not wallet.valid(store.engine, settings, token)


def test_web_deletion_request_is_origin_protected_and_scoped_to_member(store, monkeypatch):
    settings = customer_settings()
    mock_shopify_oauth(monkeypatch, customer_id='101')
    client = make_client(store, settings)
    url = rewards.ROOT + '/delete?action=request-deletion'
    assert 'Privacy and data deletion' in client.get(rewards.ROOT + '/').text
    assert client.post(url, headers={'Origin': BASE}).status_code == 401
    sign_in(client)
    assert client.post(url, headers={'Origin': 'https://other.example'}).status_code == 403
    assert 'Account deletion requested' in client.post(url, headers={'Origin': BASE}).text
    assert customer_account.deletion_pending(store.engine, SHOP, '101')
    assert "it's done" in client.get(rewards.ROOT + '/?info=delete').text
    start = client.get(rewards.ROOT + '/login', follow_redirects=False)
    state = parse_qs(urlsplit(start.headers['location']).query)['state'][0]
    assert client.get(rewards.ROOT + '/callback', params={'state': state, 'code': 'abc'}).status_code == 409
    assert client.post(rewards.ROOT + '/reopen', headers={'Origin': BASE}).status_code == 409
    assert not customer_account.deletion_pending(store.engine, SHOP, '102')


@pytest.mark.parametrize('info,expected', [
    ('support', 'Missing a purchase?'),
    ('privacy', 'How your membership works'),
    ('delete', 'Confirm deletion request'),
])
def test_information_links_work_without_session_and_never_reveal_balance(store, monkeypatch, info, expected):
    mock_shopify_oauth(monkeypatch, customer_id='101')
    add_entry(store.engine, 7654, customer='101')
    client = make_client(store, customer_settings())
    path = rewards.ROOT + '/?info=' + info
    anonymous = client.get(path)
    assert anonymous.status_code == 200 and expected in anonymous.text
    if info in ('privacy','delete'):
        assert 'within 30 days' in anonymous.text and 'email you' in anonymous.text
        assert 'required transaction and audit records' in anonymous.text
    assert 'set-cookie' not in anonymous.headers and 'no-store' in anonymous.headers['cache-control']
    sign_in(client)
    assert client.get(path).text == anonymous.text
    assert '7,654' not in anonymous.text and '<form' not in anonymous.text
    assert not customer_account.is_closed(store.engine, SHOP, '101')
    disabled = make_client(store, customer_settings(loyalty_customer_app_enabled=False))
    assert disabled.get(path).text == anonymous.text
