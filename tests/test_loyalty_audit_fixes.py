"""Regression coverage for scan recovery, sweep load, rate isolation and session revocation."""
from datetime import timedelta
from urllib.parse import parse_qs, urlsplit

import httpx
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import text
from sqlmodel import Session, create_engine, select

from app.loyalty import customer_account
from app.loyalty.domain import Review
from app.loyalty.models import LoyaltyEntitlement, LoyaltyInbox, LoyaltyReconciliation
from app.loyalty.reconciliation import Reconciler
from app.loyalty.schema import install_schema, schema_ready
from app.routers import loyalty_member, rewards_customer as rewards
from test_loyalty_customer import BASE, customer_settings, make_client, mock_shopify_oauth, sign_in
from test_loyalty_domain import POLICY, SALE, order
from test_loyalty_mobile import AUTH, CLOSE, URL, pilot
from test_loyalty_pos import SHOP, add_entry, client as pos_client, configuration, read
from test_loyalty_service import claim, finish, receipt, store

ORIGIN = {'Origin': BASE}
ERASE = {**AUTH, 'X-Confirm-Closure': 'request-rewards-deletion'}


def scan_row(store):
    with Session(store.engine) as s:
        return s.exec(select(LoyaltyReconciliation)).one()


def node(at, oid=10):
    return {'id': f'gid://shopify/Order/{oid}', 'updatedAt': at.isoformat() + 'Z'}


# --- reconciliation -------------------------------------------------------

def test_scan_windows_use_whole_seconds_and_accept_shopify_boundaries(store):
    scanner = Reconciler(store, POLICY)
    now = SALE.replace(microsecond=232020)
    first = scanner.claim(now=now)
    assert first.start.microsecond == first.end.microsecond == 0
    # Shopify includes orders stamped exactly at the upper bound.
    scanner.page(first, [node(first.start), node(first.end, 11)], False, None, now=now)
    assert scan_row(store).completed_through == first.end


def test_stuck_fractional_window_recovers(store):
    scanner = Reconciler(store, POLICY)
    scanner.page(scanner.claim(now=SALE), [], False, None, now=SALE)
    start = (SALE - timedelta(minutes=10)).replace(tzinfo=None, microsecond=232020)
    with Session(store.engine) as s:
        row = s.exec(select(LoyaltyReconciliation)).one()
        row.window_start, row.window_end = start, start + timedelta(minutes=11)
        row.status, row.reason = 'review', 'reconciliation_page_inconsistent'
        s.add(row); s.commit()
    later = SALE + timedelta(days=1)
    lease = scanner.claim(now=later)
    scanner.page(lease, [node(start.replace(microsecond=0))], False, None, now=later)
    assert scan_row(store).status == 'idle'


def test_inconsistent_page_restarts_from_last_completed_scan(store):
    scanner = Reconciler(store, POLICY)
    scanner.page(scanner.claim(now=SALE), [], False, None, now=SALE)
    done = scan_row(store).completed_through
    now = SALE + timedelta(minutes=5)
    lease = scanner.claim(now=now)
    with pytest.raises(Review, match='reconciliation_page_inconsistent'):
        scanner.page(lease, [node(lease.start - timedelta(hours=1))], False, None, now=now)
    scanner.fail(lease, 'reconciliation_page_inconsistent', now=now)
    row = scan_row(store)
    assert row.status == 'review' and row.window_end is None and row.completed_through == done
    retry = scanner.claim(now=now + timedelta(minutes=5))
    assert retry.start == lease.start and retry.end > lease.end


def test_transient_failure_keeps_window(store):
    scanner = Reconciler(store, POLICY)
    lease = scanner.claim(now=SALE)
    scanner.fail(lease, 'reconciliation_fetch_failed', now=SALE)
    assert scanner.claim(now=SALE + timedelta(minutes=5)).end == lease.end


def test_overlapping_scans_queue_one_job_per_order_version(store):
    scanner = Reconciler(store, POLICY)
    seen = node((SALE - timedelta(minutes=2)).replace(tzinfo=None))
    for minute in range(5):
        now = SALE + timedelta(minutes=minute)
        scanner.page(scanner.claim(now=now), [seen], False, None, now=now)
    with Session(store.engine) as s:
        assert len(s.exec(select(LoyaltyInbox)).all()) == 1


def test_webhooks_run_ahead_of_background_sweeps(store):
    scanner = Reconciler(store, POLICY)
    scanner.page(scanner.claim(now=SALE), [node((SALE - timedelta(minutes=2)).replace(tzinfo=None), 99)],
                 False, None, now=SALE)
    later = SALE + timedelta(seconds=30)
    store.receive(POLICY.shop_domain, 'live', 'orders/paid', {'order_id': order()['id']}, 'a' * 64, later)
    assert claim(store, later).order_id == order()['id']
    assert claim(store, later).order_id == 'gid://shopify/Order/99'


def test_sweep_drops_settled_guest_orders_and_slows_for_old_awards(store):
    receipt(store); finish(store, claim(store))
    guest = order(id='gid://shopify/Order/50', customer_id=None)
    store.receive(POLICY.shop_domain, 'guest', 'orders/create', {'order_id': guest['id']}, 'b' * 64, SALE)
    finish(store, claim(store), guest)
    scanner = Reconciler(store, POLICY)
    assert scanner.recover_known(now=SALE + timedelta(days=1)) == 2
    while (lease := claim(store, SALE + timedelta(days=1))):
        finish(store, lease, guest if lease.order_id == guest['id'] else None, now=SALE + timedelta(days=1))
    later = SALE + timedelta(days=200)
    assert scanner.recover_known(now=later) == 1
    with Session(store.engine) as s:
        row = s.exec(select(LoyaltyEntitlement).where(LoyaltyEntitlement.order_id == order()['id'])).one()
        assert row.next_check_at == (later + timedelta(days=7)).replace(tzinfo=None)


# --- rate limits ----------------------------------------------------------

def test_one_anonymous_client_cannot_starve_members(store, monkeypatch):
    mock_shopify_oauth(monkeypatch)
    app = make_client(store, pilot(loyalty_pos_session_requests=5, loyalty_pos_total_requests=10)).app
    known = TestClient(app, base_url=BASE, client=('198.51.100.7', 1000))
    assert known.get(URL, headers=AUTH).status_code == 200
    attacker = TestClient(app, base_url=BASE, client=('203.0.113.9', 1000))
    codes = [attacker.get(URL).status_code for _ in range(30)]
    assert codes.count(401) == 5
    other = TestClient(app, base_url=BASE, client=('198.51.100.8', 1000))
    assert other.get(rewards.ROOT + '/login', follow_redirects=False).status_code == 303
    # Even with the shared budget exhausted, a verified member keeps working.
    for i in range(3):
        flood = TestClient(app, base_url=BASE, client=(f'203.0.113.{20 + i}', 1000))
        for _ in range(5):
            flood.get(URL)
    assert other.get(rewards.ROOT + '/login', follow_redirects=False).status_code == 429
    assert known.get(URL, headers=AUTH).status_code == 200


def test_anonymous_flood_cannot_lock_out_registers(store):
    add_entry(store.engine, 20)
    c = pos_client(store.engine, configuration(loyalty_pos_total_requests=3))
    assert [c.get('/api/loyalty/pos/customers/101').status_code for _ in range(5)][-1] == 429
    cors = {'Origin': 'https://cdn.shopify.com', 'Access-Control-Request-Method': 'GET',
            'Access-Control-Request-Headers': 'authorization'}
    assert {c.options('/api/loyalty/pos/customers/101', headers=cors).status_code for _ in range(5)} == {204}
    assert read(c).status_code == 200
    app = FastAPI()
    app.include_router(loyalty_member.build_router(store.engine, customer_settings(loyalty_pos_total_requests=2)))
    m = TestClient(app)
    cors['Access-Control-Request-Method'] = 'POST'
    assert {m.options(loyalty_member.PATH, headers=cors).status_code for _ in range(4)} == {204}
    for _ in range(4):
        m.post(loyalty_member.PATH, json={'code': 'x'})
    from test_loyalty_pos import token
    assert m.post(loyalty_member.PATH, json={'code': 'DGR1' + 'A' * 26},
                  headers={'Authorization': 'Bearer ' + token()}).status_code == 404


# --- sessions -------------------------------------------------------------

def begin(client):
    start = client.get(rewards.ROOT + '/login', follow_redirects=False)
    return parse_qs(urlsplit(start.headers['location']).query)['state'][0]


def test_closure_ends_every_earlier_web_session(store, monkeypatch):
    mock_shopify_oauth(monkeypatch)
    owner = make_client(store, customer_settings())
    other = TestClient(owner.app, base_url=BASE)
    pending = TestClient(owner.app, base_url=BASE)
    sign_in(owner); sign_in(other)
    state = begin(pending)
    assert owner.post(rewards.ROOT + '/delete', headers=ORIGIN).status_code == 200
    assert other.post(rewards.ROOT + '/reopen', headers=ORIGIN).status_code == 401
    assert pending.get(rewards.ROOT + '/callback', params={'state': state, 'code': 'c'}).status_code == 401
    assert customer_account.is_closed(store.engine, SHOP, '101')
    fresh = owner.get(rewards.ROOT + '/callback', params={'state': begin(owner), 'code': 'c'})
    assert fresh.status_code == 410
    assert owner.post(rewards.ROOT + '/reopen', headers=ORIGIN).status_code == 200
    assert owner.get(rewards.ROOT + '/card.png').status_code == 200
    assert other.get(rewards.ROOT + '/card.png').status_code == 403
    assert other.post(rewards.ROOT + '/delete', headers=ORIGIN).status_code == 401


def test_web_sign_out_revokes_only_that_session(store, monkeypatch):
    mock_shopify_oauth(monkeypatch)
    a = make_client(store, customer_settings())
    b = TestClient(a.app, base_url=BASE)
    sign_in(a); sign_in(b)
    copied = a.cookies.get(rewards.SESSION)
    a.post(rewards.ROOT + '/logout', headers=ORIGIN)
    replay = TestClient(a.app, base_url=BASE)
    replay.cookies.set(rewards.SESSION, copied)
    assert replay.get(rewards.ROOT + '/card.png').status_code == 403
    assert b.get(rewards.ROOT + '/card.png').status_code == 200


def test_ambiguous_closure_requests_are_refused(store, monkeypatch):
    mock_shopify_oauth(monkeypatch)
    c = make_client(store, pilot())
    sign_in(c)
    assert c.post(rewards.ROOT + '/delete?action=request-deletion&action=x', headers=ORIGIN).status_code == 400
    assert c.post(URL + '/delete', headers=[*AUTH.items(), ('X-Confirm-Closure', 'close-rewards-account'),
                                            ('X-Confirm-Closure', 'request-rewards-deletion')]).status_code == 400
    assert not customer_account.is_closed(store.engine, SHOP, '101')


def broker(c, **changes):
    challenge = c.get(URL, headers={'X-Rewards-Login': 'start'}).json()['challenge']
    body = dict(challenge=challenge, code='auth-code', code_verifier='v' * 64, client_id='mobile-client',
                redirect_uri='shop.1.degenrewards://signin/callback')
    return c.post(URL, json={**body, **changes})


def test_reopened_member_needs_a_fresh_mobile_sign_in(store, monkeypatch):
    mock_shopify_oauth(monkeypatch)
    c = make_client(store, pilot())
    early = broker(c).json()
    assert early['access_token'] == 'token-for-101' and early['expires_in'] == 600
    stale = c.get(URL, headers={'X-Rewards-Login': 'start'}).json()['challenge']
    assert c.post(URL + '/delete', headers=CLOSE).status_code == 200
    assert broker(c).status_code == 410
    customer_account.reopen_account(store.engine, SHOP, '101')
    for headers in (AUTH, {**AUTH, 'X-Rewards-Session': early['rewards_session']},
                    {**AUTH, 'X-Rewards-Session': 'forged'}):
        r = c.get(URL, headers=headers)
        assert r.status_code == 401 and r.headers['rewards-access'] == 'fresh-login'
    assert c.post(URL + '/delete', headers=ERASE).status_code == 401
    assert c.post(URL + '/delete', headers=CLOSE).status_code == 401
    assert broker(c, challenge=stale).status_code == 401
    grant = {**AUTH, 'X-Rewards-Session': broker(c).json()['rewards_session']}
    assert c.get(URL, headers=grant).status_code == 200
    assert c.post(URL + '/delete', headers={**CLOSE, **grant}).status_code == 200


@pytest.mark.parametrize('changes', [
    {'challenge': 'forged'}, {'redirect_uri': 'https://evil.example/cb'}, {'code_verifier': 'short'},
    {'client_id': 'bad id!'}, {'extra': '1'}, {'code': 5},
])
def test_mobile_login_rejects_malformed_requests(store, monkeypatch, changes):
    mock_shopify_oauth(monkeypatch)
    assert broker(make_client(store, pilot()), **changes).status_code == 401


def test_mobile_login_respects_pilot_and_provider_errors(store, monkeypatch):
    mock_shopify_oauth(monkeypatch)
    assert broker(make_client(store, pilot(loyalty_pilot_customer_ids='102'))).status_code == 403
    assert make_client(store, customer_settings()).post(URL, json={}).status_code == 503


def test_mobile_login_maps_rejected_code(store, monkeypatch):
    original = httpx.Client

    def provider(request):
        if request.url.path.endswith('openid-configuration'):
            return httpx.Response(200, json={'token_endpoint': 'https://accounts.example.test/token'})
        return httpx.Response(400, json={'error': 'invalid_grant'})
    monkeypatch.setattr(rewards.httpx, 'Client', lambda **kw: original(transport=httpx.MockTransport(provider), **kw))
    assert broker(make_client(store, pilot())).status_code == 401


def test_member_key_is_stable_and_opaque(store, monkeypatch):
    settings = pilot(loyalty_pilot_customer_ids='101,102')
    c = make_client(store, settings)
    with monkeypatch.context() as m:
        mock_shopify_oauth(m, '101')
        one = c.get(URL, headers=AUTH).json()['member_key']
        assert one == c.get(URL, headers=AUTH).json()['member_key'] and len(one) == 32
    with monkeypatch.context() as m:
        mock_shopify_oauth(m, '102')
        assert c.get(URL, headers={'Authorization': 'Bearer token-for-102'}).json()['member_key'] != one


def test_session_revision_migration_marks_earlier_closures(tmp_path):
    engine = create_engine('sqlite:///' + str(tmp_path / 'old.db'))
    with engine.begin() as conn:
        conn.execute(text('CREATE TABLE rewards_app_member (id INTEGER NOT NULL PRIMARY KEY, shop VARCHAR(255) NOT NULL, '
                          'customer VARCHAR(32) NOT NULL, deletion_requested_at DATETIME, '
                          'CONSTRAINT uq_rewards_app_member UNIQUE (shop, customer))'))
        conn.execute(text("INSERT INTO rewards_app_member (shop, customer) VALUES ('s', '1')"))
    install_schema(engine); install_schema(engine)
    assert schema_ready(engine, include_customer=True)
    assert customer_account.session_revision(engine, 's', '1') == 1


def test_session_revision_migration_on_existing_schema(store):
    with store.engine.begin() as conn:
        conn.execute(text('ALTER TABLE rewards_app_member DROP COLUMN session_revision'))
        conn.execute(text("INSERT INTO rewards_app_member (shop, customer) VALUES ('s', '1')"))
    assert not schema_ready(store.engine, include_customer=True)
    install_schema(store.engine); install_schema(store.engine)
    assert schema_ready(store.engine, include_customer=True)
    assert customer_account.session_revision(store.engine, 's', '1') == 1


# --- transport and contact ------------------------------------------------

def test_plain_http_redirects_to_https(store):
    c = make_client(store, customer_settings())
    for headers in ({'X-Forwarded-Proto': 'http'}, {'CF-Visitor': '{"scheme":"http"}'}):
        r = c.get(rewards.ROOT + '/?info=support', headers=headers, follow_redirects=False)
        assert r.status_code == 308 and r.headers['location'] == BASE + '/rewards/app/?info=support'
    ok = c.get(rewards.ROOT + '/', headers={'X-Forwarded-Proto': 'https'})
    assert ok.status_code == 200 and 'max-age' in ok.headers['strict-transport-security']


@pytest.mark.parametrize('query', ['', '?info=support', '?info=privacy', '?info=delete'])
def test_contact_email_is_exempt_from_edge_obfuscation(store, query):
    page = make_client(store, customer_settings()).get(rewards.ROOT + '/' + query).text
    assert page.count('mailto:') == page.count('<!--email_off--><a href="mailto:') == 1
    assert '</a><!--/email_off-->' in page
