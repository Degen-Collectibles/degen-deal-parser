"""Spend-based membership levels, atomic POS discount authorization, immutability, and customer web gating."""
from datetime import datetime, timedelta, timezone
import json
from types import SimpleNamespace

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import event, text
from sqlalchemy.exc import DBAPIError, OperationalError
from sqlmodel import Session

from app.loyalty import levels, readiness
from app.loyalty.levels import (
    LevelDiscountBlocked,
    LevelEvidenceError,
    authorize_level_discount,
    customer_level,
    level_details,
    levels_gates,
)
from app.loyalty.models import LoyaltyEntitlement, LoyaltyLevelDiscountAudit
from app.loyalty.schema import install_schema, schema_ready
from app.routers import loyalty_pos, rewards_customer
from test_loyalty_customer import customer_settings, make_client as make_customer_client, mock_shopify_oauth, sign_in
from test_loyalty_pos import SHOP, add_entry, configuration, token as staff_token
from test_loyalty_service import store

START_AT = '2026-01-01T00:00:00Z'


@pytest.mark.parametrize('cents,name,percent,bps', [
    (0, 'Bronze', 0.0, 0),
    (99999, 'Bronze', 0.0, 0),
    (100000, 'Silver', 2.5, 250),
    (200000, 'Gold', 5.0, 500),
    (500000, 'Platinum', 7.5, 750),
    (1000000, 'Diamond', 10.0, 1000),
])
def test_level_boundaries_and_rates(cents, name, percent, bps):
    info = level_details(cents)
    assert info['name'] == name and info['percent'] == percent and info['rate_bps'] == bps


def test_levels_gates_and_readiness_require_explicit_start_cutoff(store):
    assert levels_gates(configuration()) == ['levels_disabled']
    assert levels_gates(configuration(loyalty_levels_enabled=True)) == ['levels_start_at_unset']
    assert levels_gates(configuration(loyalty_levels_enabled=True, loyalty_levels_start_at='not-a-date')) == ['levels_start_at_unset']
    assert levels_gates(configuration(loyalty_levels_enabled=True, loyalty_levels_start_at=START_AT)) == []

    assert not readiness.ready(store.engine, configuration(loyalty_levels_enabled=True), SimpleNamespace())
    assert readiness.ready(store.engine, configuration(loyalty_levels_enabled=True, loyalty_levels_start_at=START_AT), SimpleNamespace())


def test_rolling_12_month_window_start_cutoff_and_no_created_at_undercount(store):
    now = datetime(2028, 2, 29, 12, tzinfo=timezone.utc)
    cutoff = now.replace(year=2027, day=28)
    launch = datetime(2027, 6, 1, 0, tzinfo=timezone.utc)
    with Session(store.engine) as session:
        rows = [
            # Before LOYALTY_LEVELS_START_AT (even though within 12 months and eligible, e.g. promoted from shadow): excluded!
            ('101', datetime(2027, 5, 31, 23, 59, tzinfo=timezone.utc), 'eligible', False, False, datetime(2027, 6, 2)),
            # After LOYALTY_LEVELS_START_AT, even with an older created_at (>7 days earlier): MUST be counted (no 7-day heuristic)!
            ('101', datetime(2027, 7, 1, 12, tzinfo=timezone.utc), 'eligible', False, False, datetime(2026, 1, 1)),
            ('101', datetime(2028, 1, 15, 12, tzinfo=timezone.utc), 'eligible', False, False, datetime(2026, 2, 1)),
            # Review, shadow, holds, and other customers: excluded.
            ('101', now, 'shadow', False, False, now),
            ('101', now, 'review', False, False, now),
            ('101', now, 'eligible', True, False, now),
            ('101', now, 'eligible', False, True, now),
            ('102', now, 'eligible', False, False, now),
        ]
        for idx, (cid, proc_dt, status, manual_hold, identity_hold, created_dt) in enumerate(rows):
            session.add(LoyaltyEntitlement(
                shop=SHOP,
                customer_id=f'gid://shopify/Customer/{cid}',
                order_id=f'gid://shopify/Order/{100 + idx}',
                net_cents=100000,
                status=status,
                manual_hold=manual_hold,
                identity_hold=identity_hold,
                evidence_json=json.dumps({'processed_at': proc_dt.isoformat()}),
                created_at=created_dt.replace(tzinfo=None),
            ))
        session.commit()
    info = customer_level(store.engine, SHOP, '101', start_at=launch, now=now)
    assert info['spend'] == 200000 and info['name'] == 'Gold' and info['percent'] == 5.0

    # With launch earlier than rolling cutoff, exact rolling 12-month boundary applies (cutoff excluded).
    early_launch = datetime(2025, 1, 1, 0, tzinfo=timezone.utc)
    with Session(store.engine) as session:
        session.add(LoyaltyEntitlement(
            shop=SHOP,
            customer_id='gid://shopify/Customer/103',
            order_id='gid://shopify/Order/999',
            net_cents=100000,
            status='eligible',
            evidence_json=json.dumps({'processed_at': cutoff.isoformat()}),
            created_at=cutoff.replace(tzinfo=None),
        ))
        session.commit()
    assert customer_level(store.engine, SHOP, '103', start_at=early_launch, now=now)['spend'] == 0


def test_malformed_evidence_fails_closed_without_breaking_pos_points(store):
    add_entry(store.engine, 400, customer='101')
    with Session(store.engine) as session:
        session.add(LoyaltyEntitlement(
            shop=SHOP,
            customer_id='gid://shopify/Customer/101',
            order_id='gid://shopify/Order/8801',
            net_cents=250000,
            status='eligible',
            evidence_json='{bad-json',
        ))
        session.commit()
    with pytest.raises(LevelEvidenceError):
        customer_level(store.engine, SHOP, '101', start_at=datetime(2026, 1, 1, tzinfo=timezone.utc))

    # POS GET still shows points cleanly and omits level instead of 500.
    client = _pos_client(store, loyalty_levels_enabled=True, loyalty_levels_start_at=START_AT)
    headers = {'Authorization': 'Bearer ' + staff_token()}
    resp = client.get('/api/loyalty/pos/customers/101', headers=headers)
    assert resp.status_code == 200
    body = resp.json()
    assert body['balance_points'] == '400' and 'level' not in body

    # POS POST fails closed with 503 (never 500).
    post = client.post(
        '/api/loyalty/pos/customers/101/level-discount',
        headers=headers,
        json={'line_count': 1, 'level_name': 'Gold', 'discount_bps': 500},
    )
    assert post.status_code == 503


def test_audit_row_constructed_fresh_on_retry_and_protected_by_append_only_triggers(store):
    now = datetime.now(timezone.utc)
    with Session(store.engine) as session:
        session.add(LoyaltyEntitlement(
            shop=SHOP,
            customer_id='gid://shopify/Customer/101',
            order_id='gid://shopify/Order/7701',
            net_cents=250000,
            status='eligible',
            evidence_json=json.dumps({'processed_at': now.isoformat()}),
            created_at=now.replace(tzinfo=None),
        ))
        session.commit()

    settings = configuration(loyalty_levels_enabled=True, loyalty_levels_start_at=START_AT)

    # Simulate a retryable serialization failure (SQLSTATE 40001) on first commit.
    attempts = {'n': 0}

    def fail_once(conn, cursor, statement, parameters, context, executemany):
        if 'INSERT INTO loyalty_level_discount_audit' in statement and attempts['n'] == 0:
            attempts['n'] += 1
            orig = Exception('serialization failure')
            orig.sqlstate = '40001'
            raise DBAPIError(statement, parameters, orig)

    event.listen(store.engine, 'before_cursor_execute', fail_once)
    try:
        audit_id, level = authorize_level_discount(
            store.engine, settings, SHOP, '101', 's' * 64,
            expected_level_name='Gold', expected_discount_bps=500, line_count=2,
        )
    finally:
        event.remove(store.engine, 'before_cursor_execute', fail_once)

    assert attempts['n'] == 1 and audit_id >= 1 and level['name'] == 'Gold'
    with store.engine.connect() as conn:
        rows = conn.execute(text('SELECT id, level_name, discount_bps, line_count FROM loyalty_level_discount_audit')).all()
    assert rows == [(audit_id, 'Gold', 500, 2)]

    # Append-only immutability triggers block UPDATE and DELETE on the audit table.
    with pytest.raises((DBAPIError, OperationalError)):
        with store.engine.begin() as conn:
            conn.execute(text("UPDATE loyalty_level_discount_audit SET line_count = 99"))
    with pytest.raises((DBAPIError, OperationalError)):
        with store.engine.begin() as conn:
            conn.execute(text("DELETE FROM loyalty_level_discount_audit"))
    assert schema_ready(store.engine)


def _pos_client(store, **changes):
    app = FastAPI()
    app.include_router(loyalty_pos.build_router(store.engine, configuration(**changes)))
    return TestClient(app)


def test_pos_level_gating_atomic_mismatch_review_and_request_bounds(store):
    add_entry(store.engine, 500, customer='101')
    now = datetime.now(timezone.utc)
    with Session(store.engine) as session:
        session.add(LoyaltyEntitlement(
            shop=SHOP,
            customer_id='gid://shopify/Customer/101',
            order_id='gid://shopify/Order/5551',
            net_cents=250000,
            status='eligible',
            evidence_json=json.dumps({'processed_at': now.isoformat()}),
            created_at=now.replace(tzinfo=None),
        ))
        session.commit()

    headers = {'Authorization': 'Bearer ' + staff_token()}
    valid_body = {'line_count': 3, 'level_name': 'Gold', 'discount_bps': 500}

    # Flag OFF or start_at unset: GET omits level, POST & OPTIONS return 503.
    for cfg in (dict(loyalty_levels_enabled=False), dict(loyalty_levels_enabled=True, loyalty_levels_start_at='')):
        off = _pos_client(store, **cfg)
        snap_off = off.get('/api/loyalty/pos/customers/101', headers=headers).json()
        assert 'level' not in snap_off and 'level_discount_available' not in snap_off
        assert off.post('/api/loyalty/pos/customers/101/level-discount', headers=headers, json=valid_body).status_code == 503
        assert off.options('/api/loyalty/pos/customers/101/level-discount', headers={'Origin': 'https://cdn.shopify.com', 'Access-Control-Request-Method': 'POST'}).status_code == 503

    # Flag ON with valid start_at: GET returns Gold 5%, POST validates strictly.
    on = _pos_client(store, loyalty_levels_enabled=True, loyalty_levels_start_at=START_AT)
    snap_on = on.get('/api/loyalty/pos/customers/101', headers=headers).json()
    assert snap_on['level']['name'] == 'Gold' and snap_on['level']['percent'] == 5.0
    assert snap_on['level_discount_available'] is True

    # Preflight checks.
    assert on.options(
        '/api/loyalty/pos/customers/101/level-discount',
        headers={'Origin': 'https://cdn.shopify.com', 'Access-Control-Request-Method': 'POST', 'Access-Control-Request-Headers': 'authorization, content-type'},
    ).status_code == 204
    assert on.options(
        '/api/loyalty/pos/customers/101/level-discount',
        headers={'Origin': 'https://evil.example', 'Access-Control-Request-Method': 'POST'},
    ).status_code == 403
    assert on.options(
        '/api/loyalty/pos/customers/101/level-discount',
        headers={'Origin': 'https://cdn.shopify.com', 'Access-Control-Request-Method': 'GET'},
    ).status_code == 403
    assert on.options(
        '/api/loyalty/pos/customers/101/level-discount',
        headers={'Origin': 'https://cdn.shopify.com', 'Access-Control-Request-Method': 'POST', 'Access-Control-Request-Headers': 'x-evil'},
    ).status_code == 403

    # Auth, origin, query, content-type, size, and schema validation on POST.
    assert on.post('/api/loyalty/pos/customers/101/level-discount', json=valid_body).status_code == 401
    assert on.post('/api/loyalty/pos/customers/101/level-discount', headers={**headers, 'Origin': 'https://evil.example'}, json=valid_body).status_code == 403
    assert on.post('/api/loyalty/pos/customers/101/level-discount?x=1', headers=headers, json=valid_body).status_code == 400
    assert on.post('/api/loyalty/pos/customers/0/level-discount', headers=headers, json=valid_body).status_code == 400
    assert on.post('/api/loyalty/pos/customers/101/level-discount', headers={**headers, 'Content-Type': 'text/plain'}, content=json.dumps(valid_body)).status_code == 400
    assert on.post('/api/loyalty/pos/customers/101/level-discount', headers={**headers, 'Content-Type': 'application/json'}, content='{' + ' ' * 600 + '}').status_code == 400
    assert on.post('/api/loyalty/pos/customers/101/level-discount', headers=headers, json={'line_count': 0, 'level_name': 'Gold', 'discount_bps': 500}).status_code == 400
    assert on.post('/api/loyalty/pos/customers/101/level-discount', headers=headers, json={'line_count': True, 'level_name': 'Gold', 'discount_bps': 500}).status_code == 400

    # Level mismatch (e.g. client claims Diamond 10% for a Gold 5% customer) returns 409 and writes NO audit row.
    assert on.post('/api/loyalty/pos/customers/101/level-discount', headers=headers, json={'line_count': 1, 'level_name': 'Diamond', 'discount_bps': 1000}).status_code == 409
    assert on.post('/api/loyalty/pos/customers/102/level-discount', headers=headers, json={'line_count': 1, 'level_name': 'Silver', 'discount_bps': 250}).status_code == 409
    with store.engine.connect() as conn:
        assert conn.execute(text('SELECT COUNT(*) FROM loyalty_level_discount_audit')).scalar_one() == 0

    # Valid authorization writes one append-only audit row.
    authorized = on.post('/api/loyalty/pos/customers/101/level-discount', headers=headers, json=valid_body)
    assert authorized.status_code == 200
    payload = authorized.json()
    assert payload['level']['name'] == 'Gold' and payload['level_discount_available'] is True and payload['audit_id'] >= 1
    with store.engine.connect() as conn:
        rows = conn.execute(text(
            'SELECT customer_id, level_name, discount_bps, line_count FROM loyalty_level_discount_audit'
        )).all()
    assert rows == [('gid://shopify/Customer/101', 'Gold', 500, 3)]

    # Adding a review order blocks both GET level exposure and POST authorization (409, no extra audit row).
    with Session(store.engine) as session:
        session.add(LoyaltyEntitlement(
            shop=SHOP,
            customer_id='gid://shopify/Customer/101',
            order_id='gid://shopify/Order/5599',
            net_cents=10000,
            status='review',
            evidence_json=json.dumps({'processed_at': now.isoformat()}),
            created_at=now.replace(tzinfo=None),
        ))
        session.commit()
    snap_rev = on.get('/api/loyalty/pos/customers/101', headers=headers).json()
    assert snap_rev['needs_review'] is True and 'level' not in snap_rev
    assert on.post('/api/loyalty/pos/customers/101/level-discount', headers=headers, json=valid_body).status_code == 409
    with store.engine.connect() as conn:
        assert conn.execute(text('SELECT COUNT(*) FROM loyalty_level_discount_audit')).scalar_one() == 1


def test_customer_web_hides_levels_when_disabled_or_under_review_and_shows_silver_and_diamond(store, monkeypatch):
    add_entry(store.engine, 300, customer='101')
    now = datetime.now(timezone.utc)
    with Session(store.engine) as session:
        session.add(LoyaltyEntitlement(
            shop=SHOP,
            customer_id='gid://shopify/Customer/101',
            order_id='gid://shopify/Order/5552',
            net_cents=125000,
            status='eligible',
            evidence_json=json.dumps({'processed_at': now.isoformat()}),
            created_at=now.replace(tzinfo=None),
        ))
        session.commit()
    mock_shopify_oauth(monkeypatch, customer_id='101')

    # Flag OFF or start_at unset: hides levels everywhere.
    off_client = make_customer_client(store, customer_settings(loyalty_levels_enabled=False))
    assert 'Levels and store perks' not in off_client.get(rewards_customer.ROOT + '/').text
    assert 'Silver member' not in sign_in(off_client).text

    # Flag ON with start_at: shows Silver member + $750.00 to Gold.
    on_client = make_customer_client(store, customer_settings(loyalty_levels_enabled=True, loyalty_levels_start_at=START_AT))
    assert 'Levels and store perks' in on_client.get(rewards_customer.ROOT + '/').text
    signed_in_on = sign_in(on_client).text
    assert 'Silver member' in signed_in_on and '$750.00 in eligible purchases to reach Gold.' in signed_in_on

    # Diamond spend shows highest-level message.
    with Session(store.engine) as session:
        session.add(LoyaltyEntitlement(
            shop=SHOP,
            customer_id='gid://shopify/Customer/101',
            order_id='gid://shopify/Order/5553',
            net_cents=900000,
            status='eligible',
            evidence_json=json.dumps({'processed_at': now.isoformat()}),
            created_at=now.replace(tzinfo=None),
        ))
        session.commit()
    diamond_page = on_client.get(rewards_customer.ROOT + '/').text
    assert 'Diamond member' in diamond_page and "reached our highest level" in diamond_page

    # Under review hides level on web just like POS.
    with Session(store.engine) as session:
        session.add(LoyaltyEntitlement(
            shop=SHOP,
            customer_id='gid://shopify/Customer/101',
            order_id='gid://shopify/Order/5554',
            net_cents=5000,
            status='review',
            evidence_json=json.dumps({'processed_at': now.isoformat()}),
            created_at=now.replace(tzinfo=None),
        ))
        session.commit()
    review_page = on_client.get(rewards_customer.ROOT + '/').text
    assert 'Diamond member' not in review_page and 'under review' in review_page.lower()
