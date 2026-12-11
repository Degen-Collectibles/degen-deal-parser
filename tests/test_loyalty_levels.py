"""Spend-based membership levels, POS audited level discounts, and customer web visibility."""
from datetime import datetime, timedelta, timezone
import json

import pytest
from cryptography.fernet import Fernet
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import text
from sqlmodel import Session

from app.loyalty.levels import customer_level, level_details
from app.loyalty.models import LoyaltyEntitlement
from app.routers import loyalty_pos, rewards_customer
from test_loyalty_customer import BASE, customer_settings, make_client as make_customer_client, mock_shopify_oauth, sign_in
from test_loyalty_pos import SHOP, add_entry, configuration, token as staff_token
from test_loyalty_service import store


@pytest.mark.parametrize('cents,name,percent', [
    (0, 'Bronze', 0.0),
    (99999, 'Bronze', 0.0),
    (100000, 'Silver', 2.5),
    (200000, 'Gold', 5.0),
    (500000, 'Platinum', 7.5),
    (1000000, 'Diamond', 10.0),
])
def test_level_boundaries_and_rates(cents, name, percent):
    info = level_details(cents)
    assert info['name'] == name and info['percent'] == percent


def test_rolling_12_month_spend_excludes_shadow_review_holds_old_and_other_customers(store):
    now = datetime(2028, 2, 29, 12, tzinfo=timezone.utc)
    cutoff = now.replace(year=2027, day=28)
    with Session(store.engine) as session:
        rows = [
            ('101', cutoff, 'eligible', False, False, cutoff),                   # exactly at cutoff -> excluded
            ('101', cutoff + timedelta(seconds=1), 'eligible', False, False, cutoff),  # inside window -> counted
            ('101', now, 'shadow', False, False, now),                           # shadow (Bronze at launch) -> excluded
            ('101', now, 'review', False, False, now),                           # review -> excluded
            ('101', now, 'eligible', True, False, now),                          # manual_hold -> excluded
            ('101', now, 'eligible', False, True, now),                          # identity_hold -> excluded
            ('102', now, 'eligible', False, False, now),                         # other customer -> excluded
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
    info = customer_level(store.engine, SHOP, '101', now)
    assert info['spend'] == 100000 and info['name'] == 'Silver' and info['percent'] == 2.5


def _pos_client(store, **changes):
    app = FastAPI()
    app.include_router(loyalty_pos.build_router(store.engine, configuration(**changes)))
    return TestClient(app)


def test_pos_level_is_hidden_when_flag_off_and_audited_when_enabled(store):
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

    # Flag OFF: GET omits level, POST returns 503.
    off = _pos_client(store, loyalty_levels_enabled=False)
    snap_off = off.get('/api/loyalty/pos/customers/101', headers=headers).json()
    assert 'level' not in snap_off and 'level_discount_available' not in snap_off
    assert off.post('/api/loyalty/pos/customers/101/level-discount', headers=headers, json={'line_count': 2}).status_code == 503

    # Flag ON: GET returns Gold 5%, POST validates & writes server audit log.
    on = _pos_client(store, loyalty_levels_enabled=True)
    snap_on = on.get('/api/loyalty/pos/customers/101', headers=headers).json()
    assert snap_on['level']['name'] == 'Gold' and snap_on['level']['percent'] == 5.0
    assert snap_on['level_discount_available'] is True

    # CORS preflight + auth/origin/body validation on POST.
    preflight = on.options(
        '/api/loyalty/pos/customers/101/level-discount',
        headers={
            'Origin': 'https://cdn.shopify.com',
            'Access-Control-Request-Method': 'POST',
            'Access-Control-Request-Headers': 'authorization, content-type',
        },
    )
    assert preflight.status_code == 204
    assert on.post('/api/loyalty/pos/customers/101/level-discount', json={'line_count': 1}).status_code == 401
    assert on.post('/api/loyalty/pos/customers/101/level-discount', headers={**headers, 'Origin': 'https://evil.example'}, json={'line_count': 1}).status_code == 403
    assert on.post('/api/loyalty/pos/customers/101/level-discount', headers=headers, json={'line_count': 0}).status_code == 400
    assert on.post('/api/loyalty/pos/customers/101/level-discount', headers=headers, json={'line_count': True}).status_code == 400
    assert on.post('/api/loyalty/pos/customers/101/level-discount', headers=headers, json={'line_count': 1, 'extra': 1}).status_code == 400

    # Bronze customer (no spend) gets 409 and writes no audit row.
    assert on.post('/api/loyalty/pos/customers/102/level-discount', headers=headers, json={'line_count': 1}).status_code == 409

    # Gold customer gets 200 and records an immutable audit row.
    authorized = on.post('/api/loyalty/pos/customers/101/level-discount', headers=headers, json={'line_count': 3})
    assert authorized.status_code == 200
    payload = authorized.json()
    assert payload['level']['name'] == 'Gold' and payload['level_discount_available'] is True and payload['audit_id'] >= 1
    with store.engine.connect() as conn:
        rows = conn.execute(text(
            'SELECT customer_id, level_name, discount_bps, line_count FROM loyalty_level_discount_audit'
        )).all()
    assert rows == [('gid://shopify/Customer/101', 'Gold', 500, 3)]


def test_customer_web_hides_levels_when_disabled_and_shows_progress_when_enabled(store, monkeypatch):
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

    # Flag OFF: neither signed-out nor signed-in web page mentions Levels.
    off_client = make_customer_client(store, customer_settings(loyalty_levels_enabled=False))
    assert 'Levels and store perks' not in off_client.get(rewards_customer.ROOT + '/').text
    signed_in_off = sign_in(off_client).text
    assert 'Levels and store perks' not in signed_in_off and 'Silver member' not in signed_in_off

    # Flag ON: shows Silver member + $750.00 to Gold + Levels accordion.
    on_client = make_customer_client(store, customer_settings(loyalty_levels_enabled=True))
    assert 'Levels and store perks' in on_client.get(rewards_customer.ROOT + '/').text
    signed_in_on = sign_in(on_client).text
    assert 'Silver member' in signed_in_on and '$750.00 in eligible purchases to reach Gold.' in signed_in_on
