from datetime import datetime

from sqlmodel import Session, select

from app.loyalty.adventure import collection, season
from app.loyalty.models import LoyaltyLedger
from test_loyalty_customer import make_client, mock_shopify_oauth
from test_loyalty_mobile import AUTH, URL, pilot
from test_loyalty_pos import SHOP, add_entry
from test_loyalty_service import store


def test_season_boundaries():
    assert season(datetime(2027, 1, 1, 7, 59)) == "2026-Q4"
    assert season(datetime(2027, 1, 1, 8)) == "2027-Q1"


def test_shop_verified_collection(store, monkeypatch):
    add_entry(store.engine, 520)
    add_entry(store.engine, 2000, customer="102")
    mock_shopify_oauth(monkeypatch)
    orders = f"{SHOP}:trade-night:1,{SHOP}:release-day:2,other:release-day:1"
    response = make_client(store, pilot(loyalty_event_orders=orders)).get(URL, headers=AUTH)
    data = response.json()["adventure"]
    assert data["events"] == ["trade-night"]
    assert data["seasons"] == {data["current"]: 520}
    assert "Order/" not in response.text
    assert collection(store.engine, SHOP, "101")["events"] == []


def test_history_survives_spending_and_changing_seasons(store):
    engine = store.engine
    add_entry(engine, 1000)
    with Session(engine) as session:
        row = session.exec(select(LoyaltyLedger)).one()
        original = season(row.created_at)
        future = datetime(row.created_at.year + 1, 5, 1)
        for i, (reason, delta, expected) in enumerate([
                ("reward_redeemed", -500, 1000), ("reward_restored", 500, 1000),
                ("refund", -200, 800)], 2):
            session.add(LoyaltyLedger(shop=SHOP, account_id=row.account_id,
                entitlement_id=row.entitlement_id, revision=i, business_key=f"event-{i}",
                delta=delta, resulting_points=expected, reason=reason, rule_version="test",
                evidence_hash="a"*64, evidence_json="{}", created_at=future))
            session.commit()
            result = collection(engine, SHOP, "101", now=future)
            assert result["seasons"] == {original: expected, season(future): 0}



def test_calendar_and_receipts(caplog):
    from app.loyalty.adventure import event_receipts
    for month, quarter in [(4,2), (7,3), (10,4)]:
        assert season(datetime(2027, month, 1, 6, 59)) == f'2027-Q{quarter-1}'
        assert season(datetime(2027, month, 1, 7)) == f'2027-Q{quarter}'
    assert not event_receipts(SHOP, f'{SHOP}:trade-night:#1234,broken')
    assert 'Invalid LOYALTY_EVENT_ORDERS' in caplog.text and '#1234' not in caplog.text


def test_backfill_corrections_and_event_refunds(store):
    from app.loyalty.models import LoyaltyEntitlement
    from app.loyalty.adventure import event_receipts
    engine = store.engine
    add_entry(engine, 300)
    receipts = event_receipts(SHOP, f'{SHOP}:release-day:1')
    def read():
        return collection(engine, SHOP, '101', receipts, now=datetime(2026, 12, 1))
    with Session(engine) as session:
        order = session.exec(select(LoyaltyEntitlement)).one()
        order.evidence_json = '{"processed_at":"2026-04-01T06:59:00Z"}'
        order.manual_hold = True
        session.add(order)
        session.commit()
        for i, (reason, delta, net) in enumerate([('refund_review', -50, 250), ('refund', -250, 0)], 2):
            session.add(LoyaltyLedger(shop=SHOP, account_id=order.account_id,
                entitlement_id=order.id, revision=i, business_key=f'review-{i}',
                delta=delta, resulting_points=net, reason=reason, rule_version='test',
                evidence_hash='a'*64, evidence_json='{}'))
            session.commit()
            assert read()['seasons'].get('2026-Q1', 0) == net
            assert read()['events'] == (['release-day'] if net else [])
    add_entry(engine, 850)
    add_entry(engine, 410)
    assert max(read()['seasons'].values()) == 1000


def test_binder_outage_preserves_checkout(store, monkeypatch):
    from app.loyalty import adventure
    from zoneinfo import ZoneInfoNotFoundError
    def unavailable(*args):
        raise ZoneInfoNotFoundError('missing')
    add_entry(store.engine, 520)
    mock_shopify_oauth(monkeypatch)
    monkeypatch.setattr(adventure, 'collection', unavailable)
    data = make_client(store, pilot()).get(URL, headers=AUTH).json()
    assert data['adventure'] is None and data['native_card']
    assert int(data['snapshot']['available_points']) == 520
