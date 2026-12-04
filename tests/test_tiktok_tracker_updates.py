from datetime import datetime, timedelta, timezone
from contextlib import ExitStack
from unittest.mock import patch

from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy.pool import StaticPool
from app.routers import tiktok_streamer as streamer

import pytest
from sqlmodel import SQLModel, Session, create_engine, select

from app.models import TikTokOrder
from app.ops_chat import DegenOpsChatToolRunner
from app.ops_mcp import DegenOpsMcpHarness
from app.tiktok.tiktok_ingest import upsert_tiktok_order_from_payload
from scripts import tiktok_backfill as sync


@pytest.fixture
def db():
    engine = create_engine("sqlite://", poolclass=StaticPool, connect_args={"check_same_thread": False})
    SQLModel.metadata.create_all(engine)
    with Session(engine) as session:
        yield session


def save(db, payload):
    sync.upsert_tiktok_order(db, payload, shop_id="synthetic", shop_cipher="", source="test")
    db.commit()


def test_sparse_updates_preserve_status_net_and_attribution(db):
    save(db, {"id": "abc1234", "status": "cancelled", "update_time": 12345,
              "payment": {"total_amount": "25", "tax": "1.50"},
              "seller_id": "seller", "currency": "USD", "skus": [{"creator_username": "creator"}]})
    for write in (save, lambda db, p: upsert_tiktok_order_from_payload(db, TikTokOrder, p)):
        write(db, {"id": "abc1234", "status": "awaiting_shipment", "tax_amount": "1.50", "skus": [{}]})
        db.commit()
        row = db.exec(select(TikTokOrder)).one()
        assert row.order_status == "cancelled"
        assert row.subtotal_ex_tax == 23.5
        assert row.affiliate_attribution_json != "{}"
        assert (row.currency, row.seller_id) == ("USD", "seller")


def test_lookup_and_scheduled_recovery_for_older_order(db):
    old = datetime.now(timezone.utc) - timedelta(days=9)
    save(db, {"id": "synthetic1234", "create_time": old.isoformat(), "status": "paid"})
    runner = DegenOpsChatToolRunner(scope="tiktok", harness=DegenOpsMcpHarness(session_factory=lambda: db))
    with patch.object(sync, "fetch_tiktok_order_details", return_value=[
        {"id": "synthetic1234", "status": "cancelled", "update_time": int(old.timestamp()) + 60}
    ]) as fetch:
        sync._reconcile_older_orders(db, object(), since=old+timedelta(days=1), base_url="", app_key="",
            app_secret="", access_token="", shop_id="synthetic", shop_cipher="")
        assert fetch.call_args.kwargs["order_ids"] == ["synthetic1234"]
    assert runner.call_tool("get_tiktok_orders", {"search": "synthetic1234", "status": "cancelled"})["orders"]
    assert runner.call_tool("get_tiktok_orders", {"search": "#1234", "days": 30})["orders"]

def test_browser_poll_reconciles_bursts_late_details_and_cancellations(db):
    now = datetime.now(timezone.utc)
    base = {"create_time": (now-timedelta(hours=7)).isoformat(), "update_time": now.isoformat(),
            "status": "awaiting_shipment", "total_price": "25"}
    for i in range(22):
        save(db, dict(base, id=str(i)))
    app = FastAPI()
    app.include_router(streamer.router)
    app.dependency_overrides[streamer.get_session] = lambda: db
    with ExitStack() as mocks:
        for name, result in {
            "_require_live_stream": None, "_build_effective_stream_context": {},
            "_streamer_session_gmv": {"session_gmv": 0, "session_orders": 0, "session_total_orders": 0},
            "_get_live_analytics_snapshot": {}, "get_chat_status": {"status": "offline"},
            "get_current_streamer": "", "_compute_order_velocity": [], "_compute_buyer_lifetime_totals": {},
        }.items():
            mocks.enter_context(patch.object(streamer, name, return_value=result))
        client = TestClient(app)
        url = "/tiktok/streamer/poll?snapshot=1"
        first = client.get(url).json()
        assert len(first["orders"]) == 22
        save(db, dict(base, id="0", status="cancel_requested"))
        save(db, dict(base, id="1", total_price="40", subtotal_price="40"))
        save(db, dict(base, id="late", update_time=(now-timedelta(minutes=5)).isoformat()))
        second = client.get(url, params={"snapshot": 1, "since": first["latest_updated_at"]}).json()
        rows = {r["tiktok_order_id"]: r for r in second["orders"]}
        assert rows["0"]["order_status"] == "cancel_requested"
        assert rows["1"]["total_price"] == 40
        assert "late" in rows


def test_orders_refresh_and_provider_time_use_separate_clocks(db):
    from app.routers import tiktok_orders
    from starlette.requests import Request

    request = Request({"type": "http", "method": "GET", "path": "/tiktok/orders/poll", "headers": []})
    save(db, {"id": "fresh", "status": "awaiting_shipment"})
    with patch.object(tiktok_orders, "require_role_response", return_value=None):
        save(db, {"id": "fresh", "update_time": 12345, "status": "cancelled"})
        first = tiktok_orders.tiktok_orders_poll(request, db)
        save(db, {"id": "fresh", "update_time": 12345, "payment": {"total_amount": 50}})
        second = tiktok_orders.tiktok_orders_poll(request, db)
    row = db.exec(select(TikTokOrder)).one()
    assert row.order_status == "cancelled" and row.total_price == 50
    assert first["latest_updated_at"] == second["latest_updated_at"]
    assert first["latest_received_at"] != second["latest_received_at"]
