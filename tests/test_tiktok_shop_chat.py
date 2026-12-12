import json
from datetime import timedelta

from sqlmodel import Session, SQLModel, create_engine

from app.models import AuditLog, TikTokOrder, TikTokProduct, TikTokReturn, utcnow
from app.tiktok import shop_chat


def test_shop_tools_use_exact_stream_window_and_minimize_customer_data(monkeypatch):
    engine = create_engine("sqlite://")
    SQLModel.metadata.create_all(engine, tables=[m.__table__ for m in (AuditLog, TikTokOrder, TikTokProduct, TikTokReturn)])
    now = utcnow().replace(microsecond=0)
    start = now - timedelta(hours=2)
    monkeypatch.setattr(shop_chat, "_get_live_sessions_list", lambda: [
        {"id": "S1", "start_time": int(start.timestamp()), "end_time": int(now.timestamp()), "gmv": 80}])
    with Session(engine) as db:
        for i, ts in enumerate([start, now]):
            db.add(TikTokOrder(tiktok_order_id=f"O{i}", order_number=f"N{i}", created_at=ts, updated_at=ts,
                financial_status="paid", order_status="AWAITING_SHIPMENT", subtotal_price=85, currency="USD",
                customer_name="Private buyer", customer_email="private@example.org",
                line_items_json=json.dumps([{"product_name": "Orchid Box", "quantity": 1, "sale_price": 85}])))
        db.add(TikTokProduct(title="Orchid Box", tiktok_product_id="P1", status="ACTIVATE"))
        for i, state in enumerate(["AWAITING_BUYER_SHIP", "CANCELLATION_REQUEST_COMPLETE", "RETURN_REQUEST_REJECT"]):
            db.add(TikTokReturn(record_key=f"return:{i}", kind="return", external_id=f"R{i}", order_id="O0", status=state))
        db.commit()
        tools = shop_chat.ShopTools(db)
        sales = tools.call_tool("sales", {"stream_id": "S1"})
        assert sales["paid_orders"] == 1 and sales["gmv"] == 85
        # The whole shop, like the stream page; the breakdown is given, not left to the model.
        assert sales["source"] == "TikTok Shop orders by creation time"
        assert sales["not_paid_orders"] == sales["total_orders"] - sales["paid_orders"]
        assert sales["top_sellers"][0]["title"] == "Orchid Box"
        orders = tools.call_tool("orders", {"status":"awaiting_shipment"})
        assert orders["matching_count"] == 2
        assert "Private buyer" not in str(sales) and "private@example" not in str(orders)
        assert tools.call_tool("products", {"search":"Orchid"})["products"][0]["id"] == "P1"
        assert tools.call_tool("streams", {})["streams"][0]["gmv"] == 80
        refunds = tools.call_tool("refunds", {"open_only":True})
        assert refunds["matching_count"] == 1 and refunds["cases"][0]["id"] == "R0"
        assert refunds["matching_count_by_kind"] == {"returns": 1, "cancellations": 0}
        assert refunds["cases"][0]["amount"] is None
        assert refunds["sync"]["state"] == "unknown"
        assert not db.in_transaction()
        assert "error" in tools.call_tool("sales", {"stream_id":"absent"})
        assert "error" in tools.call_tool("publish", {})
        assert all(p["url"].startswith("https://seller-us.tiktok.com/") for p in tools.call_tool("policy", {})["sources"])


def test_agent_model_override_is_scoped_to_agent(monkeypatch):
    from types import SimpleNamespace
    from app import ai_client

    settings = SimpleNamespace(ai_provider="nvidia", nvidia_fast_model="existing-fast",
                               degen_agent_model="")
    monkeypatch.setattr(ai_client, "get_settings", lambda: settings)
    assert ai_client.get_degen_agent_model() == "azure/anthropic/eccn-claude-sonnet-5-5"
    settings.degen_agent_model = "custom-chat-model"
    assert ai_client.get_degen_agent_model() == "custom-chat-model"
    assert ai_client.get_fast_model() == "existing-fast"
    settings.ai_provider = "openai"
    settings.degen_agent_model = ""
    assert ai_client.get_degen_agent_model() == ai_client.get_fast_model()


def test_order_breakdown_assigns_one_status_per_order():
    engine = create_engine("sqlite://")
    SQLModel.metadata.create_all(engine, tables=[TikTokOrder.__table__])
    now = utcnow()
    with Session(engine) as db:
        for i, (payment, status) in enumerate([
                ("paid", "completed"), ("unpaid", ""), ("refunded", "cancelled"),
                ("paid", "cancelled"), ("paid", "refund_requested"), ("", "unknown"), ("", "reverse")]):
            db.add(TikTokOrder(tiktok_order_id=f"T{i}", order_number=f"N{i}", created_at=now, updated_at=now,
                               financial_status=payment, order_status=status, subtotal_price=10))
        db.commit()
        result = shop_chat.ShopTools(db).sales(now - timedelta(hours=1), now + timedelta(hours=1), "")
        assert result["order_counts"] == dict(paid=1, unpaid=1, cancelled=1, refunded=2, pending=1, other=1)
        assert result["total_orders"] == 7 and result["gmv"] == 10 and result["refund_count"] == 2
