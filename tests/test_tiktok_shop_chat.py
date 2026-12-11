import json
from datetime import timedelta

from sqlmodel import Session, SQLModel, create_engine

from app.models import AuditLog, TikTokAuth, TikTokOrder, TikTokProduct, TikTokReturn, utcnow
from app.tiktok import shop_chat


def test_shop_tools_use_exact_stream_window_and_minimize_customer_data(monkeypatch):
    engine = create_engine("sqlite://")
    SQLModel.metadata.create_all(engine, tables=[m.__table__ for m in (AuditLog, TikTokAuth, TikTokOrder, TikTokProduct, TikTokReturn)])
    now = utcnow().replace(microsecond=0)
    start = now - timedelta(hours=2)
    monkeypatch.setattr(shop_chat, "_get_live_sessions_list", lambda: [
        {"id": "S1", "start_time": int(start.timestamp()), "end_time": int(now.timestamp()), "gmv": 80}])
    with Session(engine) as db:
        db.add(TikTokAuth(tiktok_shop_id="SHOP-DEGEN", shop_cipher="CIPHER-DEGEN", access_token="test-only"))
        for i, ts in enumerate([start, now]):
            db.add(TikTokOrder(tiktok_order_id=f"O{i}", order_number=f"N{i}", created_at=ts, updated_at=ts,
                financial_status="paid", order_status="AWAITING_SHIPMENT", subtotal_price=85, currency="USD",
                customer_name="Private buyer", customer_email="private@example.org", shop_id="SHOP-DEGEN" if i else None,
                line_items_json=json.dumps([{"product_name": "Orchid Box", "quantity": 1, "sale_price": 85}])))
        # Another shop's order in the same window is not this stream's sale.
        db.add(TikTokOrder(tiktok_order_id="OTHER", order_number="OTHER", created_at=start, updated_at=start,
            financial_status="paid", order_status="COMPLETED", subtotal_price=500, currency="USD", shop_id="SHOP-OTHER",
            line_items_json=json.dumps([{"product_name": "Other Shop Box", "quantity": 1, "sale_price": 500}])))
        db.add(TikTokProduct(title="Orchid Box", tiktok_product_id="P1", status="ACTIVATE"))
        for i, state in enumerate(["AWAITING_BUYER_SHIP", "CANCELLATION_REQUEST_COMPLETE", "RETURN_REQUEST_REJECT"]):
            db.add(TikTokReturn(record_key=f"return:{i}", kind="return", external_id=f"R{i}", order_id="O0", status=state))
        db.commit()
        tools = shop_chat.ShopTools(db)
        sales = tools.call_tool("sales", {"stream_id": "S1"})
        assert sales["paid_orders"] == 1 and sales["gmv"] == 85
        assert sales["top_sellers"][0]["title"] == "Orchid Box"
        assert "Other Shop Box" not in str(sales) and "connected shop" in sales["source"]
        # A plain time window is not tied to one stream, so it is not narrowed to a shop.
        window = tools.call_tool("sales", {"start": start.isoformat(), "end": (now + timedelta(seconds=1)).isoformat()})
        assert window["paid_orders"] == 3
        orders = tools.call_tool("orders", {"status":"awaiting_shipment"})
        assert orders["matching_count"] == 2
        assert "Private buyer" not in str(sales) and "private@example" not in str(orders)
        assert tools.call_tool("products", {"search":"Orchid"})["products"][0]["id"] == "P1"
        assert tools.call_tool("streams", {})["streams"][0]["gmv"] == 80
        refunds = tools.call_tool("refunds", {"open_only":True})
        assert refunds["matching_count"] == 1 and refunds["cases"][0]["id"] == "R0"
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
