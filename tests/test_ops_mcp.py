from pathlib import Path
import subprocess
import sys
from datetime import datetime, timedelta, timezone
import json
from typing import get_type_hints

import pytest
import httpx
from pydantic import TypeAdapter
from sqlmodel import SQLModel, Session, create_engine, select

from app.models import (
    ClockifyTimeEntry,
    BuylistSubmission,
    DiscordMessage,
    EmployeeProfile,
    InventoryItem,
    OpsBotMemory,
    PriceHistory,
    ShopifyOrder,
    SupplyRequest,
    TikTokOrder,
    TikTokProduct,
    TimeOffRequest,
    User,
)
from app.ops_mcp import (
    DegenOpsMcpHarness,
    DEGEN_OPS_MCP_TOOL_NAMES,
    DEGEN_OPS_SCOPE_TOOL_NAMES,
    TIKTOK_MCP_TOOL_NAMES,
    _money,
    _normalize_scope,
    _apply_session_read_only,
    _reset_session_read_only,
    register_degen_ops_tools,
)
from app.ops_mcp import _pacific_window_start, _search_inventory_items, _text_matches_query


class FakeMcp:
    def __init__(self):
        self.tools = {}

    def tool(self, name=None, description=None):
        def decorator(func):
            tool_name = name or func.__name__
            self.tools[tool_name] = {"func": func, "description": description}
            return func

        return decorator


class FakeSession:
    pass


class FakeSqlSession:
    def __init__(self):
        self.statements = []

    def exec(self, statement):
        self.statements.append(str(statement))


def test_read_only_session_guard_uses_sqlite_query_only():
    session = FakeSqlSession()

    _apply_session_read_only(session, "sqlite:///data/test.db")
    _reset_session_read_only(session, "sqlite:///data/test.db")

    assert session.statements == ["PRAGMA query_only = ON", "PRAGMA query_only = OFF"]


def test_read_only_session_guard_uses_postgres_transaction_read_only():
    session = FakeSqlSession()

    _apply_session_read_only(session, "postgresql+psycopg://example/db")
    _reset_session_read_only(session, "postgresql+psycopg://example/db")

    assert session.statements == ["SET TRANSACTION READ ONLY"]


@pytest.mark.parametrize("url", ["postgresql://example/db", "postgres://example/db"])
def test_read_only_session_guard_recognizes_common_postgres_urls(url):
    session = FakeSqlSession()

    _apply_session_read_only(session, url)

    assert session.statements == ["SET TRANSACTION READ ONLY"]


def test_register_degen_ops_tools_exposes_bounded_read_only_tool_names():
    fake = FakeMcp()
    harness = DegenOpsMcpHarness(session_factory=lambda: FakeSession())

    register_degen_ops_tools(fake, harness=harness, scope="owner")

    assert sorted(fake.tools) == sorted(DEGEN_OPS_MCP_TOOL_NAMES)
    assert "run_sql" not in fake.tools
    assert "execute_sql" not in fake.tools
    assert all("read-only" in (tool["description"] or "").lower() for tool in fake.tools.values())
    assert set(TIKTOK_MCP_TOOL_NAMES).issubset(fake.tools)


def test_registered_history_day_parameters_have_pydantic_bounds():
    fake = FakeMcp()
    register_degen_ops_tools(
        fake,
        harness=DegenOpsMcpHarness(session_factory=lambda: FakeSession()),
        scope="owner",
    )

    tools_with_days = []
    for name, tool in fake.tools.items():
        hints = get_type_hints(tool["func"], include_extras=True)
        if "days" not in hints:
            continue
        tools_with_days.append(name)
        schema = TypeAdapter(hints["days"]).json_schema()
        assert schema["minimum"] == 1, name
        assert schema["maximum"] == 365, name

    assert "evaluate_inventory_buy" in tools_with_days
    assert "get_finance_snapshot" in tools_with_days


def test_mcp_context_caps_untrusted_history_days_before_querying(monkeypatch):
    observed = {}

    def fake_context(session, *, days):
        observed["days"] = days
        return {"range": {"days": days}}

    monkeypatch.setattr("app.ops_mcp.build_ops_agent_context", fake_context)
    harness = DegenOpsMcpHarness(session_factory=lambda: FakeSession())

    result = harness.get_context(days=10**10000)

    assert observed["days"] == 365
    assert result["range"]["days"] == 365


def test_degen_ops_mcp_launcher_imports_from_outside_repo(tmp_path):
    script = Path(__file__).resolve().parents[1] / "scripts" / "degen_ops_mcp.py"
    probe = f"import runpy; runpy.run_path({str(script)!r})"

    result = subprocess.run(
        [sys.executable, "-c", probe],
        cwd=tmp_path,
        text=True,
        capture_output=True,
        timeout=30,
    )

    assert result.returncode == 0, result.stderr
    assert result.stdout == ""


def test_register_degen_ops_tools_employee_scope_limits_sensitive_tools():
    fake = FakeMcp()
    harness = DegenOpsMcpHarness(session_factory=lambda: FakeSession())

    register_degen_ops_tools(fake, harness=harness, scope="employee")

    assert sorted(fake.tools) == sorted(DEGEN_OPS_SCOPE_TOOL_NAMES["employee"])
    assert "get_finance_snapshot" not in fake.tools
    assert "get_cash_snapshot" not in fake.tools
    assert "get_loan_and_payback_snapshot" not in fake.tools
    assert "evaluate_inventory_buy" not in fake.tools
    assert "get_tiktok_orders" not in fake.tools
    # Storewide revenue, top sellers, valuation, comps and web search are manager/admin only.
    for storewide_tool in (
        "get_web_search",
        "get_sales_summary",
        "get_tiktok_top_products",
        "get_shopify_top_products",
        "get_inventory_snapshot",
        "get_channel_velocity",
        "get_discord_sales_summary",
        "get_market_trend_lookup",
    ):
        assert storewide_tool not in fake.tools
    assert "get_price_lookup" in fake.tools


def test_manager_scope_includes_employee_ops_but_excludes_owner_cash_and_loan_tools():
    tools = set(DEGEN_OPS_SCOPE_TOOL_NAMES["manager"])

    assert set(DEGEN_OPS_SCOPE_TOOL_NAMES["employee"]).issubset(tools)
    assert set(TIKTOK_MCP_TOOL_NAMES).issubset(tools)
    assert "get_employee_clock_status" in tools
    assert "get_employee_ops_status" in tools
    assert "get_cash_snapshot" not in tools
    assert "get_loan_and_payback_snapshot" not in tools
    assert "evaluate_inventory_buy" not in tools


def test_role_scopes_are_hierarchical_for_employee_manager_owner():
    employee = set(DEGEN_OPS_SCOPE_TOOL_NAMES["employee"])
    manager = set(DEGEN_OPS_SCOPE_TOOL_NAMES["manager"])
    owner = set(DEGEN_OPS_SCOPE_TOOL_NAMES["owner"])

    assert employee.issubset(manager)
    assert manager.issubset(owner)
    assert "get_price_lookup" in employee
    assert {"get_market_trend_lookup", "get_sales_summary", "get_tiktok_top_products"}.issubset(manager)
    assert not {"get_market_trend_lookup", "get_sales_summary", "get_tiktok_top_products"} & employee


def test_register_degen_ops_tools_partner_scope_excludes_raw_cash_and_loan_tools():
    fake = FakeMcp()
    harness = DegenOpsMcpHarness(session_factory=lambda: FakeSession())

    register_degen_ops_tools(fake, harness=harness, scope="partner")

    assert sorted(fake.tools) == sorted(DEGEN_OPS_SCOPE_TOOL_NAMES["partner"])
    assert "get_finance_snapshot" in fake.tools
    assert "get_inventory_snapshot" in fake.tools
    assert "get_channel_velocity" in fake.tools
    assert "evaluate_inventory_buy" in fake.tools
    assert "generate_partner_update" in fake.tools
    assert "get_cash_snapshot" not in fake.tools
    assert "get_loan_and_payback_snapshot" not in fake.tools
    assert "get_tiktok_orders" not in fake.tools
    assert "get_web_search" in fake.tools


def test_register_degen_ops_tools_tiktok_scope_is_dedicated_read_only_agent():
    fake = FakeMcp()
    harness = DegenOpsMcpHarness(session_factory=lambda: FakeSession())

    register_degen_ops_tools(fake, harness=harness, scope="tiktok")

    assert sorted(fake.tools) == sorted(DEGEN_OPS_SCOPE_TOOL_NAMES["tiktok"])
    assert "get_ops_agent_manifest" in fake.tools
    assert set(TIKTOK_MCP_TOOL_NAMES).issubset(fake.tools)
    assert "get_finance_snapshot" not in fake.tools
    assert "get_cash_snapshot" not in fake.tools
    assert all("read-only" in (tool["description"] or "").lower() for tool in fake.tools.values())


def test_inventory_snapshot_redacts_cost_basis_outside_owner_scope(monkeypatch):
    context = {
        "inventory_snapshot": {
            "active_items": 4,
            "estimated_list_value": 1200.0,
            "cost_basis_total": 700.0,
            "evidence_url": "/inventory",
        }
    }
    harness = DegenOpsMcpHarness(session_factory=lambda: FakeSession())
    monkeypatch.setattr(harness, "get_context", lambda days=90: context)

    owner = harness.get_inventory_snapshot(audience_scope="owner")
    employee = harness.get_inventory_snapshot(audience_scope="employee")

    assert owner["inventory_snapshot"]["cost_basis_total"] == 700.0
    assert "cost_basis_total" not in employee["inventory_snapshot"]
    assert "cost_basis_total hidden outside owner scope" in employee["redactions"]


def test_register_degen_ops_tools_uses_env_scope(monkeypatch):
    monkeypatch.setenv("DEGEN_OPS_MCP_SCOPE", "employee")
    fake = FakeMcp()

    register_degen_ops_tools(fake, harness=DegenOpsMcpHarness(session_factory=lambda: FakeSession()))

    assert sorted(fake.tools) == sorted(DEGEN_OPS_SCOPE_TOOL_NAMES["employee"])


def test_missing_scope_defaults_to_employee(monkeypatch):
    monkeypatch.delenv("DEGEN_OPS_MCP_SCOPE", raising=False)
    fake = FakeMcp()

    register_degen_ops_tools(fake, harness=DegenOpsMcpHarness(session_factory=lambda: FakeSession()))

    assert _normalize_scope(None) == "employee"
    assert sorted(fake.tools) == sorted(DEGEN_OPS_SCOPE_TOOL_NAMES["employee"])
    assert "get_cash_snapshot" not in fake.tools


def test_register_degen_ops_tools_rejects_unknown_scope():
    fake = FakeMcp()

    with pytest.raises(ValueError, match="Unsupported Degen Ops MCP scope"):
        register_degen_ops_tools(fake, harness=DegenOpsMcpHarness(session_factory=lambda: FakeSession()), scope="adminish")


def test_mcp_manifest_reports_scope_tools_and_read_only_guardrails():
    fake = FakeMcp()
    register_degen_ops_tools(fake, harness=DegenOpsMcpHarness(session_factory=lambda: FakeSession()), scope="employee")

    manifest = fake.tools["get_ops_agent_manifest"]["func"]()

    assert manifest["scope"] == "employee"
    assert manifest["tools"] == DEGEN_OPS_SCOPE_TOOL_NAMES["employee"]
    assert manifest["read_only"] is True
    assert "No money movement" in manifest["guardrails"]


def test_tiktok_agent_manifest_lists_read_endpoints_and_blocks_writes():
    harness = DegenOpsMcpHarness(session_factory=lambda: FakeSession())

    manifest = harness.get_tiktok_agent_manifest()

    endpoint_ids = {endpoint["id"] for endpoint in manifest["tiktok_api_endpoints"]}
    assert "order_search" in endpoint_ids
    assert "product_create" in endpoint_ids
    assert manifest["read_only"] is True
    assert any(
        endpoint["id"] == "product_create"
        and endpoint["enabled"] is False
        and endpoint["approval_required"] is True
        for endpoint in manifest["tiktok_api_endpoints"]
    )
    assert "get_tiktok_orders" in manifest["tools"]


def test_tiktok_order_snapshot_uses_local_rows_without_raw_payloads():
    engine = create_engine("sqlite:///:memory:")
    SQLModel.metadata.create_all(engine)
    with Session(engine) as session:
        session.add(
            TikTokOrder(
                tiktok_order_id="tt-1",
                order_number="order-1",
                created_at=datetime.now(timezone.utc),
                updated_at=datetime.now(timezone.utc),
                customer_name="Buyer One",
                customer_email="buyer@example.com",
                total_price=110.0,
                subtotal_price=100.0,
                total_tax=10.0,
                financial_status="PAID",
                fulfillment_status="AWAITING_SHIPMENT",
                order_status="AWAITING_SHIPMENT",
                currency="USD",
                line_items_json='[{"product_name":"Pokemon Pack","quantity":2,"sale_price":50}]',
                raw_payload='{"secret":"do not leak"}',
            )
        )
        session.commit()

        harness = DegenOpsMcpHarness(session_factory=lambda: session)
        result = harness.get_tiktok_orders(days=30, limit=10)

    assert result["read_only"] is True
    assert result["summary"]["paid_orders"] == 1
    assert result["orders"][0]["tiktok_order_id"] == "tt-1"
    assert result["orders"][0]["customer_name"] == "Buyer One"
    assert "customer_email" not in result["orders"][0]
    assert "raw_payload" not in result["orders"][0]


def test_tiktok_product_snapshot_uses_local_rows_without_raw_payloads():
    engine = create_engine("sqlite:///:memory:")
    SQLModel.metadata.create_all(engine)
    with Session(engine) as session:
        session.add(
            TikTokProduct(
                tiktok_product_id="prod-1",
                title="Charizard Surprise Set",
                status="ACTIVATE",
                audit_status="APPROVED",
                category_id="cat-1",
                category_name="Trading Cards",
                main_image_url="https://example.com/image.jpg",
                skus_json='[{"sku_id":"sku-1","seller_sku":"DGN-1","price":25,"inventory":4}]',
                raw_payload='{"secret":"do not leak"}',
            )
        )
        session.commit()

        harness = DegenOpsMcpHarness(session_factory=lambda: session)
        result = harness.get_tiktok_products(limit=10, status="ACTIVATE")

    assert result["read_only"] is True
    assert result["summary"]["total"] == 1
    assert result["products"][0]["tiktok_product_id"] == "prod-1"
    assert result["products"][0]["sku_count"] == 1
    assert "raw_payload" not in result["products"][0]


def test_tiktok_product_sales_matches_query_and_counts_paid_recent_line_items():
    engine = create_engine("sqlite:///:memory:")
    SQLModel.metadata.create_all(engine)
    now = datetime.now(timezone.utc)
    with Session(engine) as session:
        session.add_all(
            [
                TikTokOrder(
                    tiktok_order_id="tt-151-a",
                    order_number="order-151-a",
                    created_at=now - timedelta(days=2),
                    updated_at=now - timedelta(days=2),
                    subtotal_price=40.0,
                    financial_status="paid",
                    line_items_summary_json=json.dumps(
                        [
                            {
                                "title": "Pokemon 151 Booster Pack",
                                "quantity": 3,
                                "unit_price": 8.0,
                                "sku_id": "sku-151",
                            },
                            {"title": "Obsidian Flames Pack", "quantity": 1, "unit_price": 6.0},
                        ]
                    ),
                ),
                TikTokOrder(
                    tiktok_order_id="tt-151-b",
                    order_number="order-151-b",
                    created_at=now - timedelta(days=5),
                    updated_at=now - timedelta(days=5),
                    subtotal_price=16.0,
                    financial_status="PAID",
                    line_items_summary_json=json.dumps(
                        [{"title": "Pokemon 151 Booster Packs", "quantity": 2, "unit_price": 8.0}]
                    ),
                ),
                TikTokOrder(
                    tiktok_order_id="tt-pending",
                    order_number="order-pending",
                    created_at=now - timedelta(days=1),
                    updated_at=now - timedelta(days=1),
                    subtotal_price=80.0,
                    financial_status="pending",
                    line_items_summary_json=json.dumps(
                        [{"title": "Pokemon 151 Booster Pack", "quantity": 10, "unit_price": 8.0}]
                    ),
                ),
                TikTokOrder(
                    tiktok_order_id="tt-old",
                    order_number="order-old",
                    created_at=now - timedelta(days=20),
                    updated_at=now - timedelta(days=20),
                    subtotal_price=8.0,
                    financial_status="paid",
                    line_items_summary_json=json.dumps(
                        [{"title": "Pokemon 151 Booster Pack", "quantity": 1, "unit_price": 8.0}]
                    ),
                ),
            ]
        )
        session.commit()

        harness = DegenOpsMcpHarness(session_factory=lambda: session)
        result = harness.get_tiktok_product_sales(product_query="151 packs", days=7)

    assert result["read_only"] is True
    assert result["summary"]["matched_quantity"] == 5
    assert result["summary"]["matched_order_count"] == 2
    assert result["summary"]["matched_revenue"] == 40.0
    assert result["matches"][0]["title"] == "Pokemon 151 Booster Pack"
    assert result["matches"][0]["quantity"] == 3
    assert result["range"]["days"] == 7
    assert result["evidence"][0]["source"] == "tiktok_orders.line_items"


def test_tiktok_product_sales_returns_candidates_when_no_match():
    engine = create_engine("sqlite:///:memory:")
    SQLModel.metadata.create_all(engine)
    now = datetime.now(timezone.utc)
    with Session(engine) as session:
        session.add(
            TikTokOrder(
                tiktok_order_id="tt-candidate",
                order_number="order-candidate",
                created_at=now - timedelta(days=1),
                updated_at=now - timedelta(days=1),
                subtotal_price=12.0,
                financial_status="paid",
                line_items_summary_json=json.dumps(
                    [{"title": "Pokemon 151 Booster Pack", "quantity": 1, "unit_price": 12.0}]
                ),
            )
        )
        session.commit()

        harness = DegenOpsMcpHarness(session_factory=lambda: session)
        result = harness.get_tiktok_product_sales(product_query="lorcana", days=7)

    assert result["summary"]["matched_quantity"] == 0
    assert result["data_gaps"] == ["No TikTok line items matched product_query='lorcana'."]
    assert result["candidates"][0]["title"] == "Pokemon 151 Booster Pack"


def test_tiktok_product_sales_does_not_match_short_query_terms_inside_numeric_ids():
    engine = create_engine("sqlite:///:memory:")
    SQLModel.metadata.create_all(engine)
    now = datetime.now(timezone.utc)
    with Session(engine) as session:
        session.add(
            TikTokOrder(
                tiktok_order_id="tt-false-positive",
                order_number="order-false-positive",
                created_at=now - timedelta(days=1),
                updated_at=now - timedelta(days=1),
                subtotal_price=2.0,
                financial_status="paid",
                line_items_summary_json=json.dumps(
                    [
                        {
                            "title": "Temporal Forces Booster Pack",
                            "quantity": 1,
                            "unit_price": 2.0,
                            "product_id": "1732438364215415112",
                            "sku_id": "1732438347754869064",
                        }
                    ]
                ),
            )
        )
        session.commit()

        harness = DegenOpsMcpHarness(session_factory=lambda: session)
        result = harness.get_tiktok_product_sales(product_query="151 packs", days=7)

    assert result["summary"]["matched_quantity"] == 0
    assert result["matches"] == []


def test_tiktok_top_products_returns_quantity_sorted_paid_line_items():
    engine = create_engine("sqlite:///:memory:")
    SQLModel.metadata.create_all(engine)
    now = datetime.now(timezone.utc)
    with Session(engine) as session:
        session.add_all(
            [
                TikTokOrder(
                    tiktok_order_id="tt-top-1",
                    order_number="order-top-1",
                    created_at=now - timedelta(days=1),
                    updated_at=now - timedelta(days=1),
                    subtotal_price=90.0,
                    financial_status="paid",
                    line_items_summary_json=json.dumps(
                        [
                            {"title": "Pokemon 151 Booster Pack", "quantity": 5, "unit_price": 10.0},
                            {"title": "One Piece Pack", "quantity": 2, "unit_price": 20.0},
                        ]
                    ),
                ),
                TikTokOrder(
                    tiktok_order_id="tt-top-2",
                    order_number="order-top-2",
                    created_at=now - timedelta(days=2),
                    updated_at=now - timedelta(days=2),
                    subtotal_price=30.0,
                    financial_status="paid",
                    line_items_summary_json=json.dumps(
                        [{"title": "Pokemon 151 Booster Pack", "quantity": 3, "unit_price": 10.0}]
                    ),
                ),
                TikTokOrder(
                    tiktok_order_id="tt-top-refund",
                    order_number="order-top-refund",
                    created_at=now - timedelta(days=2),
                    updated_at=now - timedelta(days=2),
                    subtotal_price=999.0,
                    financial_status="refunded",
                    line_items_summary_json=json.dumps(
                        [{"title": "Refunded Product", "quantity": 99, "unit_price": 99.0}]
                    ),
                ),
            ]
        )
        session.commit()

        harness = DegenOpsMcpHarness(session_factory=lambda: session)
        result = harness.get_tiktok_top_products(days=7, limit=5, sort_by="quantity")

    assert result["read_only"] is True
    assert result["summary"]["paid_orders_scanned"] == 2
    assert result["products"][0]["title"] == "Pokemon 151 Booster Pack"
    assert result["products"][0]["quantity"] == 8
    assert result["products"][0]["revenue"] == 80.0
    assert result["products"][0]["order_count"] == 2
    assert all(product["title"] != "Refunded Product" for product in result["products"])


def test_shopify_product_sales_matches_paid_line_items_by_keyword():
    engine = create_engine("sqlite:///:memory:")
    SQLModel.metadata.create_all(engine)
    now = datetime.now(timezone.utc)
    with Session(engine) as session:
        session.add_all(
            [
                ShopifyOrder(
                    shopify_order_id="shopify-1",
                    order_number="S1001",
                    created_at=now - timedelta(days=1),
                    updated_at=now - timedelta(days=1),
                    subtotal_price=60.0,
                    total_price=66.0,
                    financial_status="paid",
                    line_items_summary_json=json.dumps(
                        [{"title": "Pokemon 151 Booster Pack", "quantity": 3, "unit_price": 20.0, "sku": "151-PACK"}]
                    ),
                ),
                ShopifyOrder(
                    shopify_order_id="shopify-2",
                    order_number="S1002",
                    created_at=now - timedelta(days=2),
                    updated_at=now - timedelta(days=2),
                    subtotal_price=40.0,
                    total_price=44.0,
                    financial_status="paid",
                    line_items_summary_json=json.dumps(
                        [{"title": "Pokemon 151 Booster Pack", "quantity": 2, "unit_price": 20.0, "sku": "151-PACK"}]
                    ),
                ),
                ShopifyOrder(
                    shopify_order_id="shopify-unpaid",
                    order_number="S1003",
                    created_at=now - timedelta(days=1),
                    updated_at=now - timedelta(days=1),
                    subtotal_price=999.0,
                    total_price=999.0,
                    financial_status="pending",
                    line_items_summary_json=json.dumps(
                        [{"title": "Pokemon 151 Booster Pack", "quantity": 99, "unit_price": 99.0}]
                    ),
                ),
            ]
        )
        session.commit()

        harness = DegenOpsMcpHarness(session_factory=lambda: session)
        result = harness.get_shopify_product_sales(product_query="151 pack", days=7, limit=5)

    assert result["summary"]["matched_quantity"] == 5
    assert result["summary"]["matched_order_count"] == 2
    assert result["summary"]["matched_revenue"] == 100.0
    assert result["matches"][0]["title"] == "Pokemon 151 Booster Pack"
    assert result["read_only"] is True


@pytest.mark.parametrize(
    "raw_quantity",
    [0, "not-a-quantity", -2, 1.5],
    ids=["zero", "nonnumeric", "negative", "fractional"],
)
def test_shopify_product_sales_never_invents_quantity_for_zero_or_invalid_lines(
    raw_quantity,
):
    engine = create_engine("sqlite:///:memory:")
    SQLModel.metadata.create_all(engine)
    now = datetime.now(timezone.utc)
    with Session(engine) as session:
        session.add(
            ShopifyOrder(
                shopify_order_id=f"shopify-invalid-{raw_quantity}",
                order_number="S-invalid",
                created_at=now - timedelta(days=1),
                updated_at=now - timedelta(days=1),
                subtotal_price=10.0,
                total_price=10.0,
                financial_status="paid",
                line_items_summary_json=json.dumps(
                    [
                        {
                            "title": "Phantom Product",
                            "quantity": raw_quantity,
                            "unit_price": 10.0,
                        }
                    ]
                ),
            )
        )
        session.commit()

        harness = DegenOpsMcpHarness(session_factory=lambda: session)
        result = harness.get_shopify_product_sales(
            product_query="phantom",
            days=7,
            limit=5,
        )

    assert result["summary"]["matched_quantity"] == 0
    assert result["summary"]["matched_revenue"] == 0.0


def test_shopify_top_products_returns_revenue_sorted_paid_line_items():
    engine = create_engine("sqlite:///:memory:")
    SQLModel.metadata.create_all(engine)
    now = datetime.now(timezone.utc)
    with Session(engine) as session:
        session.add_all(
            [
                ShopifyOrder(
                    shopify_order_id="shopify-top-1",
                    order_number="S2001",
                    created_at=now - timedelta(days=1),
                    updated_at=now - timedelta(days=1),
                    subtotal_price=120.0,
                    total_price=130.0,
                    financial_status="paid",
                    line_items_summary_json=json.dumps(
                        [
                            {"title": "Pokemon 151 Booster Pack", "quantity": 4, "unit_price": 20.0},
                            {"title": "Premium Slab", "quantity": 1, "unit_price": 40.0},
                        ]
                    ),
                ),
                ShopifyOrder(
                    shopify_order_id="shopify-top-2",
                    order_number="S2002",
                    created_at=now - timedelta(days=2),
                    updated_at=now - timedelta(days=2),
                    subtotal_price=200.0,
                    total_price=210.0,
                    financial_status="paid",
                    line_items_summary_json=json.dumps(
                        [{"title": "Premium Slab", "quantity": 1, "unit_price": 200.0}]
                    ),
                ),
            ]
        )
        session.commit()

        harness = DegenOpsMcpHarness(session_factory=lambda: session)
        result = harness.get_shopify_top_products(days=7, limit=5, sort_by="revenue")

    assert result["products"][0]["title"] == "Premium Slab"
    assert result["products"][0]["revenue"] == 240.0
    assert result["products"][0]["quantity"] == 2
    assert result["products"][1]["title"] == "Pokemon 151 Booster Pack"


def test_sales_summary_combines_paid_tiktok_shopify_and_discord_sales():
    engine = create_engine("sqlite:///:memory:")
    SQLModel.metadata.create_all(engine)
    now = datetime.now(timezone.utc)
    with Session(engine) as session:
        session.add_all(
            [
                TikTokOrder(
                    tiktok_order_id="tt-sales-summary",
                    order_number="tt-sales-summary",
                    created_at=now - timedelta(days=1),
                    updated_at=now - timedelta(days=1),
                    subtotal_price=80.0,
                    total_price=88.0,
                    financial_status="paid",
                    line_items_summary_json=json.dumps(
                        [{"title": "Pokemon 151 Booster Pack", "quantity": 4, "unit_price": 20.0}]
                    ),
                ),
                ShopifyOrder(
                    shopify_order_id="shopify-sales-summary",
                    order_number="S3001",
                    created_at=now - timedelta(days=1),
                    updated_at=now - timedelta(days=1),
                    subtotal_price=100.0,
                    total_price=110.0,
                    financial_status="paid",
                    line_items_summary_json=json.dumps(
                        [{"title": "Premium Slab", "quantity": 1, "unit_price": 100.0}]
                    ),
                ),
                DiscordMessage(
                    discord_message_id="discord-sale-1",
                    channel_id="sales",
                    channel_name="store-sales",
                    author_id="42",
                    author_name="Jeff",
                    content="sell 40 cash",
                    created_at=now - timedelta(days=1),
                    parse_status="parsed",
                    entry_kind="sale",
                    money_in=40.0,
                    money_out=0.0,
                    category="Singles",
                ),
                DiscordMessage(
                    discord_message_id="discord-buy-1",
                    channel_id="buys",
                    channel_name="store-buys",
                    author_id="42",
                    author_name="Jeff",
                    content="buy 500 cash",
                    created_at=now - timedelta(days=1),
                    parse_status="parsed",
                    entry_kind="buy",
                    money_in=0.0,
                    money_out=500.0,
                    category="Inventory",
                ),
            ]
        )
        session.commit()

        harness = DegenOpsMcpHarness(session_factory=lambda: session)
        result = harness.get_sales_summary(days=7)

    assert result["summary"]["total_revenue"] == 220.0
    assert result["channels"] == [
        {"channel": "shopify", "orders": 1, "revenue": 100.0, "avg_order_value": 100.0},
        {"channel": "tiktok", "orders": 1, "revenue": 80.0, "avg_order_value": 80.0},
        {"channel": "discord", "orders": 1, "revenue": 40.0, "avg_order_value": 40.0},
    ]
    assert result["summary"]["top_channel_by_revenue"] == "shopify"
    assert result["read_only"] is True


def test_discord_sales_summary_filters_by_keyword_and_breaks_down_channels():
    engine = create_engine("sqlite:///:memory:")
    SQLModel.metadata.create_all(engine)
    now = datetime.now(timezone.utc)
    with Session(engine) as session:
        session.add_all(
            [
                DiscordMessage(
                    discord_message_id="discord-151-pack-1",
                    channel_id="show-1",
                    channel_name="collect-a-con-sales",
                    author_id="42",
                    author_name="Jeff",
                    content="sell Pokemon 151 booster packs 60 cash",
                    created_at=now - timedelta(days=1),
                    parse_status="parsed",
                    entry_kind="sale",
                    money_in=60.0,
                    money_out=0.0,
                    category="Sealed",
                    item_names_json=json.dumps(["Pokemon 151 Booster Packs"]),
                ),
                DiscordMessage(
                    discord_message_id="discord-151-pack-2",
                    channel_id="discord-store",
                    channel_name="discord-store-sales",
                    author_id="42",
                    author_name="Jeff",
                    content="151 pack bundle sell 40 venmo",
                    created_at=now - timedelta(days=2),
                    parse_status="parsed",
                    entry_kind="sale",
                    money_in=40.0,
                    money_out=0.0,
                    category="Sealed",
                    item_names_json=json.dumps(["Pokemon 151 Booster Pack Bundle"]),
                ),
                DiscordMessage(
                    discord_message_id="discord-slab",
                    channel_id="discord-store",
                    channel_name="discord-store-sales",
                    author_id="42",
                    author_name="Jeff",
                    content="sell slab 200",
                    created_at=now - timedelta(days=1),
                    parse_status="parsed",
                    entry_kind="sale",
                    money_in=200.0,
                    money_out=0.0,
                    category="Slabs",
                    item_names_json=json.dumps(["Premium Slab"]),
                ),
                DiscordMessage(
                    discord_message_id="discord-buy",
                    channel_id="discord-store",
                    channel_name="discord-store-sales",
                    author_id="42",
                    author_name="Jeff",
                    content="buy 151 packs 500",
                    created_at=now - timedelta(days=1),
                    parse_status="parsed",
                    entry_kind="buy",
                    money_in=0.0,
                    money_out=500.0,
                    category="Sealed",
                    item_names_json=json.dumps(["Pokemon 151 Booster Pack"]),
                ),
            ]
        )
        session.commit()

        harness = DegenOpsMcpHarness(session_factory=lambda: session)
        result = harness.get_discord_sales_summary(product_query="151 packs", days=7, audience_scope="owner")
        manager_result = harness.get_discord_sales_summary(product_query="151 packs", days=7, audience_scope="manager")
        default_result = harness.get_discord_sales_summary(product_query="151 packs", days=7)

    # Raw deal text can name customers, so it is owner-only; the default is the safe view.
    for redacted in (manager_result, default_result):
        assert redacted["summary"]["matched_sales"] == 2
        assert redacted["matches"]
        for match in redacted["matches"]:
            assert "content_preview" not in match
            assert "discord_message_id" not in match
    assert result["read_only"] is True
    assert result["summary"] == {
        "matched_sales": 2,
        "matched_revenue": 100.0,
        "avg_sale_value": 50.0,
        "top_channel_by_revenue": "collect-a-con-sales",
        "top_category_by_revenue": "Sealed",
    }
    assert result["channels"] == [
        {"channel": "collect-a-con-sales", "sales": 1, "revenue": 60.0, "avg_sale_value": 60.0},
        {"channel": "discord-store-sales", "sales": 1, "revenue": 40.0, "avg_sale_value": 40.0},
    ]
    assert result["categories"] == [
        {"category": "Sealed", "sales": 2, "revenue": 100.0, "avg_sale_value": 50.0}
    ]
    assert result["matches"][0]["discord_message_id"] == "discord-151-pack-1"
    assert result["evidence"][0]["source"] == "discord_financial_rows"


def test_employee_clock_status_returns_latest_running_entry_for_owner_scope_data():
    engine = create_engine("sqlite:///:memory:")
    SQLModel.metadata.create_all(engine)
    now = datetime.now(timezone.utc)
    with Session(engine) as session:
        user = User(
            username="alex",
            password_hash="hash",
            display_name="Alex",
            role="viewer",
            is_active=True,
        )
        session.add(user)
        session.commit()
        session.add(EmployeeProfile(user_id=user.id, clockify_user_id="clockify-alex"))
        session.add_all(
            [
                ClockifyTimeEntry(
                    clockify_entry_id="old-entry",
                    clockify_user_id="clockify-alex",
                    user_id=user.id,
                    description="Morning shift",
                    start_at=now - timedelta(hours=6),
                    end_at=now - timedelta(hours=2),
                    duration_seconds=4 * 3600,
                    is_running=False,
                ),
                ClockifyTimeEntry(
                    clockify_entry_id="running-entry",
                    clockify_user_id="clockify-alex",
                    user_id=user.id,
                    description="Afternoon shift",
                    start_at=now - timedelta(minutes=45),
                    end_at=None,
                    duration_seconds=0,
                    is_running=True,
                ),
            ]
        )
        session.commit()

        harness = DegenOpsMcpHarness(session_factory=lambda: session)
        result = harness.get_employee_clock_status(person_query="Alex", days=1)

    assert result["summary"]["matched_employee_count"] == 1
    assert result["employees"][0]["display_name"] == "Alex"
    assert result["employees"][0]["clock_status"] == "clocked_in"
    assert result["employees"][0]["latest_entry"]["description"] == "Afternoon shift"
    assert result["read_only"] is True


def test_employee_ops_status_summarizes_supply_buylist_and_timeoff_queues():
    engine = create_engine("sqlite:///:memory:")
    SQLModel.metadata.create_all(engine)
    now = datetime.now(timezone.utc)
    today = now.date()
    with Session(engine) as session:
        user = User(
            username="alex",
            password_hash="hash",
            display_name="Alex",
            role="viewer",
            is_active=True,
        )
        session.add(user)
        session.commit()
        session.add_all(
            [
                SupplyRequest(
                    submitted_by_user_id=user.id,
                    title="Top loaders",
                    description="Need more 35pt top loaders",
                    urgency="high",
                    status="submitted",
                    created_at=now - timedelta(hours=2),
                ),
                BuylistSubmission(
                    submitted_by_user_id=user.id,
                    customer_name="Walk-in seller",
                    status="submitted",
                    totals_json=json.dumps({"offer_total": 125.0}),
                    created_at=now - timedelta(hours=1),
                ),
                TimeOffRequest(
                    submitted_by_user_id=user.id,
                    start_date=today + timedelta(days=3),
                    end_date=today + timedelta(days=4),
                    status="approved",
                    reason="Family",
                    created_at=now - timedelta(days=1),
                ),
            ]
        )
        session.commit()

        harness = DegenOpsMcpHarness(session_factory=lambda: session)
        result = harness.get_employee_ops_status(person_query="Alex", days=7, limit=10)

    assert result["summary"]["person_query"] == "Alex"
    assert result["summary"]["supply_requests"] == {"submitted": 1}
    assert result["summary"]["buylist_submissions"] == {"submitted": 1}
    assert result["summary"]["time_off_requests"] == {"approved": 1}
    assert {row["kind"] for row in result["items"]} == {
        "supply_request",
        "buylist_submission",
        "time_off_request",
    }
    assert result["read_only"] is True


def test_ops_memory_respects_scope_and_active_filter():
    engine = create_engine("sqlite:///:memory:")
    SQLModel.metadata.create_all(engine)
    now = datetime.now(timezone.utc)
    with Session(engine) as session:
        session.add_all(
            [
                OpsBotMemory(
                    scope="public",
                    key="default_channel_question",
                    value="Ask whether top-products questions mean TikTok, Shopify, Discord, or all channels.",
                    tags_json=json.dumps(["preference"]),
                    created_at=now,
                ),
                OpsBotMemory(
                    scope="owner",
                    key="reserve_floor",
                    value="Owner cash reserve floor must be configured before safety verdicts.",
                    tags_json=json.dumps(["cash"]),
                    created_at=now,
                ),
                OpsBotMemory(
                    scope="employee",
                    key="stream_room_note",
                    value="Employees can ask for TikTok product sales but not owner cash.",
                    tags_json=json.dumps(["scope"]),
                    created_at=now,
                ),
                OpsBotMemory(
                    scope="public",
                    key="inactive",
                    value="Do not show this.",
                    is_active=False,
                    created_at=now,
                ),
            ]
        )
        session.commit()

        employee_result = DegenOpsMcpHarness(session_factory=lambda: session).get_ops_memory(
            query="",
            audience_scope="employee",
        )
        owner_result = DegenOpsMcpHarness(session_factory=lambda: session).get_ops_memory(
            query="reserve",
            audience_scope="owner",
        )

    assert [row["key"] for row in employee_result["memories"]] == [
        "stream_room_note",
        "default_channel_question",
    ]
    assert "reserve_floor" not in [row["key"] for row in employee_result["memories"]]
    assert owner_result["memories"][0]["key"] == "reserve_floor"
    assert owner_result["read_only"] is True


def test_ops_memory_proposal_is_read_only_and_does_not_write():
    engine = create_engine("sqlite:///:memory:")
    SQLModel.metadata.create_all(engine)
    with Session(engine) as session:
        harness = DegenOpsMcpHarness(session_factory=lambda: session)
        result = harness.propose_ops_memory(
            key="weekly_update_day",
            value="Partner update cadence is Monday morning.",
            scope="partner",
            tags=["partner-update"],
            proposed_by="Jeff",
        )
        rows = session.exec(select(OpsBotMemory)).all()

    assert rows == []
    assert result["proposal"]["key"] == "weekly_update_day"
    assert result["proposal"]["scope"] == "partner"
    assert result["requires_owner_approval"] is True
    assert result["read_only"] is True


def test_weekly_partner_update_draft_uses_read_only_business_snapshots(monkeypatch):
    harness = DegenOpsMcpHarness(session_factory=lambda: FakeSession())
    monkeypatch.setattr(
        harness,
        "get_finance_snapshot",
        lambda days=7: {
            "finance_statement": {
                "revenue": 10000.0,
                "operating_profit": 1500.0,
                "operating_expenses": 2500.0,
            },
            "read_only": True,
        },
    )
    monkeypatch.setattr(
        harness,
        "get_sales_summary",
        lambda days=7: {
            "summary": {"total_revenue": 2200.0, "total_orders": 30, "top_channel_by_revenue": "tiktok"},
            "channels": [{"channel": "tiktok", "revenue": 1200.0, "orders": 20}],
            "read_only": True,
        },
    )
    monkeypatch.setattr(
        harness,
        "get_inventory_snapshot",
        lambda: {"inventory_snapshot": {"active_items": 42, "estimated_list_value": 9000.0}, "read_only": True},
    )

    result = harness.generate_weekly_partner_update_draft(days=7, audience_scope="partner")

    assert result["read_only"] is True
    assert result["write_performed"] is False
    assert result["approval_required"] is True
    assert "Weekly Degen Ops Update" in result["draft"]
    assert "Revenue: $10,000" in result["draft"]
    assert "Top channel: tiktok" in result["draft"]
    assert result["evidence"][0]["source"] == "finance_snapshot"


def test_price_lookup_returns_inventory_price_history_and_recent_tiktok_sales():
    engine = create_engine("sqlite:///:memory:")
    SQLModel.metadata.create_all(engine)
    now = datetime.now(timezone.utc)
    with Session(engine) as session:
        item = InventoryItem(
            barcode="DGN-151001",
            item_type="sealed",
            game="Pokemon",
            card_name="Scarlet & Violet 151 Booster Pack",
            set_name="Scarlet & Violet 151",
            sealed_product_kind="booster_pack",
            quantity=12,
            auto_price=28.0,
            list_price=29.99,
            cost_basis=18.0,
            last_priced_at=now - timedelta(hours=2),
        )
        session.add(item)
        session.commit()
        session.add(
            PriceHistory(
                item_id=item.id,
                source="tcgtracking",
                market_price=28.0,
                low_price=25.0,
                high_price=32.0,
                fetched_at=now - timedelta(hours=2),
            )
        )
        session.add(
            TikTokOrder(
                tiktok_order_id="tt-151-price",
                order_number="order-151-price",
                created_at=now - timedelta(days=1),
                updated_at=now - timedelta(days=1),
                subtotal_price=59.98,
                financial_status="paid",
                line_items_summary_json=json.dumps(
                    [{"title": "Pokemon Scarlet & Violet 151 Booster Pack", "quantity": 2, "unit_price": 29.99}]
                ),
            )
        )
        session.commit()

        harness = DegenOpsMcpHarness(session_factory=lambda: session)
        result = harness.get_price_lookup(query="151 booster pack", days=7)

    assert result["read_only"] is True
    assert result["summary"]["recommended_price"] == 29.99
    assert result["inventory_matches"][0]["barcode"] == "DGN-151001"
    assert result["inventory_matches"][0]["effective_price"] == 29.99
    assert result["inventory_matches"][0]["latest_price_history"]["source"] == "tcgtracking"
    assert result["recent_tiktok_sales"]["summary"]["matched_quantity"] == 2
    assert result["evidence"][0]["source"] == "inventory_items"


def test_price_lookup_uses_cross_channel_recent_sales_when_inventory_missing():
    engine = create_engine("sqlite:///:memory:")
    SQLModel.metadata.create_all(engine)
    now = datetime.now(timezone.utc)
    with Session(engine) as session:
        session.add_all(
            [
                TikTokOrder(
                    tiktok_order_id="tt-151-price-cross",
                    order_number="order-151-price-cross",
                    created_at=now - timedelta(days=1),
                    updated_at=now - timedelta(days=1),
                    subtotal_price=30.0,
                    financial_status="paid",
                    line_items_summary_json=json.dumps(
                        [{"title": "Pokemon 151 Booster Pack", "quantity": 2, "unit_price": 15.0}]
                    ),
                ),
                ShopifyOrder(
                    shopify_order_id="shopify-151-price-cross",
                    order_number="S151",
                    created_at=now - timedelta(days=1),
                    updated_at=now - timedelta(days=1),
                    subtotal_price=40.0,
                    total_price=44.0,
                    financial_status="paid",
                    line_items_summary_json=json.dumps(
                        [{"title": "Pokemon 151 Booster Pack", "quantity": 2, "unit_price": 20.0}]
                    ),
                ),
                DiscordMessage(
                    discord_message_id="discord-151-price-cross",
                    channel_id="store-sales",
                    channel_name="discord-store-sales",
                    author_id="42",
                    author_name="Jeff",
                    content="sell Pokemon 151 booster packs 25 cash",
                    created_at=now - timedelta(days=1),
                    parse_status="parsed",
                    entry_kind="sale",
                    money_in=25.0,
                    money_out=0.0,
                    category="Sealed",
                    item_names_json=json.dumps(["Pokemon 151 Booster Pack"]),
                ),
            ]
        )
        session.commit()

        harness = DegenOpsMcpHarness(session_factory=lambda: session)
        result = harness.get_price_lookup(query="151 booster pack", days=7)

    # Discord deals are whole-deal totals, so only TikTok/Shopify units set the average.
    assert result["summary"]["recommended_price"] == 17.5
    assert result["summary"]["recommended_price_source"] == "recent_cross_channel_avg_sale_price"
    assert result["summary"]["recent_cross_channel_quantity"] == 4
    assert result["summary"]["recent_cross_channel_revenue"] == 70.0
    assert result["summary"]["discord_deal_count"] == 1
    assert result["summary"]["discord_deal_revenue"] == 25.0
    assert result["recent_channel_prices"] == [
        {"channel": "tiktok", "quantity": 2, "revenue": 30.0, "avg_sale_price": 15.0},
        {"channel": "shopify", "quantity": 2, "revenue": 40.0, "avg_sale_price": 20.0},
    ]


def test_price_lookup_reports_data_gap_when_no_price_sources_match():
    engine = create_engine("sqlite:///:memory:")
    SQLModel.metadata.create_all(engine)
    with Session(engine) as session:
        harness = DegenOpsMcpHarness(session_factory=lambda: session)
        result = harness.get_price_lookup(query="missing card", days=7)

    assert result["summary"]["recommended_price"] is None
    assert "No stored inventory price matched query='missing card'." in result["data_gaps"]
    assert "No recent TikTok sale price matched query='missing card'." in result["data_gaps"]


def test_market_trend_lookup_compares_recent_and_previous_tiktok_windows_with_price_history():
    engine = create_engine("sqlite:///:memory:")
    SQLModel.metadata.create_all(engine)
    now = datetime.now(timezone.utc)
    with Session(engine) as session:
        item = InventoryItem(
            barcode="DGN-151002",
            item_type="sealed",
            game="Pokemon",
            card_name="Scarlet & Violet 151 Booster Pack",
            set_name="Scarlet & Violet 151",
            quantity=4,
            auto_price=32.0,
            last_priced_at=now,
        )
        session.add(item)
        session.commit()
        session.add_all(
            [
                PriceHistory(
                    item_id=item.id,
                    source="tcgtracking",
                    market_price=24.0,
                    fetched_at=now - timedelta(days=14),
                ),
                PriceHistory(
                    item_id=item.id,
                    source="tcgtracking",
                    market_price=32.0,
                    fetched_at=now - timedelta(days=1),
                ),
                TikTokOrder(
                    tiktok_order_id="tt-current",
                    order_number="order-current",
                    created_at=now - timedelta(days=2),
                    updated_at=now - timedelta(days=2),
                    subtotal_price=64.0,
                    financial_status="paid",
                    line_items_summary_json=json.dumps(
                        [{"title": "Pokemon Scarlet & Violet 151 Booster Pack", "quantity": 2, "unit_price": 32.0}]
                    ),
                ),
                TikTokOrder(
                    tiktok_order_id="tt-previous",
                    order_number="order-previous",
                    created_at=now - timedelta(days=10),
                    updated_at=now - timedelta(days=10),
                    subtotal_price=48.0,
                    financial_status="paid",
                    line_items_summary_json=json.dumps(
                        [{"title": "Pokemon Scarlet & Violet 151 Booster Pack", "quantity": 2, "unit_price": 24.0}]
                    ),
                ),
            ]
        )
        session.commit()

        harness = DegenOpsMcpHarness(session_factory=lambda: session)
        result = harness.get_market_trend_lookup(query="151 booster pack", days=7)

    assert result["read_only"] is True
    assert result["summary"]["trend_direction"] == "up"
    assert result["tiktok_trend"]["current_window"]["avg_price"] == 32.0
    assert result["tiktok_trend"]["previous_window"]["avg_price"] == 24.0
    assert result["price_history_trend"]["direction"] == "up"
    assert result["price_history_trend"]["latest_market_price"] == 32.0


def test_market_trend_lookup_uses_cross_channel_sales_when_tiktok_is_not_enough():
    engine = create_engine("sqlite:///:memory:")
    SQLModel.metadata.create_all(engine)
    now = datetime.now(timezone.utc)
    with Session(engine) as session:
        session.add_all(
            [
                ShopifyOrder(
                    shopify_order_id="shopify-current-trend",
                    order_number="S-current",
                    created_at=now - timedelta(days=1),
                    updated_at=now - timedelta(days=1),
                    subtotal_price=60.0,
                    total_price=66.0,
                    financial_status="paid",
                    line_items_summary_json=json.dumps(
                        [{"title": "Pokemon 151 Booster Pack", "quantity": 2, "unit_price": 30.0}]
                    ),
                ),
                ShopifyOrder(
                    shopify_order_id="shopify-previous-trend",
                    order_number="S-previous",
                    created_at=now - timedelta(days=10),
                    updated_at=now - timedelta(days=10),
                    subtotal_price=40.0,
                    total_price=44.0,
                    financial_status="paid",
                    line_items_summary_json=json.dumps(
                        [{"title": "Pokemon 151 Booster Pack", "quantity": 2, "unit_price": 20.0}]
                    ),
                ),
                DiscordMessage(
                    discord_message_id="discord-current-trend",
                    channel_id="show-sales",
                    channel_name="show-sales",
                    author_id="42",
                    author_name="Jeff",
                    content="sell Pokemon 151 booster pack 35",
                    created_at=now - timedelta(days=2),
                    parse_status="parsed",
                    entry_kind="sale",
                    money_in=35.0,
                    money_out=0.0,
                    category="Sealed",
                    item_names_json=json.dumps(["Pokemon 151 Booster Pack"]),
                ),
                DiscordMessage(
                    discord_message_id="discord-previous-trend",
                    channel_id="show-sales",
                    channel_name="show-sales",
                    author_id="42",
                    author_name="Jeff",
                    content="sell Pokemon 151 booster pack 25",
                    created_at=now - timedelta(days=11),
                    parse_status="parsed",
                    entry_kind="sale",
                    money_in=25.0,
                    money_out=0.0,
                    category="Sealed",
                    item_names_json=json.dumps(["Pokemon 151 Booster Pack"]),
                ),
            ]
        )
        session.commit()

        harness = DegenOpsMcpHarness(session_factory=lambda: session)
        result = harness.get_market_trend_lookup(query="151 booster pack", days=7)

    assert result["summary"]["trend_direction"] == "up"
    assert result["summary"]["cross_channel_direction"] == "up"
    # Discord deal totals are reported beside the unit trend, never inside it.
    assert result["cross_channel_trend"]["current_window"]["quantity"] == 2
    assert result["cross_channel_trend"]["current_window"]["avg_price"] == 30.0
    assert result["cross_channel_trend"]["previous_window"]["avg_price"] == 20.0
    assert result["cross_channel_trend"]["channels"] == ["shopify"]
    assert result["cross_channel_trend"]["current_window"]["discord_deals"] == {"deal_count": 1, "deal_revenue": 35.0}
    assert "No recent TikTok comparison windows matched query='151 booster pack'." in result["data_gaps"]


def test_market_trend_lookup_reports_data_gap_without_comparison_points():
    engine = create_engine("sqlite:///:memory:")
    SQLModel.metadata.create_all(engine)
    with Session(engine) as session:
        harness = DegenOpsMcpHarness(session_factory=lambda: session)
        result = harness.get_market_trend_lookup(query="missing card", days=7)

    assert result["summary"]["trend_direction"] == "unknown"
    assert "No recent TikTok comparison windows matched query='missing card'." in result["data_gaps"]
    assert "No stored price-history trend matched query='missing card'." in result["data_gaps"]


def test_web_search_returns_cited_results_from_search_page():
    html = """
    <html><body>
      <a class="result__a" href="https://www.pricecharting.com/game/pokemon-scarlet-&-violet-151/booster-pack">
        Pokemon 151 Booster Pack Prices
      </a>
      <a class="result__snippet">Recent sold prices and market chart.</a>
    </body></html>
    """
    requests = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(200, text=html, request=request)

    harness = DegenOpsMcpHarness(
        session_factory=lambda: FakeSession(),
        web_client_factory=lambda: httpx.Client(transport=httpx.MockTransport(handler)),
    )

    result = harness.get_web_search(query="pokemon 151 booster pack price", limit=3)

    assert result["summary"] == {
        "query": "pokemon 151 booster pack price",
        "result_count": 1,
        "provider": "duckduckgo_html",
    }
    assert result["results"][0]["title"] == "Pokemon 151 Booster Pack Prices"
    assert result["results"][0]["url"].startswith("https://www.pricecharting.com/")
    assert result["results"][0]["snippet"] == "Recent sold prices and market chart."
    assert result["evidence"] == [
        {
            "source": "web_search",
            "provider": "duckduckgo_html",
            "url": result["search_url"],
            "detail": "Search results only; no page content was fetched.",
        }
    ]
    assert result["read_only"] is True
    assert requests[0].url.params["q"] == "pokemon 151 booster pack price"


def test_mcp_harness_evaluate_inventory_buy_uses_context_and_returns_evidence(monkeypatch):
    context = {
        "finance_statement": {
            "revenue": 18000.0,
            "operating_profit": 2400.0,
            "operating_expenses": 1200.0,
            "inventory_spend": 6200.0,
            "avg_daily_profit": 240.0,
            "revenue_display": "$18,000",
            "operating_profit_display": "$2,400",
            "operating_expenses_display": "$1,200",
            "inventory_spend_display": "$6,200",
        },
        "cash_snapshot": {
            "available": True,
            "complete": True,
            "fresh": True,
            "as_of": "2026-06-27T12:00:00+00:00",
            "latest_known_cash": 12000.0,
            "accounts": [],
        },
        "inventory_snapshot": {"active_items": 10, "estimated_list_value": 5000.0},
        "channel_velocity": [
            {
                "channel": "TikTok",
                "matched_category": "Pokemon sealed",
                "units_per_week": 20.0,
                "revenue_per_week": 1500.0,
                "avg_price": 75.0,
                "confidence": "high",
                "evidence_url": "/tiktok/analytics/api/products?days=90",
            }
        ],
        "loan_snapshot": {"observed_loan_proceeds": 0.0, "observed_paybacks": 1000.0},
        "range": {"days": 90},
    }
    harness = DegenOpsMcpHarness(session_factory=lambda: FakeSession())
    monkeypatch.setattr(harness, "get_context", lambda days=90: context)
    monkeypatch.setenv("DEGEN_OPS_MIN_CASH_RESERVE_USD", "6000")

    result = harness.evaluate_inventory_buy(
        {
            "lot_name": "Pokemon sealed",
            "purchase_cost": 2000.0,
            "expected_revenue": 3600.0,
            "unit_count": 40,
            "cash_on_hand": 12000.0,
            "minimum_cash_reserve": 6000.0,
            "target_payback_weeks": 4,
            "categories": ["Pokemon sealed"],
        }
    )

    assert result["verdict"] == "safe"
    assert result["evidence"]
    assert result["read_only_guardrails"][0] == "No money movement"


def test_mcp_harness_partner_evaluate_redacts_owner_cash_and_loan_details(monkeypatch):
    context = {
        "finance_statement": {
            "revenue": 18000.0,
            "operating_profit": 2400.0,
            "operating_expenses": 1200.0,
            "inventory_spend": 6200.0,
            "avg_daily_profit": 240.0,
            "revenue_display": "$18,000",
            "operating_profit_display": "$2,400",
            "operating_expenses_display": "$1,200",
            "inventory_spend_display": "$6,200",
        },
        "cash_snapshot": {
            "available": True,
            "complete": True,
            "fresh": True,
            "as_of": "2026-06-27T12:00:00+00:00",
            "latest_known_cash": 7000.0,
            "accounts": [],
        },
        "inventory_snapshot": {"active_items": 10, "estimated_list_value": 5000.0},
        "channel_velocity": [
            {
                "channel": "TikTok",
                "matched_category": "Pokemon sealed",
                "units_per_week": 20.0,
                "revenue_per_week": 1500.0,
                "avg_price": 75.0,
                "confidence": "high",
                "evidence_url": "/tiktok/analytics/api/products?days=90",
            }
        ],
        "loan_snapshot": {"observed_loan_proceeds": 5000.0, "observed_paybacks": 1000.0},
        "range": {"days": 90},
    }
    harness = DegenOpsMcpHarness(session_factory=lambda: FakeSession())
    monkeypatch.setattr(harness, "get_context", lambda days=90: context)
    monkeypatch.setenv("DEGEN_OPS_MIN_CASH_RESERVE_USD", "6000")

    result = harness.evaluate_inventory_buy(
        {
            "lot_name": "Pokemon sealed",
            "purchase_cost": 2000.0,
            "expected_revenue": 3600.0,
            "unit_count": 40,
            "minimum_cash_reserve": 6000.0,
            "target_payback_weeks": 4,
            "categories": ["Pokemon sealed"],
        },
        audience_scope="partner",
    )

    assert result["read_only"] is True
    assert result["cash_flow"]["cash_safety"] == "below_minimum_reserve"
    assert "cash_on_hand" not in result["cash_flow"]
    assert "post_buy_cash" not in result["cash_flow"]
    assert "reserve_gap" not in result["cash_flow"]
    assert "Cash after buy" not in result["partner_update"]
    assert "owner-scope only" in result["partner_update"]
    assert "Observed loan proceeds" not in str(result["evidence"])
    assert "owner loan/payback totals are owner-scope only" in str(result["evidence"])
    assert result["owner_scope_required_for"] == ["get_cash_snapshot", "get_loan_and_payback_snapshot"]


def _reserve_floor_context(*, cash_on_hand=12000.0):
    return {
        "finance_statement": {
            "revenue": 18000.0,
            "operating_profit": 2400.0,
            "operating_expenses": 1200.0,
            "inventory_spend": 6200.0,
            "avg_daily_profit": 240.0,
        },
        "cash_snapshot": {
            "available": True,
            "complete": True,
            "fresh": True,
            "as_of": "2026-06-27T12:00:00+00:00",
            "latest_known_cash": cash_on_hand,
            "accounts": [],
        },
        "inventory_snapshot": {"active_items": 10, "estimated_list_value": 5000.0},
        "channel_velocity": [
            {
                "channel": "TikTok",
                "matched_category": "Pokemon sealed",
                "units_per_week": 20.0,
                "revenue_per_week": 1500.0,
                "avg_price": 75.0,
                "confidence": "high",
                "evidence_url": "/tiktok/analytics/api/products?days=90",
            }
        ],
        "loan_snapshot": {},
        "range": {"days": 90},
    }


def _reserve_floor_scenario(**overrides):
    scenario = {
        "lot_name": "Pokemon sealed",
        "purchase_cost": 2000.0,
        "expected_revenue": 3600.0,
        "unit_count": 40,
        "target_payback_weeks": 4,
        "categories": ["Pokemon sealed"],
    }
    scenario.update(overrides)
    return scenario


def _reserve_floor_harness(monkeypatch, *, cash_on_hand=12000.0):
    harness = DegenOpsMcpHarness(session_factory=lambda: FakeSession())
    context = _reserve_floor_context(cash_on_hand=cash_on_hand)
    monkeypatch.setattr(harness, "get_context", lambda days=90: context)
    return harness


def test_mcp_harness_env_reserve_floor_overrides_caller_value_with_warning(monkeypatch):
    monkeypatch.setenv("DEGEN_OPS_MIN_CASH_RESERVE_USD", "6000")
    harness = _reserve_floor_harness(monkeypatch)

    result = harness.evaluate_inventory_buy(_reserve_floor_scenario(minimum_cash_reserve=100.0))

    assert result["reserve_floor"] == {
        "configured": True,
        "source": "DEGEN_OPS_MIN_CASH_RESERVE_USD",
        "amount": 6000.0,
    }
    assert result["cash_flow"]["minimum_cash_reserve"] == 6000.0
    assert result["cash_flow"]["reserve_gap"] == 4000.0
    assert result["cash_flow"]["reserve_floor_configured"] is True
    assert result["verdict"] == "safe"
    assert any("caller-supplied minimum_cash_reserve was ignored" in warning.lower() for warning in result["input_warnings"])
    assert any("environment policy" in warning.lower() for warning in result["input_warnings"])


def test_mcp_harness_ignores_caller_reserve_when_env_is_missing(monkeypatch):
    monkeypatch.delenv("DEGEN_OPS_MIN_CASH_RESERVE_USD", raising=False)
    harness = _reserve_floor_harness(monkeypatch)

    result = harness.evaluate_inventory_buy(_reserve_floor_scenario(minimum_cash_reserve=100.0))

    assert result["reserve_floor"]["configured"] is False
    assert result["reserve_floor"]["amount"] is None
    assert result["cash_flow"]["minimum_cash_reserve"] is None
    assert result["cash_flow"]["reserve_gap"] is None
    assert result["cash_flow"]["reserve_floor_configured"] is False
    assert result["payback_plan"]["weeks"][0]["below_reserve"] is None
    assert result["risk_flags"] == ["Reserve floor is not configured"]
    assert result["verdict"] == "risky"
    assert "reserve safety was not assessed" in result["partner_update"].lower()
    assert "reserve gap:" not in result["partner_update"].lower()
    assert result["input_warnings"]


def test_mcp_harness_uses_snapshot_cash_and_warns_when_caller_supplies_cash(monkeypatch):
    monkeypatch.setenv("DEGEN_OPS_MIN_CASH_RESERVE_USD", "6000")
    harness = _reserve_floor_harness(monkeypatch, cash_on_hand=7000.0)

    result = harness.evaluate_inventory_buy(_reserve_floor_scenario(cash_on_hand=1_000_000.0))

    assert result["cash_flow"]["cash_on_hand"] == 7000.0
    assert result["cash_flow"]["post_buy_cash"] == 5000.0
    assert result["cash_flow"]["reserve_gap"] == -1000.0
    assert result["verdict"] == "risky"
    assert "Post-buy cash falls below the minimum reserve" in result["risk_flags"]
    assert any("caller-supplied cash_on_hand was ignored" in warning.lower() for warning in result["input_warnings"])
    assert any("cash snapshot" in warning.lower() for warning in result["input_warnings"])


@pytest.mark.parametrize(
    "cash_snapshot",
    [
        None,
        {
            "available": False,
            "complete": False,
            "fresh": False,
            "as_of": None,
            "latest_known_cash": None,
        },
        {
            "available": True,
            "complete": False,
            "fresh": True,
            "as_of": "2026-06-27T12:00:00+00:00",
            "latest_known_cash": 7000.0,
        },
        {
            "available": True,
            "complete": True,
            "fresh": False,
            "as_of": "2026-05-01T12:00:00+00:00",
            "latest_known_cash": 7000.0,
        },
    ],
    ids=["missing", "unavailable", "incomplete", "stale"],
)
def test_mcp_harness_untrustworthy_cash_is_unassessed_and_never_defaults_to_zero(
    monkeypatch,
    cash_snapshot,
):
    monkeypatch.setenv("DEGEN_OPS_MIN_CASH_RESERVE_USD", "6000")
    harness = DegenOpsMcpHarness(session_factory=lambda: FakeSession())
    context = _reserve_floor_context(cash_on_hand=7000.0)
    if cash_snapshot is None:
        context.pop("cash_snapshot")
    else:
        context["cash_snapshot"] = cash_snapshot
    monkeypatch.setattr(harness, "get_context", lambda days=90: context)

    result = harness.evaluate_inventory_buy(_reserve_floor_scenario())

    assert result["verdict"] != "safe"
    assert result["cash_flow"]["cash_snapshot_available"] is False
    assert result["cash_flow"]["cash_on_hand"] is None
    assert result["cash_flow"]["post_buy_cash"] is None
    assert result["cash_flow"]["reserve_gap"] is None
    assert all(week["ending_cash"] is None for week in result["payback_plan"]["weeks"])
    assert all(week["below_reserve"] is None for week in result["payback_plan"]["weeks"])
    assert any("cash" in flag.lower() and "unavailable" in flag.lower() for flag in result["risk_flags"])
    assert "Cash after buy: $" not in result["partner_update"]
    assert "cash data is unavailable or incomplete" in result["partner_update"].lower()
    json.dumps(result, allow_nan=False)


def test_mcp_generate_partner_update_preserves_caller_cash_warning(monkeypatch):
    monkeypatch.setenv("DEGEN_OPS_MIN_CASH_RESERVE_USD", "6000")
    harness = _reserve_floor_harness(monkeypatch, cash_on_hand=7000.0)

    result = harness.generate_partner_update(
        _reserve_floor_scenario(cash_on_hand=1_000_000.0),
        audience_scope="partner",
    )

    assert any("caller-supplied cash_on_hand was ignored" in warning.lower() for warning in result["input_warnings"])


@pytest.mark.parametrize(
    "env_value",
    [None, "", "not-a-number", "0", "-1", "NaN", "Infinity", "-Infinity", "1e308", "1e309"],
)
def test_mcp_harness_invalid_env_reserve_values_are_unconfigured_and_json_safe(monkeypatch, env_value):
    if env_value is None:
        monkeypatch.delenv("DEGEN_OPS_MIN_CASH_RESERVE_USD", raising=False)
    else:
        monkeypatch.setenv("DEGEN_OPS_MIN_CASH_RESERVE_USD", env_value)
    harness = _reserve_floor_harness(monkeypatch)

    result = harness.evaluate_inventory_buy(_reserve_floor_scenario())

    assert result["reserve_floor"]["configured"] is False
    assert result["reserve_floor"]["amount"] is None
    assert result["cash_flow"]["minimum_cash_reserve"] is None
    assert result["cash_flow"]["reserve_gap"] is None
    assert result["cash_flow"]["reserve_floor_configured"] is False
    assert result["payback_plan"]["weeks"][0]["below_reserve"] is None
    assert "Reserve floor is not configured" in result["risk_flags"]
    json.dumps(result, allow_nan=False)


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (1e308, 1_000_000_000.0),
        (-1e308, -1_000_000_000.0),
        (10**10000, 1_000_000_000.0),
        (-(10**10000), -1_000_000_000.0),
    ],
    ids=["large-float", "negative-large-float", "huge-int", "negative-huge-int"],
)
def test_mcp_money_parser_bounds_extreme_finite_values(value, expected):
    assert _money(value) == expected


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("1e309", 1_000_000_000.0),
        ("-1e309", -1_000_000_000.0),
        ("Infinity", 0.0),
        ("-Infinity", 0.0),
        ("NaN", 0.0),
        (float("inf"), 0.0),
        (float("nan"), 0.0),
        (True, 0.0),
        (False, 0.0),
        ("not-a-number", 0.0),
    ],
    ids=[
        "positive-overflowing-numeric-string",
        "negative-overflowing-numeric-string",
        "positive-infinity-token",
        "negative-infinity-token",
        "nan-token",
        "infinite-float",
        "nan-float",
        "true-is-not-money",
        "false-is-not-money",
        "unparseable",
    ],
)
def test_mcp_money_parser_distinguishes_overflowing_finite_strings_from_nonfinite_values(value, expected):
    assert _money(value) == expected


def test_mcp_partner_output_removes_configured_reserve_metadata_and_exact_values(monkeypatch):
    monkeypatch.setenv("DEGEN_OPS_MIN_CASH_RESERVE_USD", "6543.21")
    harness = _reserve_floor_harness(monkeypatch, cash_on_hand=7000.0)

    result = harness.evaluate_inventory_buy(
        _reserve_floor_scenario(minimum_cash_reserve=123.45),
        audience_scope="partner",
    )
    serialized = json.dumps(result, allow_nan=False)

    assert "reserve_floor" not in result
    assert result["cash_flow"]["cash_safety"] == "below_minimum_reserve"
    assert "DEGEN_OPS_MIN_CASH_RESERVE_USD" not in serialized
    assert "6543.21" not in serialized
    assert "$6,543" not in serialized
    assert "123.45" not in serialized
    assert "$123" not in serialized


def test_mcp_partner_output_marks_missing_reserve_as_not_assessed(monkeypatch):
    monkeypatch.delenv("DEGEN_OPS_MIN_CASH_RESERVE_USD", raising=False)
    harness = _reserve_floor_harness(monkeypatch, cash_on_hand=7000.0)

    result = harness.evaluate_inventory_buy(
        _reserve_floor_scenario(minimum_cash_reserve=123.45),
        audience_scope="partner",
    )
    serialized = json.dumps(result, allow_nan=False)

    assert "reserve_floor" not in result
    assert result["cash_flow"]["cash_safety"] == "not_assessed"
    assert "reserve safety was not assessed" in result["cash_flow"]["cash_safety_summary"].lower()
    assert "reserve safety was not assessed" in result["partner_update"].lower()
    assert "123.45" not in serialized
    assert "$123" not in serialized


def test_mcp_generate_partner_update_preserves_caller_reserve_warning(monkeypatch):
    monkeypatch.setenv("DEGEN_OPS_MIN_CASH_RESERVE_USD", "6000")
    harness = _reserve_floor_harness(monkeypatch)

    result = harness.generate_partner_update(
        _reserve_floor_scenario(minimum_cash_reserve=100.0),
        audience_scope="partner",
    )

    assert any("caller-supplied minimum_cash_reserve was ignored" in warning.lower() for warning in result["input_warnings"])


def test_mcp_harness_generate_partner_update_uses_evaluate_result(monkeypatch):
    harness = DegenOpsMcpHarness(session_factory=lambda: FakeSession())
    monkeypatch.setattr(
        harness,
        "evaluate_inventory_buy",
        lambda scenario, days=90, audience_scope="owner": {
            "partner_update": "Weekly business update\nBuy decision: SAFE.",
            "evidence": [{"source": "finance_statement"}],
        },
    )

    result = harness.generate_partner_update({"lot_name": "Test"})

    assert result["partner_update"].startswith("Weekly business update")
    assert result["evidence"][0]["source"] == "finance_statement"


def test_query_matching_handles_plurals_and_shorthand():
    assert _text_matches_query("booster boxes", "Pokemon 151 Booster Box")
    assert _text_matches_query("151 etb", "Pokemon Scarlet & Violet 151 Elite Trainer Box")
    assert _text_matches_query("151 ETB", "151 ETB (sealed)")
    assert _text_matches_query("charizard 151", "Charizard ex", "Scarlet & Violet 151")
    assert not _text_matches_query("booster boxes", "Pokemon 151 Booster Bundle")
    # Words that only look plural keep their spelling.
    assert _text_matches_query("series", "Base Set Series Binder")


def test_pacific_window_start_uses_shop_calendar_days():
    # 7:30 UTC on Dec 10 is still Dec 9 in San Jose (PST, UTC-8).
    now = datetime(2026, 12, 10, 7, 30, tzinfo=timezone.utc)

    assert _pacific_window_start(1, now=now) == datetime(2026, 12, 9, 8, 0, tzinfo=timezone.utc)
    assert _pacific_window_start(7, now=now) == datetime(2026, 12, 3, 8, 0, tzinfo=timezone.utc)
    assert _pacific_window_start(0, now=now) == _pacific_window_start(1, now=now)


def test_tiktok_top_products_counts_completed_orders_with_blank_financial_status():
    engine = create_engine("sqlite:///:memory:")
    SQLModel.metadata.create_all(engine)
    now = datetime.now(timezone.utc)
    with Session(engine) as session:
        session.add_all(
            [
                TikTokOrder(
                    tiktok_order_id="tt-completed-blank-fin",
                    order_number="order-completed-blank-fin",
                    created_at=now - timedelta(hours=1),
                    updated_at=now - timedelta(hours=1),
                    subtotal_price=40.0,
                    financial_status="",
                    order_status="COMPLETED",
                    line_items_summary_json=json.dumps(
                        [{"title": "Pokemon 151 Booster Pack", "quantity": 4, "unit_price": 10.0}]
                    ),
                ),
                TikTokOrder(
                    tiktok_order_id="tt-cancelled-blank-fin",
                    order_number="order-cancelled-blank-fin",
                    created_at=now - timedelta(hours=1),
                    updated_at=now - timedelta(hours=1),
                    subtotal_price=500.0,
                    financial_status="",
                    order_status="CANCELLED",
                    line_items_summary_json=json.dumps(
                        [{"title": "Cancelled Product", "quantity": 50, "unit_price": 10.0}]
                    ),
                ),
            ]
        )
        session.commit()

        harness = DegenOpsMcpHarness(session_factory=lambda: session)
        # A 7-day window keeps this test independent of the Pacific clock
        # (an order from an hour ago can be "yesterday" just after midnight).
        top = harness.get_tiktok_top_products(days=7, limit=5, sort_by="quantity")
        sales = harness.get_tiktok_product_sales(product_query="151 booster pack", days=7)

    # Top sellers and product sales follow the same TikTok paid rule (either status field).
    assert [product["title"] for product in top["products"]] == ["Pokemon 151 Booster Pack"]
    assert top["products"][0]["quantity"] == 4
    assert sales["summary"]["matched_quantity"] == 4


def test_price_lookup_finds_older_stock_by_barcode_beyond_recent_rows():
    engine = create_engine("sqlite:///:memory:")
    SQLModel.metadata.create_all(engine)
    now = datetime.now(timezone.utc)
    with Session(engine) as session:
        session.add(
            InventoryItem(
                barcode="DGN-OLD-0001",
                item_type="single",
                game="Pokemon",
                card_name="Umbreon VMAX Alternate Art",
                set_name="Evolving Skies",
                quantity=1,
                list_price=1450.0,
                location="Case 3",
                created_at=now - timedelta(days=400),
                updated_at=now - timedelta(days=400),
            )
        )
        session.add_all(
            [
                InventoryItem(
                    barcode=f"DGN-NEW-{index:04d}",
                    item_type="sealed",
                    game="Pokemon",
                    card_name="Pokemon 151 Booster Pack",
                    quantity=1,
                    list_price=6.0,
                    created_at=now - timedelta(minutes=index),
                    updated_at=now - timedelta(minutes=index),
                )
                for index in range(520)
            ]
        )
        session.commit()

        harness = DegenOpsMcpHarness(session_factory=lambda: session)
        by_barcode = harness.get_price_lookup(query="DGN-OLD-0001", audience_scope="employee")
        by_name = harness.get_price_lookup(query="umbreon vmax", audience_scope="employee")

    for result in (by_barcode, by_name):
        assert result["summary"]["inventory_match_count"] == 1
        assert result["inventory_matches"][0]["barcode"] == "DGN-OLD-0001"
        assert result["inventory_matches"][0]["effective_price"] == 1450.0
        assert result["inventory_matches"][0]["location"] == "Case 3"


def test_employee_price_lookup_shows_only_sellable_stock_without_comps_or_cost():
    engine = create_engine("sqlite:///:memory:")
    SQLModel.metadata.create_all(engine)
    now = datetime.now(timezone.utc)
    with Session(engine) as session:
        in_stock = InventoryItem(
            barcode="DGN-ETB-1",
            item_type="sealed",
            game="Pokemon",
            card_name="Scarlet & Violet 151 Elite Trainer Box",
            quantity=3,
            list_price=89.99,
            cost_basis=55.0,
            location="Shelf B",
            status="in_stock",
            updated_at=now - timedelta(days=3),
        )
        sold = InventoryItem(
            barcode="DGN-ETB-2",
            item_type="sealed",
            game="Pokemon",
            card_name="Scarlet & Violet 151 Elite Trainer Box",
            quantity=0,
            list_price=79.99,
            status="sold",
            updated_at=now - timedelta(hours=1),
        )
        session.add_all([in_stock, sold])
        session.commit()
        session.add(PriceHistory(item_id=in_stock.id, source="tcgtracking", market_price=70.0, fetched_at=now))
        session.add(
            TikTokOrder(
                tiktok_order_id="tt-etb",
                order_number="order-etb",
                created_at=now - timedelta(hours=2),
                updated_at=now - timedelta(hours=2),
                subtotal_price=60.0,
                financial_status="paid",
                line_items_summary_json=json.dumps(
                    [{"title": "Pokemon 151 Elite Trainer Box", "quantity": 1, "unit_price": 60.0}]
                ),
            )
        )
        session.commit()

        harness = DegenOpsMcpHarness(session_factory=lambda: session)
        employee = harness.get_price_lookup(query="151 etb", audience_scope="employee")
        manager = harness.get_price_lookup(query="151 etb", audience_scope="manager")

    assert [row["barcode"] for row in employee["inventory_matches"]] == ["DGN-ETB-1"]
    row = employee["inventory_matches"][0]
    assert row["effective_price"] == 89.99
    assert row["effective_price_source"] == "list_price"
    assert row["location"] == "Shelf B"
    assert "cost_basis" not in row
    # One price to quote: the sticker. The automatic (market) price stays with managers.
    assert "list_price" not in row and "auto_price" not in row
    assert "latest_price_history" not in row
    assert "recent_tiktok_sales" not in employee
    assert "recent_channel_prices" not in employee
    assert "recommended_price" not in employee["summary"]
    # Managers keep comps; sellable stock still sorts ahead of sold rows.
    assert [row["barcode"] for row in manager["inventory_matches"]] == ["DGN-ETB-1", "DGN-ETB-2"]
    assert manager["inventory_matches"][0]["latest_price_history"]["market_price"] == 70.0
    assert "cost_basis" not in manager["inventory_matches"][0]


def test_inventory_search_matches_whole_words_and_exact_ids_only():
    engine = create_engine("sqlite:///:memory:")
    SQLModel.metadata.create_all(engine)
    now = datetime.now(timezone.utc)

    def item(barcode, **fields):
        return InventoryItem(barcode=barcode, quantity=1, status="in_stock", list_price=10.0,
                             updated_at=now, **fields)

    with Session(engine) as session:
        session.add_all([
            item("DGN-000201", item_type="slab", game="Pokemon", card_name="Charizard",
                 grading_company="PSA", grade="9", card_number="010/180", cert_number="81234510"),
            item("DGN-000202", item_type="slab", game="Pokemon", card_name="Charizard",
                 grading_company="PSA", grade="10", cert_number="99887766"),
            item("DGN-000151", item_type="sealed", game="Baseball", card_name="Topps Chrome Hobby Box"),
            item("DGN-000300", item_type="sealed", game="Pokemon", card_name="Scarlet & Violet\u2014151 Booster Box",
                 set_name=None, sealed_product_kind="booster_box"),
            item("DGN-000400", item_type="single", game="Pokemon", card_name="Pikachu",
                 set_name="Celebrations", card_number="025/025"),
            item("DGN-000500", item_type="sealed", game="Pokémon", card_name="Pokémon Center Elite Trainer Box"),
        ])
        session.commit()

        def found(query):
            return sorted(row.barcode for row in _search_inventory_items(session, query, limit=20))

        # "10" is the grade, not part of the PSA 9's cert number.
        assert found("psa 10 charizard") == ["DGN-000202"]
        # "bb" means booster box; it is not the "bb" inside "Hobby".
        assert found("bb") == ["DGN-000300"]
        # "151" is the set, not the end of a barcode.
        assert found("151") == ["DGN-000300"]
        assert found("booster boxes") == ["DGN-000300"]
        # Card numbers match without leading zeros; partial words still match.
        assert found("pikachu 25") == ["DGN-000400"]
        assert found("chariz") == ["DGN-000201", "DGN-000202"]
        # Accents and shorthand.
        assert found("pokemon center etb") == ["DGN-000500"]
        # Barcodes match exactly, in any case.
        assert found("dgn-000151") == ["DGN-000151"]
        # A partial barcode is just the number 151 (the set), never the barcode.
        assert "DGN-000151" not in found("000151")


def test_inventory_search_by_shared_upc_puts_stock_ahead_of_sold_copies():
    engine = create_engine("sqlite:///:memory:")
    SQLModel.metadata.create_all(engine)
    now = datetime.now(timezone.utc)
    with Session(engine) as session:
        session.add_all([
            InventoryItem(barcode=f"DGN-SOLD-{index:03d}", upc="820650851234", item_type="sealed", game="Pokemon",
                          card_name="Prismatic Evolutions Elite Trainer Box", quantity=0, status="sold",
                          updated_at=now - timedelta(hours=index))
            for index in range(25)
        ])
        session.add(InventoryItem(barcode="DGN-STOCK-001", upc="820650851234", item_type="sealed", game="Pokemon",
                                  card_name="Prismatic Evolutions Elite Trainer Box", quantity=2,
                                  status="in_stock", updated_at=None))
        session.commit()

        rows = _search_inventory_items(session, "820650851234", limit=21)

    assert rows[0].barcode == "DGN-STOCK-001"


def test_sales_summary_today_starts_at_pacific_midnight_for_every_channel():
    engine = create_engine("sqlite:///:memory:")
    SQLModel.metadata.create_all(engine)
    midnight = _pacific_window_start(1)
    with Session(engine) as session:
        for order_id, created, amount in (("before-midnight", midnight - timedelta(minutes=30), 999.0),
                                           ("after-midnight", midnight + timedelta(seconds=1), 80.0)):
            session.add(TikTokOrder(
                tiktok_order_id=order_id, order_number=order_id, created_at=created, updated_at=created,
                subtotal_price=amount, financial_status="paid",
                line_items_summary_json=json.dumps([{"title": "Pokemon 151 Booster Pack", "quantity": 1,
                                                     "unit_price": amount}]),
            ))
        session.commit()

        harness = DegenOpsMcpHarness(session_factory=lambda: session)
        summary = harness.get_sales_summary(days=1)
        top = harness.get_tiktok_top_products(days=1, limit=5, sort_by="revenue")

    tiktok = next(row for row in summary["channels"] if row["channel"] == "tiktok")
    # Yesterday's 11:30 PM order is not "today", in the summary or the top sellers.
    assert tiktok == {"channel": "tiktok", "orders": 1, "revenue": 80.0, "avg_order_value": 80.0}
    assert [product["revenue"] for product in top["products"]] == [80.0]


def test_employee_scope_cannot_reach_ranked_product_sales():
    from app.ops_chat import DegenOpsChatToolRunner

    runner = DegenOpsChatToolRunner(scope="employee", harness=DegenOpsMcpHarness(session_factory=lambda: None))

    for tool in ("get_tiktok_product_sales", "get_shopify_product_sales"):
        result = runner.call_tool(tool, {"product_query": "e", "days": 30})
        assert "not available" in result["error"]
        assert "candidates" not in result


def test_inventory_alias_streams_past_false_positives_and_employee_excludes_unavailable():
    engine = create_engine("sqlite:///:memory:")
    SQLModel.metadata.create_all(engine)
    with Session(engine) as session:
        def box(code, title, status="in_stock", qty=1):
            return InventoryItem(barcode=code, card_name=title, item_type="sealed",
                                 game="Pokemon", status=status, quantity=qty)
        session.add(box("DGN-OLD", "Booster Box"))
        session.add(box("DGN-ETB", "Elite Trainer Box"))
        session.add_all([box(str(i), "Booster Pack Trainer Kit") for i in range(205)])
        session.add(box("DGN-HELD", "Booster Box", "held"))
        session.add(box("DGN-ZERO", "Booster Box", qty=0))
        session.commit()
        for query, code in (("bb", "DGN-OLD"), ("ETBs", "DGN-ETB")):
            assert [r.barcode for r in _search_inventory_items(
                session, query, limit=1, include_sold=False)] == [code]
        for code in ("DGN-HELD", "DGN-ZERO"):
            assert not _search_inventory_items(session, code, limit=1, include_sold=False)


def test_inventory_binds_grade_to_grader_before_word_matching():
    engine = create_engine("sqlite://")
    SQLModel.metadata.create_all(engine)
    with Session(engine) as session:
        for i, (company, grade) in enumerate([("PSA", "9"), ("PSA ", "GEM MT 10"),
                                               ("CGC", "10 Pristine"), ("PSA", "9.5")]):
            session.add(InventoryItem(barcode=f"DGN-{i}", item_type="slab", game="Pokemon",
                                      card_name="Charizard", card_number="010/180",
                                      grading_company=company, grade=grade))
        session.commit()
        session.add(InventoryItem(barcode="DGN-FOUR", item_type="slab", game="Pokemon",
                                  card_name="Blastoise", card_number="004/102",
                                  grading_company="PSA", grade="GEM MT 10"))
        session.commit()
        for query in ("Blastoise #4 PSA 10", "Blastoise 4 PSA 10", "Blastoise 10 PSA"):
            assert [r.barcode for r in _search_inventory_items(session, query, limit=5)] == ["DGN-FOUR"], query
        for query in ("PSA10", "PSA-10", "PSA\u201310", "PSA\u201110", "PSA\u221210",
                      "10 PSA", "psa 10.0"):
            assert [r.barcode for r in _search_inventory_items(session, query + " Charizard", limit=5)] == ["DGN-1"], query
        for query, expected in (("cgc 10", "DGN-2"), ("9.5 psa", "DGN-3"), ("PSA 9.0", "DGN-0")):
            assert [r.barcode for r in _search_inventory_items(session, query, limit=5)] == [expected]


def test_explicit_card_and_set_numbers_are_not_grades():
    engine = create_engine("sqlite://")
    SQLModel.metadata.create_all(engine)
    with Session(engine) as session:
        for code, number, grade, name in [
            ("A", "004/102", "GEM MT 10", "Base Set"),
            ("B", "010/180", "10", "Other"), ("C", "004/130", "9", "Base Set 2"),
            ("D", "005/102", "2", "Base Set"), ("E", "008/102", "9", "Base Set"),
            ("F", "009/102", "9.5 (9/9.5/10/10)", "Base Set"),
        ]:
            session.add(InventoryItem(barcode="DGN-"+code, game="Pokemon", item_type="slab",
                card_name="Charizard", set_name=name, card_number=number, grading_company="PSA", grade=grade))
        session.commit()
        def codes(query):
            return sorted(i.barcode[-1] for i in _search_inventory_items(session, query, limit=20))
        assert codes("Charizard #10 PSA 10") == ["B"]
        assert codes("Charizard # 4 PSA") == ["A", "C"]
        assert codes("Charizard PSA 4/102") == ["A"]
        assert codes("Charizard Base Set 2 PSA") == ["C"]
        assert codes("Charizard PSA 9.8") == []
        assert codes("Charizard PSA 9.5") == ["F"]
        assert codes("Charizard PSA 9 or 10") == ["A", "B", "C", "E"]
        assert codes("Charizard PSA 10 or CGC 10") == ["A", "B"]
        assert codes("Charizard #102 PSA 10") == []
        assert codes("DGN-004") == []


def test_auto_grade_and_shopify_sku_cannot_impersonate_card_grade_and_barcode():
    engine = create_engine("sqlite://")
    SQLModel.metadata.create_all(engine)
    with Session(engine) as db:
        for i, grade in enumerate(("AUTO 10 CARD 9", "AUTO 10", "10 / 9", "CARD 10 AUTO 9")):
            db.add(InventoryItem(barcode=f"DGN-{i}", item_type="slab", game="Pokemon",
                                 card_name="Charizard", card_number="004/102", grading_company="PSA",
                                 grade=grade, shopify_sku=f"DgN-99999{i}"))
        db.commit()
        for query, expected in (("Charizard #4 PSA 10", ["DGN-3"]), ("Charizard #4 PSA 9", ["DGN-0"]),
                                ("DGN-999990", []), ("DgN-999991", []), ("dgn-0", ["DGN-0"])):
            assert [r.barcode for r in _search_inventory_items(db, query, limit=10)] == expected


def test_base_set_card_numbers_and_large_numbers_before_grader():
    engine = create_engine("sqlite://")
    SQLModel.metadata.create_all(engine)
    with Session(engine) as db:
        for name, set_name, number, grade in [
            ("Charizard", "Base Set", "004/102", "9"), ("Charizard", "Base Set", "005/102", "10"),
            ("Mewtwo", "Base Set", "10", "8"), ("Pikachu", "Jungle", "058/064", "9"),
        ]:
            db.add(InventoryItem(barcode="DGN-" + number, item_type="slab", game="Pokemon",
                                 card_name=name, set_name=set_name, card_number=number,
                                 grading_company="PSA", grade=grade))
        db.commit()
        for query, expected in [("Charizard Base Set 4", "004/102"), ("Charizard Base Set 4 PSA 9", "004/102"),
                                ("Charizard Base Set 10 PSA", "005/102"), ("Mewtwo Base Set 10", "10"),
                                ("Pikachu 58 PSA", "058/064"), ("Pikachu Jungle 58 PSA", "058/064")]:
            assert [r.card_number for r in _search_inventory_items(db, query, limit=10)] == [expected], query


def test_inventory_grade_formats_hyphenated_promos_and_sealed_titles():
    engine = create_engine("sqlite://")
    SQLModel.metadata.create_all(engine)
    with Session(engine) as db:
        for code, name, number, grader, grade in [
            ("A", "Pikachu", "025", "PSA", "10"), ("B", "Venusaur", "15/102", "PSA", "9"),
            ("C", "Umbreon", "23", "BGS", "9.5"), ("D", "Monkey D. Luffy", "OP01-016", None, None),
            ("E", "2023/24 Panini Prizm Hobby Box", None, None, None),
            ("F", "Pokemon Collector Set 2", None, None, None),
            ("G", "Pikachu", "025", "PSA", "AUTHENTIC AUTO 10")]:
            db.add(InventoryItem(barcode=code, card_name=name, card_number=number, grading_company=grader,
                                 grade=grade, game="Pokemon", item_type="slab" if grader else "sealed"))
        db.commit()
        for query, expected in [("Pikachu PSA 25", "AG"), ("Venusaur 15 PSA", "B"),
                                ("Venusaur PSA 09", "B"), ("Pikachu PSA 10.00", "A"), ("Umbreon BGS 9.50", "C"),
                                ("Luffy #OP01-016", "D"), ("Luffy card number OP01-016", "D"),
                                ("2023/24 Prizm", "E"), ("Collector Set 2", "F"),
                                ("PSA 9 or BGS 9.5 or PSA 10", "ABC"), ("9.5 BGS or 10 PSA", "AC")]:
            assert sorted(r.barcode for r in _search_inventory_items(db, query, limit=10)) == list(expected), query
