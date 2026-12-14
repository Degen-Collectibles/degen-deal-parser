from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime, timezone
import json
import logging
import time
from typing import Any
from zoneinfo import ZoneInfo

from .ops_agent import MAX_HISTORY_DAYS
from .ops_mcp import (
    DegenOpsMcpHarness,
    DEGEN_OPS_SCOPE_TOOL_NAMES,
    _bounded_days,
    _normalize_scope,
)

logger = logging.getLogger(__name__)
SHOP_TZ = ZoneInfo("America/Los_Angeles")


DEGEN_OPS_CHAT_SYSTEM_PROMPT = """You are the Degen Ops Agent for Degen Collectibles.
You are a read-only business operator and CFO-style decision partner.
Use tools for current facts. Lead with the decision, then cite evidence.
Never claim that money, inventory, customer messages, partner messages, or production data changed.
If the current scope lacks a needed tool, say what cannot be answered from this scope.
Web search is read-only public search-result lookup only. Use it for outside facts and market context, cite result URLs, and do not treat web snippets as Degen internal records.
Partner scope can evaluate buys but does not expose raw cash balances, account balances, reserve-gap dollars, or owner loan/payback totals.
In partner scope, describe cash as redacted cash-safety status from evaluate_inventory_buy, not exact cash position.
TikTok scope is a read-only TikTok operator: use TikTok tools for synced orders, products, buyer/product performance, live status, and endpoint coverage; do not claim product, token, webhook, inventory, or pricing mutations happened."""


TOOL_SCHEMAS: dict[str, dict[str, Any]] = {
    "get_ops_agent_manifest": {
        "type": "function",
        "function": {
            "name": "get_ops_agent_manifest",
            "description": "Read-only manifest listing Degen Ops MCP scope, exposed tools, and guardrails.",
            "parameters": {"type": "object", "properties": {}, "additionalProperties": False},
        },
    },
    "get_ops_memory": {
        "type": "function",
        "function": {
            "name": "get_ops_memory",
            "description": "Read-only scoped Degen Ops memory lookup for preferences, assumptions, and operating notes.",
            "parameters": {
                "type": "object",
                "properties": {
                    "query": {"type": "string", "default": ""},
                    "limit": {"type": "integer", "minimum": 1, "maximum": 100, "default": 20},
                },
                "additionalProperties": False,
            },
        },
    },
    "get_finance_snapshot": {
        "type": "function",
        "function": {
            "name": "get_finance_snapshot",
            "description": "Read-only Degen finance snapshot from existing finance/reporting helpers.",
            "parameters": {
                "type": "object",
                "properties": {"days": {"type": "integer", "minimum": 1, "default": 90}},
                "additionalProperties": False,
            },
        },
    },
    "get_cash_snapshot": {
        "type": "function",
        "function": {
            "name": "get_cash_snapshot",
            "description": "Read-only latest known cash snapshot from bank rows with balances.",
            "parameters": {"type": "object", "properties": {}, "additionalProperties": False},
        },
    },
    "get_inventory_snapshot": {
        "type": "function",
        "function": {
            "name": "get_inventory_snapshot",
            "description": "Read-only inventory count and list-value snapshot; cost basis is owner-scope only.",
            "parameters": {"type": "object", "properties": {}, "additionalProperties": False},
        },
    },
    "get_channel_velocity": {
        "type": "function",
        "function": {
            "name": "get_channel_velocity",
            "description": "Read-only sell-through velocity by TikTok, Shopify, Discord, and show/channel sales.",
            "parameters": {
                "type": "object",
                "properties": {
                    "days": {"type": "integer", "minimum": 1, "default": 90},
                    "category": {"type": "string", "default": ""},
                },
                "additionalProperties": False,
            },
        },
    },
    "get_sales_summary": {
        "type": "function",
        "function": {
            "name": "get_sales_summary",
            "description": "Read-only cross-channel sales summary for TikTok, Shopify, and Discord store sales.",
            "parameters": {
                "type": "object",
                "properties": {"days": {"type": "integer", "minimum": 1, "default": 7}},
                "additionalProperties": False,
            },
        },
    },
    "get_discord_sales_summary": {
        "type": "function",
        "function": {
            "name": "get_discord_sales_summary",
            "description": "Read-only Discord/show sales summary filtered by product keyword, category, or channel text.",
            "parameters": {
                "type": "object",
                "properties": {
                    "product_query": {"type": "string", "default": ""},
                    "days": {"type": "integer", "minimum": 1, "default": 7},
                    "limit": {"type": "integer", "minimum": 1, "maximum": 100, "default": 25},
                },
                "additionalProperties": False,
            },
        },
    },
    "get_loan_and_payback_snapshot": {
        "type": "function",
        "function": {
            "name": "get_loan_and_payback_snapshot",
            "description": "Read-only loan proceeds, owner payback, and payout timing evidence.",
            "parameters": {
                "type": "object",
                "properties": {"days": {"type": "integer", "minimum": 1, "default": 90}},
                "additionalProperties": False,
            },
        },
    },
    "get_employee_clock_status": {
        "type": "function",
        "function": {
            "name": "get_employee_clock_status",
            "description": "Manager/owner read-only employee clock-in/out status from cached Clockify rows.",
            "parameters": {
                "type": "object",
                "properties": {
                    "person_query": {
                        "type": "string",
                        "default": "",
                        "description": "Employee display name, username, or Clockify ID. Leave blank for recent employees.",
                    },
                    "days": {"type": "integer", "minimum": 1, "default": 1},
                    "limit": {"type": "integer", "minimum": 1, "maximum": 100, "default": 20},
                },
                "additionalProperties": False,
            },
        },
    },
    "get_employee_ops_status": {
        "type": "function",
        "function": {
            "name": "get_employee_ops_status",
            "description": "Manager/owner read-only employee ops request status from supply, buylist, and time-off queues.",
            "parameters": {
                "type": "object",
                "properties": {
                    "person_query": {
                        "type": "string",
                        "default": "",
                        "description": "Employee display name or username. Leave blank for all active employees with recent items.",
                    },
                    "days": {"type": "integer", "minimum": 1, "default": 30},
                    "limit": {"type": "integer", "minimum": 1, "maximum": 100, "default": 50},
                },
                "additionalProperties": False,
            },
        },
    },
    "propose_ops_memory": {
        "type": "function",
        "function": {
            "name": "propose_ops_memory",
            "description": "Owner-only read-only draft for a Degen Ops memory change; does not persist memory.",
            "parameters": {
                "type": "object",
                "properties": {
                    "key": {"type": "string"},
                    "value": {"type": "string"},
                    "scope": {"type": "string", "enum": ["public", "employee", "partner", "tiktok", "owner"], "default": "owner"},
                    "tags": {"type": "array", "items": {"type": "string"}, "default": []},
                    "proposed_by": {"type": "string", "default": ""},
                },
                "required": ["key", "value"],
                "additionalProperties": False,
            },
        },
    },
    "evaluate_inventory_buy": {
        "type": "function",
        "function": {
            "name": "evaluate_inventory_buy",
            "description": "Read-only proposed inventory-buy evaluation with evidence-backed routing and cash plan.",
            "parameters": {
                "type": "object",
                "properties": {
                    "scenario": {
                        "type": "object",
                        "description": (
                            "Proposed buy fields such as lot_name, category, purchase_cost, "
                            "expected_revenue, unit_count, financing_amount, and target_payback_weeks. "
                            "The reserve floor is controlled by server environment policy and cannot be supplied in the scenario."
                        ),
                    },
                    "days": {"type": "integer", "minimum": 1, "default": 90},
                },
                "required": ["scenario"],
                "additionalProperties": False,
            },
        },
    },
    "generate_partner_update": {
        "type": "function",
        "function": {
            "name": "generate_partner_update",
            "description": "Read-only partner-ready weekly update generated from a proposed buy scenario.",
            "parameters": {
                "type": "object",
                "properties": {
                    "scenario": {
                        "type": "object",
                        "description": "Same proposed buy fields accepted by evaluate_inventory_buy.",
                    },
                    "days": {"type": "integer", "minimum": 1, "default": 90},
                },
                "required": ["scenario"],
                "additionalProperties": False,
            },
        },
    },
    "generate_weekly_partner_update_draft": {
        "type": "function",
        "function": {
            "name": "generate_weekly_partner_update_draft",
            "description": "Read-only weekly partner update draft from current finance, sales, and inventory snapshots; does not post.",
            "parameters": {
                "type": "object",
                "properties": {"days": {"type": "integer", "minimum": 1, "default": 7}},
                "additionalProperties": False,
            },
        },
    },
    "get_tiktok_agent_manifest": {
        "type": "function",
        "function": {
            "name": "get_tiktok_agent_manifest",
            "description": "Read-only TikTok agent manifest with callable tools and blocked write endpoints.",
            "parameters": {"type": "object", "properties": {}, "additionalProperties": False},
        },
    },
    "get_tiktok_status": {
        "type": "function",
        "function": {
            "name": "get_tiktok_status",
            "description": "Read-only TikTok integration status, sync status, webhook, and enrichment queue snapshot.",
            "parameters": {"type": "object", "properties": {}, "additionalProperties": False},
        },
    },
    "get_tiktok_orders": {
        "type": "function",
        "function": {
            "name": "get_tiktok_orders",
            "description": "Read-only TikTok order snapshot from local synced/enriched order rows.",
            "parameters": {
                "type": "object",
                "properties": {
                    "days": {"type": "integer", "minimum": 1, "default": 7},
                    "limit": {"type": "integer", "minimum": 1, "maximum": 250, "default": 50},
                    "status": {"type": "string", "default": ""},
                    "search": {"type": "string", "default": ""},
                },
                "additionalProperties": False,
            },
        },
    },
    "get_tiktok_products": {
        "type": "function",
        "function": {
            "name": "get_tiktok_products",
            "description": "Read-only TikTok product snapshot from local synced product rows.",
            "parameters": {
                "type": "object",
                "properties": {
                    "limit": {"type": "integer", "minimum": 1, "maximum": 250, "default": 50},
                    "status": {"type": "string", "default": ""},
                    "search": {"type": "string", "default": ""},
                },
                "additionalProperties": False,
            },
        },
    },
    "get_tiktok_product_sales": {
        "type": "function",
        "function": {
            "name": "get_tiktok_product_sales",
            "description": "Read-only TikTok product sales by product title, SKU, or keyword from local paid order line items.",
            "parameters": {
                "type": "object",
                "properties": {
                    "product_query": {"type": "string", "description": "Product title, SKU, or keyword such as '151 packs'."},
                    "days": {"type": "integer", "minimum": 1, "default": 7},
                    "limit": {"type": "integer", "minimum": 1, "maximum": 100, "default": 25},
                },
                "required": ["product_query"],
                "additionalProperties": False,
            },
        },
    },
    "get_tiktok_top_products": {
        "type": "function",
        "function": {
            "name": "get_tiktok_top_products",
            "description": "Read-only top TikTok products by paid local order line-item quantity or revenue.",
            "parameters": {
                "type": "object",
                "properties": {
                    "days": {"type": "integer", "minimum": 1, "default": 7},
                    "limit": {"type": "integer", "minimum": 1, "maximum": 100, "default": 10},
                    "sort_by": {
                        "type": "string",
                        "enum": ["quantity", "revenue"],
                        "default": "quantity",
                    },
                },
                "additionalProperties": False,
            },
        },
    },
    "get_shopify_product_sales": {
        "type": "function",
        "function": {
            "name": "get_shopify_product_sales",
            "description": "Read-only Shopify product sales by product title, SKU, or keyword from local paid order line items.",
            "parameters": {
                "type": "object",
                "properties": {
                    "product_query": {"type": "string", "description": "Product title, SKU, or keyword such as '151 packs'."},
                    "days": {"type": "integer", "minimum": 1, "default": 7},
                    "limit": {"type": "integer", "minimum": 1, "maximum": 100, "default": 25},
                },
                "required": ["product_query"],
                "additionalProperties": False,
            },
        },
    },
    "get_shopify_top_products": {
        "type": "function",
        "function": {
            "name": "get_shopify_top_products",
            "description": "Read-only top Shopify products by paid local order line-item quantity or revenue.",
            "parameters": {
                "type": "object",
                "properties": {
                    "days": {"type": "integer", "minimum": 1, "default": 7},
                    "limit": {"type": "integer", "minimum": 1, "maximum": 100, "default": 10},
                    "sort_by": {
                        "type": "string",
                        "enum": ["quantity", "revenue"],
                        "default": "quantity",
                    },
                },
                "additionalProperties": False,
            },
        },
    },
    "get_price_lookup": {
        "type": "function",
        "function": {
            "name": "get_price_lookup",
            "description": "Read-only price lookup from stored inventory prices, price history, and recent sales; cost basis is owner-scope only.",
            "parameters": {
                "type": "object",
                "properties": {
                    "query": {"type": "string", "description": "Card, sealed product, barcode, SKU, or product keyword."},
                    "days": {"type": "integer", "minimum": 1, "default": 30},
                    "limit": {"type": "integer", "minimum": 1, "maximum": 50, "default": 10},
                },
                "required": ["query"],
                "additionalProperties": False,
            },
        },
    },
    "get_market_trend_lookup": {
        "type": "function",
        "function": {
            "name": "get_market_trend_lookup",
            "description": "Read-only market trend lookup comparing recent TikTok sale prices and stored price history.",
            "parameters": {
                "type": "object",
                "properties": {
                    "query": {"type": "string", "description": "Card, sealed product, barcode, SKU, or product keyword."},
                    "days": {"type": "integer", "minimum": 1, "default": 7},
                    "limit": {"type": "integer", "minimum": 1, "maximum": 50, "default": 10},
                },
                "required": ["query"],
                "additionalProperties": False,
            },
        },
    },
    "get_web_search": {
        "type": "function",
        "function": {
            "name": "get_web_search",
            "description": "Read-only public web search returning cited search results without fetching result pages.",
            "parameters": {
                "type": "object",
                "properties": {
                    "query": {"type": "string", "description": "Public web search query."},
                    "limit": {"type": "integer", "minimum": 1, "maximum": 10, "default": 5},
                    "freshness": {
                        "type": "string",
                        "enum": ["", "day", "week", "month", "year"],
                        "default": "",
                        "description": "Optional recency filter when the provider supports it.",
                    },
                },
                "required": ["query"],
                "additionalProperties": False,
            },
        },
    },
    "get_tiktok_buyer_insights": {
        "type": "function",
        "function": {
            "name": "get_tiktok_buyer_insights",
            "description": "Read-only TikTok buyer intelligence from existing local reporting helpers.",
            "parameters": {
                "type": "object",
                "properties": {
                    "days": {"type": "integer", "minimum": 1, "default": 90},
                    "limit": {"type": "integer", "minimum": 1, "maximum": 250, "default": 50},
                },
                "additionalProperties": False,
            },
        },
    },
    "get_tiktok_product_performance": {
        "type": "function",
        "function": {
            "name": "get_tiktok_product_performance",
            "description": "Read-only TikTok product performance from existing local reporting helpers.",
            "parameters": {
                "type": "object",
                "properties": {
                    "days": {"type": "integer", "minimum": 1, "default": 30},
                    "limit": {"type": "integer", "minimum": 1, "maximum": 250, "default": 50},
                },
                "additionalProperties": False,
            },
        },
    },
    "get_tiktok_live_snapshot": {
        "type": "function",
        "function": {
            "name": "get_tiktok_live_snapshot",
            "description": "Read-only TikTok live-session, live analytics, and public-status cache snapshot.",
            "parameters": {"type": "object", "properties": {}, "additionalProperties": False},
        },
    },
}

for _tool_schema in TOOL_SCHEMAS.values():
    _days_schema = (
        _tool_schema["function"]["parameters"].get("properties", {}).get("days")
    )
    if isinstance(_days_schema, dict):
        _days_schema["maximum"] = MAX_HISTORY_DAYS


def tool_schemas_for_scope(scope: str | None = None) -> list[dict[str, Any]]:
    normalized_scope = _normalize_scope(scope)
    return [TOOL_SCHEMAS[name] for name in DEGEN_OPS_SCOPE_TOOL_NAMES[normalized_scope]]


def _loads_args(raw_args: Any) -> dict[str, Any]:
    if isinstance(raw_args, dict):
        return raw_args
    if raw_args is None or raw_args == "":
        return {}
    try:
        parsed = json.loads(str(raw_args))
    except json.JSONDecodeError:
        return {"_error": f"Invalid JSON tool arguments: {raw_args}"}
    if not isinstance(parsed, dict):
        return {"_error": f"Tool arguments must be a JSON object: {raw_args}"}
    return parsed


def _json_dumps(payload: Any) -> str:
    return json.dumps(payload, default=str, ensure_ascii=True)


def _dict_get(value: Any, key: str, default: Any = None) -> Any:
    return value.get(key, default) if isinstance(value, dict) else default


class DegenOpsChatToolRunner:
    def __init__(self, *, scope: str | None = None, harness: DegenOpsMcpHarness | None = None):
        self.scope = _normalize_scope(scope)
        self.harness = harness or DegenOpsMcpHarness()
        self.allowed_tools = set(DEGEN_OPS_SCOPE_TOOL_NAMES[self.scope])

    def call_tool(self, name: str, args: Mapping[str, Any] | None = None) -> dict[str, Any]:
        if name not in self.allowed_tools:
            return {
                "error": f"Tool {name!r} is not available in Degen Ops scope {self.scope!r}.",
                "read_only": True,
            }
        if args is None:
            payload: dict[str, Any] = {}
        elif not isinstance(args, Mapping):
            return {"error": "Tool arguments must be an object.", "read_only": True}
        else:
            payload = dict(args)
        if payload.get("_error"):
            return {"error": payload["_error"], "read_only": True}
        if name in {"evaluate_inventory_buy", "generate_partner_update"}:
            scenario = payload.get("scenario")
            if not isinstance(scenario, Mapping):
                return {"error": "Tool scenario must be an object.", "read_only": True}
            payload["scenario"] = dict(scenario)
        if "days" in payload:
            days_schema = (
                TOOL_SCHEMAS.get(name, {})
                .get("function", {})
                .get("parameters", {})
                .get("properties", {})
                .get("days", {})
            )
            payload["days"] = _bounded_days(
                payload.get("days"),
                default=int(days_schema.get("default", 90)),
            )
        if name == "get_ops_agent_manifest":
            return self.harness.get_manifest(
                scope=self.scope,
                tools=DEGEN_OPS_SCOPE_TOOL_NAMES[self.scope],
            )
        if name == "get_ops_memory":
            return self.harness.get_ops_memory(
                query=payload.get("query", ""),
                limit=payload.get("limit", 20),
                audience_scope=self.scope,
            )
        if name == "get_finance_snapshot":
            return self.harness.get_finance_snapshot(days=payload.get("days", 90))
        if name == "get_cash_snapshot":
            return self.harness.get_cash_snapshot()
        if name == "get_inventory_snapshot":
            return self.harness.get_inventory_snapshot(audience_scope=self.scope)
        if name == "get_channel_velocity":
            return self.harness.get_channel_velocity(
                days=payload.get("days", 90),
                category=payload.get("category", ""),
            )
        if name == "get_sales_summary":
            return self.harness.get_sales_summary(days=payload.get("days", 7))
        if name == "get_discord_sales_summary":
            return self.harness.get_discord_sales_summary(
                product_query=payload.get("product_query", ""),
                days=payload.get("days", 7),
                limit=payload.get("limit", 25),
                audience_scope=self.scope,
            )
        if name == "get_loan_and_payback_snapshot":
            return self.harness.get_loan_and_payback_snapshot(days=payload.get("days", 90))
        if name == "get_employee_clock_status":
            return self.harness.get_employee_clock_status(
                person_query=payload.get("person_query", ""),
                days=payload.get("days", 1),
                limit=payload.get("limit", 20),
            )
        if name == "get_employee_ops_status":
            return self.harness.get_employee_ops_status(
                person_query=payload.get("person_query", ""),
                days=payload.get("days", 30),
                limit=payload.get("limit", 50),
            )
        if name == "propose_ops_memory":
            return self.harness.propose_ops_memory(
                key=payload.get("key", ""),
                value=payload.get("value", ""),
                scope=payload.get("scope", "owner"),
                tags=payload.get("tags") if isinstance(payload.get("tags"), list) else [],
                proposed_by=payload.get("proposed_by", ""),
            )
        if name == "evaluate_inventory_buy":
            return self.harness.evaluate_inventory_buy(
                scenario=payload.get("scenario") or {},
                days=payload.get("days", 90),
                audience_scope=self.scope,
            )
        if name == "generate_partner_update":
            return self.harness.generate_partner_update(
                scenario=payload.get("scenario") or {},
                days=payload.get("days", 90),
                audience_scope=self.scope,
            )
        if name == "generate_weekly_partner_update_draft":
            return self.harness.generate_weekly_partner_update_draft(
                days=payload.get("days", 7),
                audience_scope=self.scope,
            )
        if name == "get_tiktok_agent_manifest":
            return self.harness.get_tiktok_agent_manifest()
        if name == "get_tiktok_status":
            return self.harness.get_tiktok_status()
        if name == "get_tiktok_orders":
            return self.harness.get_tiktok_orders(
                days=payload.get("days", 7),
                limit=payload.get("limit", 50),
                status=payload.get("status", ""),
                search=payload.get("search", ""),
            )
        if name == "get_tiktok_products":
            return self.harness.get_tiktok_products(
                limit=payload.get("limit", 50),
                status=payload.get("status", ""),
                search=payload.get("search", ""),
            )
        if name == "get_tiktok_product_sales":
            return self.harness.get_tiktok_product_sales(
                product_query=payload.get("product_query", ""),
                days=payload.get("days", 7),
                limit=payload.get("limit", 25),
            )
        if name == "get_tiktok_top_products":
            return self.harness.get_tiktok_top_products(
                days=payload.get("days", 7),
                limit=payload.get("limit", 10),
                sort_by=payload.get("sort_by", "quantity"),
            )
        if name == "get_shopify_product_sales":
            return self.harness.get_shopify_product_sales(
                product_query=payload.get("product_query", ""),
                days=payload.get("days", 7),
                limit=payload.get("limit", 25),
            )
        if name == "get_shopify_top_products":
            return self.harness.get_shopify_top_products(
                days=payload.get("days", 7),
                limit=payload.get("limit", 10),
                sort_by=payload.get("sort_by", "quantity"),
            )
        if name == "get_price_lookup":
            return self.harness.get_price_lookup(
                query=payload.get("query", ""),
                days=payload.get("days", 30),
                limit=payload.get("limit", 10),
                audience_scope=self.scope,
            )
        if name == "get_market_trend_lookup":
            return self.harness.get_market_trend_lookup(
                query=payload.get("query", ""),
                days=payload.get("days", 7),
                limit=payload.get("limit", 10),
            )
        if name == "get_web_search":
            return self.harness.get_web_search(
                query=payload.get("query", ""),
                limit=payload.get("limit", 5),
                freshness=payload.get("freshness", ""),
            )
        if name == "get_tiktok_buyer_insights":
            return self.harness.get_tiktok_buyer_insights(
                days=payload.get("days", 90),
                limit=payload.get("limit", 50),
            )
        if name == "get_tiktok_product_performance":
            return self.harness.get_tiktok_product_performance(
                days=payload.get("days", 30),
                limit=payload.get("limit", 50),
            )
        if name == "get_tiktok_live_snapshot":
            return self.harness.get_tiktok_live_snapshot()
        return {"error": f"Unsupported Degen Ops tool {name!r}.", "read_only": True}


def _tool_call_id(tool_call: Any, fallback: str) -> str:
    return str(getattr(tool_call, "id", None) or _dict_get(tool_call, "id") or fallback)


def _tool_call_name(tool_call: Any) -> str:
    function = getattr(tool_call, "function", None)
    if function is None and isinstance(tool_call, dict):
        function = tool_call.get("function") or {}
    return str(getattr(function, "name", None) or _dict_get(function, "name") or "")


def _tool_call_arguments(tool_call: Any) -> Any:
    function = getattr(tool_call, "function", None)
    if function is None and isinstance(tool_call, dict):
        function = tool_call.get("function") or {}
    return getattr(function, "arguments", None) or _dict_get(function, "arguments")


def _message_content(message: Any) -> str:
    return str(getattr(message, "content", None) or _dict_get(message, "content") or "")


def _message_tool_calls(message: Any) -> list[Any]:
    tool_calls = getattr(message, "tool_calls", None)
    if tool_calls is None and isinstance(message, dict):
        tool_calls = message.get("tool_calls")
    return list(tool_calls or [])


def _assistant_message_for_history(message: Any, tool_calls: list[Any]) -> dict[str, Any]:
    history_message: dict[str, Any] = {"role": "assistant", "content": _message_content(message)}
    if tool_calls:
        history_message["tool_calls"] = [
            {
                "id": _tool_call_id(tool_call, f"tool-{index}"),
                "type": "function",
                "function": {
                    "name": _tool_call_name(tool_call),
                    "arguments": str(_tool_call_arguments(tool_call) or "{}"),
                },
            }
            for index, tool_call in enumerate(tool_calls)
        ]
    return history_message


def _first_choice_message(response: Any) -> Any:
    choices = getattr(response, "choices", None) or _dict_get(response, "choices", [])
    if not choices:
        raise RuntimeError("Model response did not include choices.")
    choice = choices[0]
    return getattr(choice, "message", None) or _dict_get(choice, "message")


def run_chat_turn(
    *,
    client: Any,
    model: str,
    messages: list[dict[str, Any]],
    runner: DegenOpsChatToolRunner,
    temperature: float | None = 0.2,
    max_tool_rounds: int = 4,
    tool_schemas: list[dict[str, Any]] | None = None,
    finish_on_last_round: bool = False,
    tool_error_fallback: bool = False,
    deadline: float | None = None,
    call_timeout: float | None = None,
    retries: int = 0,
    fallback_model: str | None = None,
    reasoning_effort: str | None = None,
) -> tuple[str, list[dict[str, Any]]]:
    """Run one answer through up to ``max_tool_rounds`` model calls.

    ``deadline`` is a ``time.monotonic()`` value for the whole turn. With it (or
    ``call_timeout``) each model call is bounded by the shorter of the per-call
    timeout and the time left, and when too little time is left for another tool
    round the model is asked to answer now.
    """
    if tool_schemas is None:
        tool_schemas = tool_schemas_for_scope(runner.scope)
    def complete(request, cutoff):
        # Switch only the failed completion. Keep tool results and stay on the
        # backup for this turn, then try the primary again on the next turn.
        nonlocal model, reasoning_effort
        if fallback_model and model != fallback_model:
            import openai
            timeout = min(call_timeout or 12.0, 12.0)
            if cutoff is not None:
                timeout = min(timeout, max(MIN_CALL_SECONDS, (cutoff - time.monotonic()) / 2))
            try:
                return _create_completion(
                    client, deadline=cutoff, call_timeout=timeout, retries=0, model=model,
                    **({"reasoning_effort": reasoning_effort} if reasoning_effort else {}), **request)
            except Exception as exc:
                unavailable = isinstance(exc, openai.APIStatusError) and exc.status_code in {403, 404, 429}
                if not (unavailable or _retryable_model_error(exc) or _model_timeout(exc)):
                    raise
                logger.warning("Model %s failed (%s), switching to %s", model, type(exc).__name__, fallback_model)
                model, reasoning_effort = fallback_model, None
        return _create_completion(
            client, deadline=cutoff, call_timeout=call_timeout, retries=retries, model=model,
            **({"reasoning_effort": reasoning_effort} if reasoning_effort else {}), **request)

    working_messages = list(messages)
    # With a deadline and a forced final answer, every tool round (model call
    # and lookups) must leave FINAL_ROUND_RESERVE_SECONDS for that answer.
    reserving = deadline is not None and finish_on_last_round
    out_of_time = False
    for round_index in range(max_tool_rounds):
        final_round = finish_on_last_round and (
            out_of_time
            or round_index == max_tool_rounds - 1
            or (reserving and deadline - time.monotonic() - FINAL_ROUND_RESERVE_SECONDS < MIN_CALL_SECONDS)
        )
        request = {
            "messages": working_messages,
            "tools": tool_schemas,
            "tool_choice": "none" if final_round else "auto",
            **({"temperature": temperature} if temperature is not None else {}),
        }
        call_deadline = deadline - FINAL_ROUND_RESERVE_SECONDS if reserving and not final_round else deadline
        try:
            response = complete(request, call_deadline)
        except Exception as exc:
            if call_deadline == deadline or not _model_timeout(exc):
                raise
            # This tool round used up its share of the time: answer with what we have.
            final_round = True
            request["tool_choice"] = "none"
            response = complete(request, deadline)
        message = _first_choice_message(response)
        tool_calls = _message_tool_calls(message)
        if tool_calls and final_round:
            # The model was told to answer. Never run tools past this point.
            final_text = _message_content(message)
            if not final_text.strip():
                raise RuntimeError("Model requested tools after it was asked for a final answer.")
            tool_calls = []
        if not tool_calls:
            final_text = _message_content(message)
            working_messages.append({"role": "assistant", "content": final_text})
            return final_text, working_messages

        working_messages.append(_assistant_message_for_history(message, tool_calls))
        for index, tool_call in enumerate(tool_calls):
            tool_name = _tool_call_name(tool_call)
            if reserving and deadline - time.monotonic() < FINAL_ROUND_RESERVE_SECONDS:
                # Slow lookups must not eat the time saved for the answer.
                out_of_time = True
                if hasattr(runner, "record_failure"):
                    runner.record_failure(tool_name)
                tool_result = {
                    "error": f"The {tool_name} lookup was not run: out of time. Answer with what you have "
                             "and say what you couldn't check.",
                    "read_only": True,
                }
                working_messages.append({"role": "tool", "tool_call_id": _tool_call_id(tool_call, f"tool-{index}"),
                                         "name": tool_name, "content": _json_dumps(tool_result)})
                continue
            try:
                tool_result = runner.call_tool(tool_name, _loads_args(_tool_call_arguments(tool_call)))
            except Exception as exc:
                if not tool_error_fallback:
                    raise
                # Let the model say this lookup failed instead of failing the whole answer.
                logger.warning("Degen Ops tool %s failed: %s", tool_name, type(exc).__name__)
                tool_result = {
                    "error": f"The {tool_name} lookup failed ({type(exc).__name__}). Say this data is unavailable right now.",
                    "read_only": True,
                }
            working_messages.append(
                {
                    "role": "tool",
                    "tool_call_id": _tool_call_id(tool_call, f"tool-{index}"),
                    "name": tool_name,
                    "content": _json_dumps(tool_result),
                }
            )

    raise RuntimeError(f"Model exceeded {max_tool_rounds} tool rounds without a final answer.")


# Leave this much of the turn for the forced final answer.
FINAL_ROUND_RESERVE_SECONDS = 12.0
# Below this, another model call can't finish in time; fail fast instead.
MIN_CALL_SECONDS = 2.0


class TurnDeadlineExceeded(TimeoutError):
    """The whole turn ran out of time before the model answered."""


def _model_timeout(exc: Exception) -> bool:
    if isinstance(exc, TimeoutError):
        return True
    import openai
    return isinstance(exc, openai.APITimeoutError)


def _retryable_model_error(exc: Exception) -> bool:
    try:
        import openai
    except ImportError:  # pragma: no cover - openai is a hard dependency
        return False
    if isinstance(exc, (openai.APITimeoutError, openai.APIConnectionError, openai.InternalServerError)):
        return True
    status = getattr(exc, "status_code", None)
    return isinstance(exc, openai.APIStatusError) and isinstance(status, int) and status >= 500


def _create_completion(
    client: Any,
    *,
    deadline: float | None,
    call_timeout: float | None,
    retries: int,
    **request: Any,
) -> Any:
    """Call the model once, retrying timeouts and server errors within the turn deadline."""
    attempt = 0
    while True:
        timeout = call_timeout
        if deadline is not None:
            remaining = deadline - time.monotonic()
            if remaining < MIN_CALL_SECONDS:
                raise TurnDeadlineExceeded("The turn ran out of time.")
            timeout = min(timeout, remaining) if timeout is not None else remaining
        caller = client if timeout is None else client.with_options(timeout=timeout, max_retries=0)
        try:
            return caller.chat.completions.create(**request)
        except Exception as exc:
            if attempt >= retries or not _retryable_model_error(exc):
                raise
            attempt += 1
            logger.warning("Model call failed (%s); retrying once.", type(exc).__name__)


def current_time_context(now: datetime | None = None) -> str:
    current = (now or datetime.now(timezone.utc)).astimezone(SHOP_TZ)
    return (
        f"Current shop time (Pacific): {current.strftime('%A %Y-%m-%d %H:%M %Z')}. "
        "Sales tool windows are Pacific calendar days: days=1 means today since midnight Pacific, "
        "days=7 means today plus the previous six days."
    )


def initial_chat_messages(system_prompt: str | None = None, *, now: datetime | None = None) -> list[dict[str, str]]:
    prompt = system_prompt or DEGEN_OPS_CHAT_SYSTEM_PROMPT
    return [{"role": "system", "content": f"{prompt}\n\n{current_time_context(now)}"}]
