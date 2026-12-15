import asyncio
import json
from types import SimpleNamespace
from unittest.mock import Mock

import httpx
import openai
import pytest

from app.discord import parser, parser_router as router, photo_trade_comparison as shadow


def response(data, finish="stop"):
    choice = SimpleNamespace(finish_reason=finish, message=SimpleNamespace(content=json.dumps(data)))
    return SimpleNamespace(choices=[choice], usage={"prompt_tokens": 20, "completion_tokens": 8, "cost": 0.001})


def deal(**changes):
    return dict(dict(parsed_type="trade", parsed_amount=195, parsed_payment_method="zelle",
                     parsed_cash_direction="to_store", parsed_category="singles", parsed_items=[],
                     parsed_items_in=["Pikachu"], parsed_items_out=["Mew"], parsed_trade_summary="",
                     parsed_notes="", image_summary="", confidence=0.95, needs_review=False), **changes)


@pytest.fixture
def submit(monkeypatch):
    client = Mock()
    monkeypatch.setattr(router, "enabled", lambda: True)
    monkeypatch.setattr(router, "client", lambda: client)
    monkeypatch.setattr(parser, "get_ai_client", lambda: pytest.fail("Unexpected shared AI request"))
    return client.chat.completions.create


@pytest.mark.parametrize("error", [
    openai.PermissionDeniedError("forbidden", response=httpx.Response(
        403, request=httpx.Request("POST", "https://model.invalid")), body=None),
    openai.APITimeoutError(request=httpx.Request("POST", "https://model.invalid")),
    response({}, "length"), response({}), response(deal(parsed_amount="195")),
    response(deal(parsed_amount=-1)), response(deal(confidence=1.2)),
])
def test_sol_failure_routes_to_opus_without_losing_image(submit, error):
    submit.side_effect = [error, response(deal())]
    result = parser.parse_deal_with_ai("sample", "top out bottom in plus 195 zelle", ["photo"])
    first, second = [c.kwargs for c in submit.call_args_list]
    assert first["model"] == router.SOL and first["reasoning_effort"] == "low"
    assert second["model"] == router.OPUS and "reasoning_effort" not in second
    assert first["messages"] == second["messages"]
    assert second["messages"][1]["content"][1]["image_url"]["url"] == "photo"
    assert result["_ai_provider"] == "openrouter" and result["_openai_model"] == router.OPUS
    assert result["_openai_usage"]["estimated_cost_usd"] == 0.001
    assert result["parsed_amount"] == 195 and result["parsed_cash_direction"] == "to_store"


def test_financial_image_remains_review_only(submit):
    submit.return_value = response(dict(parsed_type="expense", parsed_amount=850, parsed_payment_method="check",
        parsed_category="rent_facilities", parsed_notes="", image_summary="test", confidence=0.99))
    result = parser.parse_financial_image_with_ai("sample", "", ["photo"], "financials")
    assert result["needs_review"] and result["parsed_amount"] == 850
    assert result["_openai_model"] == router.SOL and submit.call_count == 1


@pytest.mark.parametrize("model,second", [(router.SOL, router.OPUS), (router.OPUS, router.SOL)])
def test_independent_trade_check_never_falls_back_to_first_opinion(submit, model, second):
    submit.return_value = response({})
    result = asyncio.run(shadow.compare({"_openai_model": model, "_photo_opinion": deal()},
                                        "trade", ["photo"], "sample", "store"))
    assert submit.call_count == 1 and submit.call_args.kwargs["model"] == second
    assert result["shadow_model"] == second and result["status"] == "incomplete"


def test_both_models_invalid_do_not_create_a_parse(submit):
    submit.return_value = response({"private": "secret"})
    with pytest.raises(RuntimeError, match="invalid result") as exc:
        router.complete([], parser.build_schema())
    assert "secret" not in str(exc.value)
    assert submit.call_count == 2
