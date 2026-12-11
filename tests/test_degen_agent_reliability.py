"""Degen Agent week-2 reliability: grounding, time limits and the tool allow-list."""
from types import SimpleNamespace

import httpx
import openai
import pytest

from app import ops_chat
from app.agent_grounding import UNCONFIRMED_ANSWER, supported_numbers, unsupported_claims
from app.tiktok import shop_chat


# --- Grounding -------------------------------------------------------------

def test_grounding_accepts_figures_the_tools_returned():
    seen = supported_numbers([{"items": [{"sticker_price": 84.99, "quantity": 3}], "gmv": 1234.56,
                               "set": "Scarlet & Violet 151"}])
    answer = ("It's $84.99 (about $85), 3 in stock. GMV was $1,234.56, roughly $1,235 or $1.2k. "
              "That's the Scarlet & Violet 151 Booster Box.")
    assert unsupported_claims(answer, seen) == []


def test_grounding_flags_made_up_prices_and_counts():
    seen = supported_numbers([{"items": [{"sticker_price": 84.99, "quantity": 3}]}])
    assert unsupported_claims("It's $999 and we have 12 in stock.", seen) == ["$999", "12 in stock"]
    # Cents must match exactly; a whole-dollar figure may round.
    assert unsupported_claims("It's $84.50.", seen) == ["$84.50"]
    assert unsupported_claims("It's $86.", seen) == ["$86"]


def test_grounding_ignores_numbers_that_are_not_amounts_or_counts():
    seen = supported_numbers([])
    answer = ("Charizard ex #199/165, PSA 10: graded. Window 2026-12-01 to 12/07, 10:00 to 11:30, up 20%. "
              "Here are the top 5 products and the last 3 orders.")
    assert unsupported_claims(answer, seen) == []


def test_grounding_does_not_take_counts_from_timestamps():
    seen = supported_numbers([{"created_utc": "2026-12-11T14:27:03.512Z", "start": "2026-12-04"}, {"orders": []}])
    assert unsupported_claims("27 orders shipped and 11 are pending.", seen) == ["27 orders"]
    # "11 are pending" is not a count phrase this check recognizes, and 0 comes from the empty list.
    assert unsupported_claims("0 orders shipped.", seen) == []


def test_grounding_counts_list_lengths_and_the_question():
    seen = supported_numbers([{"orders": [{"id": "A"}, {"id": "B"}]}], ["Is $50 a fair price?"])
    assert unsupported_claims("2 orders match. $50 is the price you asked about.", seen) == []


# --- Time limits -----------------------------------------------------------

class Model:
    """A minimal model client that plays back responses or errors."""

    def __init__(self, *steps):
        self.steps = list(steps)
        self.requests = []
        self.options = []
        self.chat = self.completions = self

    def with_options(self, **options):
        self.options.append(options)
        return self

    def create(self, **request):
        self.requests.append(request)
        step = self.steps.pop(0)
        if isinstance(step, Exception):
            raise step
        return {"choices": [{"message": step}]}


class Runner:
    scope = "manager"

    def __init__(self):
        self.calls = []

    def call_tool(self, name, args):
        self.calls.append(name)
        return {"ok": True}


def timeout_error():
    return openai.APITimeoutError(request=httpx.Request("POST", "https://model.invalid"))


def tool_call(name="inventory"):
    return {"content": "", "tool_calls": [{"id": "1", "type": "function", "function": {"name": name, "arguments": "{}"}}]}


def test_model_calls_get_a_bounded_timeout_and_one_retry(monkeypatch):
    clock = SimpleNamespace(now=100.0)
    monkeypatch.setattr(ops_chat.time, "monotonic", lambda: clock.now)
    model = Model(timeout_error(), {"content": "Done."})
    answer, _ = ops_chat.run_chat_turn(client=model, model="m", messages=[], runner=Runner(), tool_schemas=[],
                                       deadline=clock.now + 45, call_timeout=25, retries=1)
    assert answer == "Done."
    assert model.options == [{"timeout": 25, "max_retries": 0}] * 2
    with pytest.raises(openai.APITimeoutError):
        ops_chat.run_chat_turn(client=Model(timeout_error(), timeout_error()), model="m", messages=[],
                               runner=Runner(), tool_schemas=[], deadline=clock.now + 45, call_timeout=25, retries=1)
    # Errors that a retry won't fix are not retried.
    bad_request = openai.BadRequestError("bad", response=httpx.Response(400, request=httpx.Request("POST", "https://model.invalid")), body=None)
    with pytest.raises(openai.BadRequestError):
        ops_chat.run_chat_turn(client=Model(bad_request, {"content": "never"}), model="m", messages=[],
                               runner=Runner(), tool_schemas=[], deadline=clock.now + 45, call_timeout=25, retries=1)


def test_turn_deadline_shortens_calls_forces_an_answer_and_then_stops(monkeypatch):
    clock = SimpleNamespace(now=0.0)
    monkeypatch.setattr(ops_chat.time, "monotonic", lambda: clock.now)
    runner = Runner()

    class SlowModel(Model):
        def create(self, **request):
            clock.now += 20  # each call takes 20 s
            return super().create(**request)

    model = SlowModel(tool_call(), {"content": "Answer from what I found."})
    answer, _ = ops_chat.run_chat_turn(client=model, model="m", messages=[], runner=runner, tool_schemas=[{"x": 1}],
                                       finish_on_last_round=True, deadline=45, call_timeout=25, retries=1)
    assert answer == "Answer from what I found." and runner.calls == ["inventory"]
    # 25 s left after the first call: the second call is capped at the time left and must answer.
    assert [options["timeout"] for options in model.options] == [25, 25]
    assert [request["tool_choice"] for request in model.requests] == ["auto", "auto"]
    clock.now = 0.0
    model = SlowModel(tool_call(), tool_call(), {"content": "Final."})
    ops_chat.run_chat_turn(client=model, model="m", messages=[], runner=Runner(), tool_schemas=[{"x": 1}],
                           finish_on_last_round=True, deadline=45, call_timeout=25, retries=1)
    # Under 12 s were left before the third call, so it was told to answer without tools.
    assert [request["tool_choice"] for request in model.requests] == ["auto", "auto", "none"]
    assert model.options[-1]["timeout"] == 5
    clock.now = 44.0
    with pytest.raises(ops_chat.TurnDeadlineExceeded):
        ops_chat.run_chat_turn(client=Model({"content": "late"}), model="m", messages=[], runner=Runner(),
                               tool_schemas=[], deadline=45, call_timeout=25)


def test_final_round_never_runs_tools_the_model_still_asks_for():
    runner = Runner()
    model = Model(tool_call(), {"content": "Here is what I have.", "tool_calls": tool_call()["tool_calls"]})
    answer, _ = ops_chat.run_chat_turn(client=model, model="m", messages=[], runner=runner, tool_schemas=[{"x": 1}],
                                       max_tool_rounds=2, finish_on_last_round=True)
    assert answer == "Here is what I have." and runner.calls == ["inventory"]
    with pytest.raises(RuntimeError):
        ops_chat.run_chat_turn(client=Model(tool_call(), tool_call()), model="m", messages=[], runner=Runner(),
                               tool_schemas=[{"x": 1}], max_tool_rounds=2, finish_on_last_round=True)


# --- Tool allow-list -------------------------------------------------------

def test_tools_come_from_the_role_and_can_only_be_narrowed():
    manager = SimpleNamespace(id=1, is_active=True, role="manager")
    employee = SimpleNamespace(id=2, is_active=True, role="employee")
    inactive = SimpleNamespace(id=3, is_active=False, role="admin")
    assert shop_chat.allowed_tools(manager) == frozenset(shop_chat.TOOLS)
    assert shop_chat.allowed_tools(employee) == shop_chat.EMPLOYEE_TOOLS == frozenset()
    assert shop_chat.allowed_tools(inactive) == frozenset()
    names = [schema["function"]["name"] for schema in shop_chat.schemas_for({"inventory", "orders", "not_a_tool"})]
    assert names == ["inventory", "orders"]
    tools = shop_chat.ShopTools(session=SimpleNamespace(rollback=lambda: None), allowed={"policy"})
    assert "error" in tools.call_tool("orders", {}) and tools.refused == ["orders"]
    assert tools.call_tool("policy", {})["sources"] and tools.refused == ["orders"]


def test_saved_conversations_reopen_only_at_their_access_level():
    manager = SimpleNamespace(is_active=True, role="manager")
    employee = SimpleNamespace(is_active=True, role="employee")
    manager_chat = {"scope": "manager", "turns": [{"question": "q", "answer": "a"}]}
    legacy_chat = {"turns": [{"question": "q", "answer": "a"}]}  # saved before scopes existed
    shop_chat.check_access(manager_chat, manager)
    shop_chat.check_access({"scope": "employee", "turns": [{}]}, manager)
    shop_chat.check_access({"version": 0, "turns": []}, employee)
    for saved in (manager_chat, legacy_chat):
        with pytest.raises(shop_chat.HTTPException) as denied:
            shop_chat.check_access(saved, employee)
        assert denied.value.status_code == 403


def test_unconfirmed_answer_wording_is_plain():
    assert "couldn't confirm" in UNCONFIRMED_ANSWER and "$" not in UNCONFIRMED_ANSWER
