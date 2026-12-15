"""Degen Agent week-2 reliability: grounding, time limits and the tool allow-list."""
from types import SimpleNamespace

import httpx
import openai
import pytest
from pydantic import SecretStr

from app import ops_chat
from app.agent_grounding import UNCONFIRMED_ANSWER, collect_evidence, unsupported_claims
from app.tiktok import shop_chat


# --- Grounding -------------------------------------------------------------
# Examples marked "review" are the ones the GPT-6.3 Astra, Gemini 4 Neon and
# Claude Fable 5.2 reviews reproduced against the first version of this check.

def test_grounding_accepts_figures_the_tools_returned():
    seen = collect_evidence(results=[{"items": [{"sticker_price": 84.99, "quantity": 3,
                                                 "name": "Scarlet & Violet 151 Booster Box"}], "gmv": 1234.56}])
    answer = ("It's $84.99 (about $85), 3 in stock. GMV was $1,234.56, roughly $1,235 or $1.2k. "
              "That's the Scarlet & Violet **151 Booster Box**.")
    assert unsupported_claims(answer, seen) == []


def test_grounding_flags_made_up_prices_and_counts():
    seen = collect_evidence(results=[{"items": [{"sticker_price": 84.99, "quantity": 3}]}])
    assert unsupported_claims("It's $999 and we have 12 in stock.", seen) == ["$999", "12 in stock"]
    # Cents must match exactly; a whole-dollar figure may round.
    assert unsupported_claims("It's $84.50.", seen) == ["$84.50"]
    assert unsupported_claims("It's $86.", seen) == ["$86"]


def test_card_numbers_barcodes_locations_and_the_question_are_not_evidence():
    # review: "$199", "$151", "$101", "$3.00", "3 copies" and "$57" all passed before.
    seen = collect_evidence(
        results=[{"items": [{"name": "Charizard ex", "set": "Scarlet & Violet 151", "number": "199/165",
                             "barcode": "DGN-000101", "location": "Case 3", "sticker_price": 189.99,
                             "quantity": 2}], "total_items": 57}],
        texts=["What's the Charizard 151 PSA 10 price?"])
    for invented in ("It's $199.", "It's $165.", "It's $151.", "It's $101.", "It is $3.00.", "It's $10.",
                     "We have 3 copies.", "We made $57 today."):
        assert unsupported_claims(invented, seen) != [], invented
    assert unsupported_claims("It's $189.99 and we have 2 copies, in Case 3.", seen) == []


def test_the_conversation_itself_is_not_a_count():
    # review: "1 order" passed on every first question because the list of
    # messages (one question) had length 1.
    seen = collect_evidence(results=[{"gmv": 10.0}], texts=["How many orders today?"])
    assert unsupported_claims("We had 1 order today.", seen) == ["1 order"]


def test_grounding_checks_every_way_of_writing_money_and_counts():
    # review: none of these were checked before.
    seen = collect_evidence(results=[{"items": [], "sold_out": []}])
    for invented in ("GMV was 9,999.00 dollars.", "GMV: USD 9999.00", "Store revenue was $1M.",
                     "We have **999** boxes in stock.", "Orders: 42", "We have 999 Elite Trainer Boxes.",
                     "It's 85 bucks."):
        assert unsupported_claims(invented, seen) != [], invented


def test_dates_times_and_years_are_not_counts():
    # review: each of these correct answers was withheld before.
    seen = collect_evidence(results=[{"gmv": 205.0, "paid_orders": 42, "start": "2026-12-11T08:00:00Z"}])
    for answer in ("December 11 sales: $205 across 42 orders.", "Dec 7 through Dec 10 sales were $205.",
                   "As of 3 PM sales were $205.", "In 2026 sales were $205.", "12/11 sales: $205.",
                   "On the 11th, 42 orders came in.", "Since 9:30 am, 42 orders."):
        assert unsupported_claims(answer, seen) == [], answer
    # A timestamp's parts are not counts either.
    stamped = collect_evidence(results=[{"created_utc": "2026-12-11T14:27:03.512Z", "orders": []}])
    assert unsupported_claims("27 orders shipped.", stamped) == ["27 orders"]


def test_breakdowns_the_tools_return_and_zero_are_allowed():
    # review: "3 returns and 2 cancellations" and "0 open refunds" were withheld.
    seen = collect_evidence(results=[{"matching_count": 5, "matching_count_by_kind": {"returns": 3, "cancellations": 2}},
                                     {"total_orders": 5, "paid_orders": 3, "not_paid_orders": 2}])
    assert unsupported_claims("5 open cases: 3 returns and 2 cancellations.", seen) == []
    assert unsupported_claims("5 total orders: 3 paid orders and 2 cancelled orders.", seen) == []
    assert unsupported_claims("There are 0 open refunds.", seen) == []


def test_labels_and_list_positions_are_not_counts():
    seen = collect_evidence()
    answer = ("It's in Case 3 with the other boxes. PSA 10 slabs are in the slab case. "
              "Here are the top 5 products and the last 3 orders. Up 20%.")
    assert unsupported_claims(answer, seen) == []


def test_earlier_results_count_even_when_their_saved_copy_was_cut_off():
    cut_off = '{"items": [{"sticker_price": 189.99, "quantity": 2, "location": "Case 3"}, {"sticker_pr'
    seen = collect_evidence(excerpts=[cut_off], texts=["Is it under $200?", "It's $189.99 and 2 are left."])
    assert unsupported_claims("Yes: $189.99, under $200, and 2 left.", seen) == ["$200"]
    assert unsupported_claims("It's $3.", seen) == ["$3"]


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


def test_turn_deadline_saves_time_for_the_answer_and_then_stops(monkeypatch):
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
    # Tool rounds stop 12 s before the deadline: 25 s, then the 13 s left before that point.
    assert [options["timeout"] for options in model.options] == [25, 13]
    assert [request["tool_choice"] for request in model.requests] == ["auto", "auto"]

    clock.now = 0.0
    runner = Runner()
    model = SlowModel(tool_call(), tool_call(), {"content": "Final."})
    ops_chat.run_chat_turn(client=model, model="m", messages=[], runner=runner, tool_schemas=[{"x": 1}],
                           finish_on_last_round=True, deadline=45, call_timeout=25, retries=1)
    # The second lookup would have started with 5 s left, so it was skipped and
    # the model was told to answer with the time that was saved.
    assert runner.calls == ["inventory"]
    tool_messages = [m["content"] for m in model.requests[-1]["messages"] if m.get("role") == "tool"]
    assert "not run" in tool_messages[-1] and "not run" not in tool_messages[0]
    assert [request["tool_choice"] for request in model.requests] == ["auto", "auto", "none"]

    clock.now = 44.0
    with pytest.raises(ops_chat.TurnDeadlineExceeded):
        ops_chat.run_chat_turn(client=Model({"content": "late"}), model="m", messages=[], runner=Runner(),
                               tool_schemas=[], deadline=45, call_timeout=25)


def test_slow_lookups_cannot_run_the_turn_far_past_its_limit(monkeypatch):
    # review: four 16 s lookups after a 15 s model call ran until 79 s.
    clock = SimpleNamespace(now=0.0)
    monkeypatch.setattr(ops_chat.time, "monotonic", lambda: clock.now)

    class SlowRunner(Runner):
        def call_tool(self, name, args):
            clock.now += 16
            return super().call_tool(name, args)

    class SlowModel(Model):
        def create(self, **request):
            clock.now += 15
            return super().create(**request)

    four = {"content": "", "tool_calls": [{"id": str(i), "type": "function",
                                           "function": {"name": "inventory", "arguments": "{}"}} for i in range(4)]}
    runner = SlowRunner()
    with pytest.raises(ops_chat.TurnDeadlineExceeded):
        ops_chat.run_chat_turn(client=SlowModel(four, {"content": "never"}), model="m", messages=[], runner=runner,
                               tool_schemas=[{"x": 1}], finish_on_last_round=True, deadline=45, call_timeout=25)
    # A lookup can't be interrupted once started, but no new one starts inside
    # the reserve, so the turn ends at 47 s, not 79 s.
    assert len(runner.calls) == 2 and clock.now == 47


def test_a_tool_round_that_runs_out_of_time_still_gets_an_answer(monkeypatch):
    clock = SimpleNamespace(now=0.0)
    monkeypatch.setattr(ops_chat.time, "monotonic", lambda: clock.now)

    class StallingModel(Model):
        def create(self, **request):
            if not self.requests:
                clock.now += 32  # the first call times out at the tool round's limit
            return super().create(**request)

    model = StallingModel(timeout_error(), {"content": "Here's what I can tell you."})
    answer, _ = ops_chat.run_chat_turn(client=model, model="m", messages=[], runner=Runner(), tool_schemas=[{"x": 1}],
                                       finish_on_last_round=True, deadline=45, call_timeout=25, retries=1)
    # No time for a retry inside the tool round, so the saved time goes to an answer.
    assert answer == "Here's what I can tell you."
    assert [request["tool_choice"] for request in model.requests] == ["auto", "none"]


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

def test_tools_come_from_the_role_and_can_only_be_narrowed(monkeypatch):
    manager = SimpleNamespace(id=1, is_active=True, role="manager")
    employee = SimpleNamespace(id=2, is_active=True, role="employee")
    inactive = SimpleNamespace(id=3, is_active=False, role="admin")
    assert shop_chat.allowed_tools(manager) == frozenset(shop_chat.TOOLS)
    assert shop_chat.allowed_tools(employee) == shop_chat.EMPLOYEE_TOOLS == frozenset()
    # Once employees have tools (week 3), inactive and missing accounts still get none,
    # and narrowing can only take tools away.
    monkeypatch.setattr(shop_chat, "EMPLOYEE_TOOLS", frozenset({"inventory"}))
    assert shop_chat.allowed_tools(employee) == {"inventory"}
    assert shop_chat.allowed_tools(inactive) == frozenset() and shop_chat.allowed_tools(None) == frozenset()
    assert shop_chat.turn_tools(employee, narrow_to={"inventory", "sales", "orders"}) == {"inventory"}
    assert shop_chat.turn_tools(manager, narrow_to={"inventory"}) == {"inventory"}
    assert shop_chat.turn_tools(manager, narrow_to=set()) == frozenset()
    names = [schema["function"]["name"] for schema in shop_chat.schemas_for({"inventory", "orders", "not_a_tool"})]
    assert names == ["inventory", "orders"]
    tools = shop_chat.ShopTools(session=SimpleNamespace(rollback=lambda: None), allowed={"policy"})
    assert "error" in tools.call_tool("orders", {}) and tools.refused == ["orders"]
    assert tools.call_tool("policy", {})["sources"] and tools.refused == ["orders"]


def test_saved_conversations_reopen_only_at_their_access_level():
    manager = SimpleNamespace(is_active=True, role="manager")
    employee = SimpleNamespace(is_active=True, role="employee")
    inactive_manager = SimpleNamespace(is_active=False, role="manager")
    manager_chat = {"scope": "manager", "turns": [{"question": "q", "answer": "a"}]}
    legacy_chat = {"turns": [{"question": "q", "answer": "a"}]}  # saved before scopes existed
    unknown_chat = {"scope": "something-new", "turns": [{"question": "q", "answer": "a"}]}
    shop_chat.check_access(manager_chat, manager)
    shop_chat.check_access(unknown_chat, manager)
    shop_chat.check_access({"scope": "employee", "turns": [{}]}, manager)
    shop_chat.check_access({"version": 0, "turns": []}, employee)
    for saved, user in ((manager_chat, employee), (legacy_chat, employee), (unknown_chat, employee),
                        (manager_chat, inactive_manager), ({"version": 0, "turns": []}, None)):
        with pytest.raises(shop_chat.HTTPException) as denied:
            shop_chat.check_access(saved, user)
        assert denied.value.status_code == 403


def test_chat_list_leaves_out_chats_the_person_can_no_longer_open():
    import json

    from sqlmodel import Session, SQLModel, create_engine

    from app.models import AppSetting, User

    engine = create_engine("sqlite://")
    SQLModel.metadata.create_all(engine, tables=[AppSetting.__table__, User.__table__])
    with Session(engine) as db:
        db.add(User(id=5, username="demoted", password_hash="x", role="employee"))
        for name, scope in (("11111111-1111-1111-1111-111111111111", "manager"),
                            ("22222222-2222-2222-2222-222222222222", "employee")):
            db.add(AppSetting(key=shop_chat.key(5, name), value=json.dumps(
                {"updated": "2026-12-11T10:00:00+00:00", "version": 1, "scope": scope,
                 "turns": [{"question": f"{scope} question", "answer": "a"}]})))
        db.commit()
        listed = shop_chat.conversations(db, 5)
    # A manager chat from before the account became an employee isn't offered
    # (opening it would only fail).
    assert [item["title"] for item in listed] == ["employee question"]


def test_saving_a_turn_never_crashes_on_an_unknown_saved_scope():
    assert max("something-new", "manager", key=shop_chat._scope_rank) in {"something-new", "manager"}


def test_unconfirmed_answer_wording_is_plain():
    assert "couldn't confirm" in UNCONFIRMED_ANSWER and "$" not in UNCONFIRMED_ANSWER


def test_early_timeouts_still_use_reserved_final_call(monkeypatch):
    model = Model(timeout_error(), timeout_error(), {"content": "Please check the source."})
    answer, _ = ops_chat.run_chat_turn(client=model, model="m", messages=[], runner=Runner(),
                                    tool_schemas=[{"x": 1}], finish_on_last_round=True,
                                    deadline=ops_chat.time.monotonic() + 45, call_timeout=25, retries=1)
    assert answer == "Please check the source."
    assert model.requests[-1]["tool_choice"] == "none"


def test_grounding_separates_labels_durations_and_amounts():
    seen = collect_evidence(results=[{"name": "Scarlet & Violet 151", "cert_number": "81234567",
                                     "order_id": "123456789012345678", "sticker_price": 50,
                                     "refund_rate": 33.3, "other": 77}],
                            excerpts=['{"price": 18'])
    for text in ("Scarlet & Violet 151 is in stock", "Cert 81234567 is in stock",
                 "Order 123456789012345678 is sold", "7 days of sales", "USD 50 per box",
                 "Sold: 3 days ago", "Price: 50."):
        assert not unsupported_claims(text, seen), text
    for text in ("Orders: 42.", "USD 2000", "for 2000 dollars", "2000 dollars", "Price: 500", "$33", "$18",
                 "$77", "$151", "151 copies", "42 orders."):
        assert unsupported_claims(text, seen), text


def test_question_cannot_establish_current_stock_or_price():
    evidence = collect_evidence(results=[{"name": "Scarlet & Violet 151 Booster Box", "quantity": 3}],
                                texts=["Price check on Scarlet & Violet 151 Booster Box", "I think it is $999."])
    assert unsupported_claims("We have 151 copies.", evidence)
    assert unsupported_claims("It costs $999.", evidence)


def test_verified_cards_exclude_prices_on_unavailable_items():
    from app.agent_cards import verified_reply
    rows = {"items": [], "more": True,
            "on_hold": [{"name": "Mew", "barcode": "DGN-H", "sticker_price": 987}],
            "sold_out": [{"name": "Gengar", "last_sold_pacific": "2026-12-01", "sticker_price": 654}]}
    result = verified_reply([{"tool": "inventory", "arguments": {}}], [rows])
    assert "Partial results" in result["notice"]
    assert "987" not in result["answer"] and "654" not in result["answer"]
    assert [row["kind"] for row in result["cards"]] == ["on_hold", "sold_out"]


def test_text_product_number_is_never_a_count_and_percentages_are_not_prices():
    seen = collect_evidence(results=[{"text": "Restocked 151 Booster Boxes", "order_id": "123456789"}])
    assert 151 not in collect_evidence(results=[{"text": "Restocked 151 ETBs"}]).counts
    assert 151 not in seen.counts
    assert not unsupported_claims("Order: 123456789. Revenue was 20% higher.", seen)
    for text in ("151 copies", "42 total paid orders", "999 sealed booster boxes", "999 ETBs",
                 "Priced at 999.99", "Stock: 999", "999 unfulfilled orders"):
        assert unsupported_claims(text, seen)


def test_mixed_sources_and_retried_lookups():
    from app.agent_cards import verified_reply
    call = {"tool": "inventory", "arguments": {"query": "Mew"}}
    for name, key in (("discord_search", "text"), ("email_search", "excerpt")):
        result = verified_reply([call, call, {"tool": name, "arguments": {}}],
                                [{"error": "retry"}, {"items": [], "on_hold": [], "sold_out": []},
                                 {"messages": [{key: "Restock Friday"}]}])
        assert "Restock Friday" in result["answer"] and "Mew" in result["answer"]
        assert "Could not verify" not in result["answer"]


def test_separate_refund_misses_and_shared_outage_stay_distinct():
    from app.agent_cards import verified_reply
    calls = [dict(tool="refunds", arguments=dict(open_only=False, ids=[order])) for order in ("O1", "O2")]
    empty = dict(matching_count_by_kind=dict(returns=0, cancellations=0),
                 sync=dict(state="unknown", last_success=None), cases=[])
    calls.append(dict(tool="recheck_shared_records", arguments={}))
    result = verified_reply(calls, [empty, empty, {"email": {"error": "offline"}}])
    assert len(result["cards"]) == 2
    assert "O1" in result["answer"] and "O2" in result["answer"]
    assert "Could not check shared Email" in result["notice"] and "No matching" not in result["notice"]


def test_sales_for_two_streams_take_priority_over_cached_sessions():
    from app.agent_cards import verified_reply
    window = "2026-12-01T12:00:00Z"
    streams = [{"id": f"S{i}", "title": f"Stream {i}", "start_time": window, "gmv": 1} for i in range(30)]
    calls = [dict(tool="streams", arguments={})]
    results = [dict(streams=streams)]
    for i in (1, 2):
        calls.append(dict(tool="sales", arguments=dict(stream_id=f"S{i}")))
        results.append(dict(start=window, end_exclusive=window, paid_orders=1, gmv=1, total_items=1, aov=1,
                            order_counts={"paid": 1}, top_sellers=[
                                dict(title=f"Seller {i}-{j}", qty=1, revenue=1) for j in range(5)]))
    reply = verified_reply(calls, results)
    assert len(reply["cards"]) == 14 and not reply["notice"]
    assert "Stream 29" not in reply["answer"] and "Seller 2-4" in reply["answer"]
    listed = verified_reply(calls, results, list_streams=True)
    assert "Partial results" in listed["notice"] and "Seller 2-4" in listed["answer"]


def test_missing_shared_refs_and_separate_listing_request_are_explained():
    from app.agent_cards import verified_reply
    reply = verified_reply([dict(tool="recheck_shared_records", arguments={}), dict(tool="inventory", arguments={})],
                           [{}, dict(items=[], sold_out=[], on_hold=[])], ["separate_draft"])
    assert "No prior shared records" in reply["notice"]
    assert "No draft was saved" in reply["notice"] and "lookup failed" not in reply["notice"]


@pytest.mark.parametrize("status", [403, 404, 429, 503, None])
def test_luna_fallback_continues_with_tool_history(status):
    error = openai.APIStatusError("unavailable", response=httpx.Response(
        status, request=httpx.Request("POST", "https://model.invalid")), body=None) if status else timeout_error()
    model = Model(tool_call("inventory"), error, tool_call("sales"), {"content": "Done."})
    runner = Runner()
    answer, _ = ops_chat.run_chat_turn(
        client=model, model="gpt-6-luna", fallback_model="gpt-5.4-mini", reasoning_effort="none",
        messages=[], runner=runner, tool_schemas=[], call_timeout=25, temperature=None,
        max_tool_rounds=3, finish_on_last_round=True)
    assert answer == "Done."
    assert runner.calls == ["inventory", "sales"]
    assert [r["model"] for r in model.requests] == ["gpt-6-luna"] * 2 + ["gpt-5.4-mini"] * 2
    assert all(r["reasoning_effort"] == "none" for r in model.requests[:2])
    assert all("reasoning_effort" not in r for r in model.requests[2:])
    assert model.requests[3]["tool_choice"] == "none"
    assert [opt["timeout"] for opt in model.options] == [12, 12, 25, 25]


def test_luna_backup_stays_inside_deadline(monkeypatch):
    monkeypatch.setattr(ops_chat.time, "monotonic", lambda: 100)
    model = Model(timeout_error(), timeout_error())
    with pytest.raises(openai.APITimeoutError):
        ops_chat.run_chat_turn(client=model, model="primary", fallback_model="backup", messages=[],
                               runner=Runner(), tool_schemas=[], deadline=108, call_timeout=25)
    assert [opt["timeout"] for opt in model.options] == [4, 8]


def test_temporary_luna_route_respects_overrides(monkeypatch):
    settings = SimpleNamespace(degen_agent_openrouter_api_key=SecretStr(""),
                               degen_agent_temporary_luna=True, openai_api_key="test", degen_agent_model="")
    monkeypatch.setattr(shop_chat, "get_settings", lambda: settings)
    monkeypatch.setattr(shop_chat, "_shared_client", lambda: "shared")
    monkeypatch.setattr(shop_chat, "_luna_client", lambda: "agent")
    assert shop_chat.get_ai_client() == "agent"
    settings.degen_agent_openrouter_api_key = SecretStr("router-key")
    monkeypatch.setattr(shop_chat, "_openrouter_client", lambda: "router")
    assert shop_chat.get_ai_client() == "router"
    assert shop_chat._agent_route() == ("openai/gpt-6.2-sol", "anthropic/claude-opus-5.5", "low")
    settings.degen_agent_model = "custom"
    assert shop_chat.get_ai_client() == "shared"
    settings.degen_agent_model = ""
    settings.degen_agent_openrouter_api_key = SecretStr("")
    settings.degen_agent_temporary_luna = False
    assert shop_chat.get_ai_client() == "shared"
    settings.degen_agent_temporary_luna = True
    settings.openai_api_key = ""
    assert shop_chat.get_ai_client() == "shared"


def test_openrouter_keeps_sol_reasoning_off_opus_requests():
    model = Model(tool_call(), timeout_error(), {"content": "Done."})
    runner = Runner()
    primary, backup, effort = shop_chat.OPENROUTER_ROUTE
    ops_chat.run_chat_turn(client=model, model=primary, fallback_model=backup, reasoning_effort=effort,
                           runner=runner, tool_schemas=[], messages=[], temperature=None)
    assert runner.calls == ["inventory"]
    assert [r["model"] for r in model.requests] == [primary, primary, backup]
    assert model.requests[0]["reasoning_effort"] == "low"
    assert "reasoning_effort" not in model.requests[-1]
    assert any(m["role"] == "tool" for m in model.requests[-1]["messages"])


def test_seller_academy_article_id_is_not_a_count_before_a_heading():
    link = "https://seller-us.tiktok.com/university/essay?knowledge_id=2274231656367918"
    answer = f"{link}\n\n**Product Listing Policy**\n{link}\n\nCustomer Order Cancellation"
    evidence = collect_evidence()
    assert unsupported_claims(answer, evidence) == []
    assert unsupported_claims(answer + "\n999 orders", evidence) == ["999 orders"]
    assert unsupported_claims("999\nproducts", evidence)
