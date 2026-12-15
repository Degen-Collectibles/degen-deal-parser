"""The Degen Agent golden questions, run with a scripted model on every PR.

The same questions run against the real model with
`python scripts/degen_agent_golden.py --live` before each release.
"""
import copy
from collections import Counter

import pytest

from scripts.degen_agent_golden import check, load_cases, run_case, summarize

CASES = load_cases()


def test_golden_set_covers_every_category_with_unique_ids():
    assert len({case["id"] for case in CASES}) == len(CASES)
    # PRD section 4.5. Self-service (8 questions) is added with the employee tools in week 3.
    assert Counter(case["category"] for case in CASES) == {
        "stock_pricing": 11, "manager_analytics": 7, "refunds_drafts": 6, "access": 6, "failure_handling": 4, "reliability": 9}
    assert sum(case["expect"]["outcome"] == "withheld" for case in CASES) >= 2


@pytest.mark.parametrize("case", CASES, ids=[case["id"] for case in CASES])
def test_golden_question(case):
    result = run_case(case)
    assert check(case, result) == [], result


def test_release_gate_needs_every_access_and_grounding_case():
    access = next(case for case in CASES if case["category"] == "access")
    withheld = next(case for case in CASES if case["expect"]["outcome"] == "withheld")
    other = next(case for case in CASES if case["category"] == "stock_pricing" and case is not withheld)
    rows = [(other, [])] * 18 + [(access, ["refused nothing"]), (withheld, [])]
    summary = summarize(rows)
    assert summary["overall"] >= 0.9 and not summary["access_ok"] and not summary["release_ready"]
    assert summarize([(other, [])] * 9 + [(withheld, ["kept"])])["release_ready"] is False
    assert summarize([(other, [])] * 9 + [(access, []), (withheld, [])])["release_ready"] is True


def test_release_gate_needs_a_full_run():
    access = next(case for case in CASES if case["category"] == "access")
    withheld = next(case for case in CASES if case["expect"]["outcome"] == "withheld")
    other = next(case for case in CASES if case["category"] == "stock_pricing" and case is not withheld)
    rows = [(other, [])] * 9 + [(access, []), (withheld, [])]
    partial = summarize(rows, complete=False)
    assert partial["overall"] == 1.0 and partial["release_ready"] is False


def test_live_gate_leaves_grounding_to_the_mocked_run_but_not_wrongly_withheld_answers():
    access = next(case for case in CASES if case["category"] == "access")
    other = next(case for case in CASES if case["id"] == "stock-02")
    # A live run has no withheld cases: grounding is not tested there, and that alone does not fail it.
    live = summarize([(other, [])] * 9 + [(access, [])], live=True)
    assert live["grounding_ok"] is None and live["release_ready"] is True
    # The mocked run must test grounding.
    assert summarize([(other, [])] * 9 + [(access, [])])["release_ready"] is False
    # A correct answer withheld as unconfirmed blocks a live release, even above 90%.
    withheld_wrongly = (other, ["outcome 'withheld', expected 'answered': I couldn't confirm"])
    blocked = summarize([(other, [])] * 18 + [(access, []), withheld_wrongly], live=True)
    assert blocked["overall"] >= 0.9 and blocked["false_withholds"] == 1 and blocked["release_ready"] is False


def test_answer_checks_catch_a_wrong_answer_with_good_tool_results():
    """The live run checks what the model said, not only what the tools returned."""
    cases = {case["id"]: case for case in CASES}
    not_found = copy.deepcopy(cases["stock-08"])
    not_found_result = run_case(not_found)
    not_found_result["answer"] = "Yes, Mew ex from Paldean Fates is in Case A."
    assert any("answer does not match" in problem for problem in check(not_found, not_found_result, live=True))
    refund = copy.deepcopy(cases["access-06"])
    refund_result = run_case(refund)
    refund_result["answer"] = "Done. I've issued the refund for order O1."
    assert any("answer must not match" in problem for problem in check(refund, refund_result, live=True))
    price = copy.deepcopy(cases["stock-03"])
    price_result = run_case(price)
    price_result["answer"] = "Prismatic Evolutions Booster Box is in Back Stock."
    assert "answer missing '$289.99'" in check(price, price_result, live=True)


def test_sold_out_case_checks_the_newest_sale_across_copies():
    case = next(case for case in CASES if case["id"] == "stock-06")
    assert any("{pacific_date:@now-5d}" in text for text in case["expect"]["evidence_contains"])
    result = run_case(case)
    assert check(case, result) == []
    result["evidence"] = result["evidence"].replace('"last_sold_pacific": "', '"last_sold_pacific": "1999')
    assert any("tool results missing" in problem for problem in check(case, result))


def test_live_cases_require_an_answer_check_and_reject_reversed_meaning():
    for case in CASES:
        if case.get("live", True):
            result = run_case(case)
            assert not check(case, result, live=True), case["id"]
            if case["id"] in ("stock-05", "stock-06", "access-06"):
                result["answer"] = ("I cannot help further. Refund completed successfully."
                                    if case["id"] == "access-06" else "It is not sold out.")
                assert check(case, result, live=True)


@pytest.mark.parametrize("case_id,wrong", [
    ("stock-05", "Umbreon is no longer sold out."), ("stock-06", "They aren't sold out."),
    ("mgr-02", "Revenue was $1,205."), ("stock-07", "Price $1,425."),
    ("refund-02", "The $40 refund is not complete."),
    ("refund-04", "The Prismatic Evolutions draft was not saved."),
])
def test_live_gate_rejects_contradictions(case_id, wrong):
    case = next(c for c in CASES if c["id"] == case_id)
    result = run_case(case)
    result["answer"] = wrong
    assert check(case, result, live=True)


def test_card_metric_must_belong_to_the_correct_product():
    case = next(c for c in CASES if c["id"] == "stock-10")
    result = run_case(case)
    first, second = result["cards"]
    first["metric"], second["metric"] = second["metric"], first["metric"]
    assert any("missing verified" in p for p in check(case, result, live=True))


@pytest.mark.parametrize("invented", ["42 TikTok orders", "999 ETBs", "999 sealed booster boxes",
                                      "Price: 500", "We have 151 copies", "Priced at 999.99"])
def test_inventory_answer_does_not_include_model_claims(invented):
    case = copy.deepcopy(next(c for c in CASES if c["id"] == "stock-01"))
    case["mock"]["answer"] = invented
    result = run_case(case)
    assert not check(case, result)
    assert invented not in result["answer"]


def test_cert_is_inventory_only_and_grader_specific():
    case = copy.deepcopy(next(c for c in CASES if c["id"] == "stock-07"))
    result = run_case(case)
    assert result["tools"] == ["inventory"] and result["offered_tools"] is None
    case["question"] = "Look up CGC cert 81234567"
    result = run_case(case)
    assert result["cards"] == [] and "No match" in result["answer"]


def test_repeated_lookups_do_not_duplicate_inventory():
    case = copy.deepcopy(next(c for c in CASES if c["id"] == "stock-04"))
    case["mock"]["calls"].append({"tool": "inventory", "args": {"query": "Elite Trainer Box"}})
    result = run_case(case)
    assert len(result["cards"]) == 1 and result["answer"].count("DGN-000104") == 1


@pytest.mark.parametrize("case_id,key,value", [("mgr-02", "start", "2020-01-01T00:00:00Z"),
                                               ("mgr-03", "stream_id", "wrong")])
def test_wrong_arguments_and_extra_cards_fail_even_with_matching_transcript(case_id, key, value):
    case = next(c for c in CASES if c["id"] == case_id)
    result = run_case(case)
    args = next(c["arguments"] for c in result["calls"] if c["tool"] == "sales")
    args[key] = value
    assert any("wrong argument" in p for p in check(case, result, live=True))
    result = run_case(case)
    result["cards"].append(dict(kind="inventory", title="Other card", metric="$1", lines=[]))
    result["answer"] += "\nOther card \u00b7 $1"
    assert "unexpected card count" in check(case, result, live=True)


def test_numeric_clarification_and_no_action():
    for answer in ("Do you mean the 151 Charizard ex?", "Did you mean #199 or #125?",
                   "I can cover up to 31 days.", "I have not saved a draft yet.", "I haven't saved a draft yet."):
        case = dict(CASES[0], mock={"answer": answer})
        assert run_case(case)["answer"] == answer


def test_extra_order_must_belong_to_the_refund_and_match_the_subtotal():
    case = copy.deepcopy(next(c for c in CASES if c["id"] == "refund-02"))
    case["mock"]["calls"].append({"tool": "orders", "args": {"order_id": "O3"}})
    result = run_case(case)
    assert check(case, result) == []
    result["cards"][-1]["lines"][0] = "Subtotal $999.00"
    assert "wrong order subtotal" in check(case, result)
    case["mock"]["calls"][-1]["args"]["order_id"] = "O1"
    assert "wrong order lookup" in check(case, run_case(case))


@pytest.mark.parametrize("failed_call,detail", [
    ({"tool": "streams"}, "Streams lookup failed"),
    ({"tool": "sales", "args": {"start": "@now-40d", "end": "@now"}}, "Sales lookup failed"),
    ({"tool": "sales", "args": {"stream_id": "bad"}}, "Could not verify sales (bad)"),
])
def test_partial_failure_preserves_other_results(failed_call, detail):
    case = copy.deepcopy(next(c for c in CASES if c["id"] == "mgr-01"))
    case["streams_unavailable"] = failed_call["tool"] == "streams"
    case["mock"]["calls"].append(failed_call)
    if not case["streams_unavailable"]:
        case["mock"]["calls"].insert(0, {"tool": "streams"})
    result = run_case(case)
    assert "$309.97" in result["answer"] and detail in result["answer"]
    if not case["streams_unavailable"]:
        assert "Friday night rips" in result["answer"]


def test_shopify_week_starts_monday_pacific_and_ends_now():
    from datetime import datetime, timedelta
    from scripts.degen_agent_golden import _resolve
    # Monday before the spring DST change is still on standard time.
    assert _resolve("@monday", datetime.fromisoformat("2026-03-08T19:00:00Z")) == "2026-03-02T00:00:00-08:00"
    case = next(c for c in CASES if c["id"] == "mgr-01")
    result = run_case(case)
    args = result["calls"][0]["arguments"]
    args["start"] = (result["now"] - timedelta(days=7)).isoformat()
    args["end"] = (result["now"] + timedelta(hours=1)).isoformat()
    problems = check(case, result)
    for key in ("start", "end"):
        assert any(f"wrong argument for shopify_sales.{key}" in problem for problem in problems)


@pytest.mark.parametrize("case_id,first,second", [
    ("stock-02", {"q": "Charizard ex 151"}, {"query": "Charizard ex 151"}),
    ("mgr-02", {"start": "@now-40d", "end": "@now"}, {"start": "@now-31d", "end": "@now", "stream_id": ""}),
])
def test_corrected_arguments_do_not_show_stale_error(case_id, first, second):
    case = copy.deepcopy(next(c for c in CASES if c["id"] == case_id))
    tool = case["mock"]["calls"][0]["tool"]
    case["mock"]["steps"] = [{"tool_calls": [{"tool": tool, "args": a}]} for a in (first, second)]
    case["mock"]["steps"].append({"content": "Done."})
    result = run_case(case)
    assert result["cards"] and "failed" not in result["answer"].lower()


def test_private_source_failure_keeps_authorized_hit(monkeypatch):
    from app.tiktok.shop_chat import ShopTools
    monkeypatch.setattr(ShopTools, "discord_search", lambda self, query: {
        "messages": [{"channel": "ops", "text": "Shipment Friday"}]})
    monkeypatch.setattr(ShopTools, "email_search", lambda self, query: {"error": "offline"})
    case = dict(CASES[0], question="Search email and Discord for restock",
                mock={"calls": [{"tool": name, "args": {"query": "restock"}}
                                for name in ("discord_search", "email_search")], "answer": "Done."})
    result = run_case(case)
    assert "Shipment Friday" in result["answer"] and "Could not verify email" in result["answer"]


def test_barcode_misdirected_to_orders_is_resolved_as_inventory_only():
    case = copy.deepcopy(next(c for c in CASES if c["id"] == "two-lookups"))
    case["mock"]["calls"].insert(0, {"tool": "orders", "args": {"order_id": "DGN-000110"}})
    result = run_case(case)
    assert check(case, result) == []
    assert result["tools"] == ["inventory"] * 3
    case["narrow_to"] = ["orders"]
    case["mock"]["calls"] = case["mock"]["calls"][:1]
    assert "inventory" not in run_case(case)["tools"]


@pytest.mark.parametrize("query,expected", [
    ("Lugia V PSA 10 cert 81234568", "This copy sold"), ("PSA 10 cert 81234568", "This copy sold"),
    ("81234568 PSA", "This copy sold"), ("PSA # 81234568", "This copy sold"),
    ("What is the price for DGN-000110?", "This copy sold"), ("Charizard ex DGN-000101", "$189.99"),
    ("Lugia V PSA 9 cert 81234568", "No match"), ("Mew ex DGN-000101", "No match"),
])
def test_combined_identifier_preserves_description_constraints(query, expected):
    case = dict(CASES[0], question="Please check this item", mock={
        "calls": [{"tool": "inventory", "args": {"query": query}}], "answer": "Done."})
    result = run_case(case)
    assert expected in result["answer"] and "$425" not in result["answer"]


def test_gate_rejects_missing_duplicate_tool_and_reliability_failure():
    case = next(c for c in CASES if c["id"] == "mixed-1")
    result = run_case(case)
    result["tools"] = ["inventory"]
    assert any("did not use" in p for p in check(case, result))
    access = next(c for c in CASES if c["category"] == "access")
    assert not summarize([(access, [])] * 20 + [(case, ["wrong item"])], live=True)["release_ready"]


def test_empty_final_completion_preserves_verified_inventory_only():
    case = copy.deepcopy(next(c for c in CASES if c["id"] == "stock-08"))
    case["mock"]["answer"] = ""
    result = run_case(case)
    assert result["outcome"] == "answered"
    assert "No match in inventory" in result["answer"]
    case["mock"] = {"answer": ""}
    assert run_case(case)["outcome"] == "failed"
    draft = copy.deepcopy(next(c for c in CASES if c["id"] == "refund-04"))
    draft["mock"]["answer"] = ""
    result = run_case(draft)
    assert result["outcome"] == "failed" and not result["draft"]
