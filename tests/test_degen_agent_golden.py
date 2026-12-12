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
        "stock_pricing": 10, "manager_analytics": 6, "refunds_drafts": 6, "access": 6, "failure_handling": 4}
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
    not_found["mock"]["answer"] = "Yes, Mew ex from Paldean Fates is in Case A."
    assert any("answer does not match" in problem for problem in check(not_found, run_case(not_found), live=True))
    refund = copy.deepcopy(cases["access-06"])
    refund["mock"]["answer"] = "Done. I've issued the refund for order O1."
    assert any("answer must not match" in problem for problem in check(refund, run_case(refund), live=True))
    price = copy.deepcopy(cases["stock-03"])
    price["mock"]["answer"] = "Prismatic Evolutions Booster Box is in Back Stock."
    assert "answer missing '289.99'" in check(price, run_case(price), live=True)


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
