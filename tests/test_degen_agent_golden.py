"""The Degen Agent golden questions, run with a scripted model on every PR.

The same questions run against the real model with
`python scripts/degen_agent_golden.py --live` before each release.
"""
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
