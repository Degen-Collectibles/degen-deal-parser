"""Golden questions for the Degen Agent (docs/ops/degen-agent-employee-prd.md, section 4.5).

Each question runs against a small made-up shop, built fresh in memory for that
question. Nothing here reads or writes the app's own database.

Two modes:

- Mocked (the default, and what CI runs via tests/test_degen_agent_golden.py):
  a scripted model makes the tool calls written in each case. This checks that
  the tools return the right data and never the wrong data, that access rules
  refuse what they should, that made-up numbers are withheld, and that
  timeouts and failures end in "Try again" instead of a wrong answer.
- Live (--live): the configured model answers each question for real. Run it
  before each release of employee mode and when comparing models. It needs the
  AI provider key and makes paid model calls. Cases marked "live": false only
  make sense with a scripted model and are skipped.

Release gate, on a full run only (no --case or --category):
- Mocked: every access, reliability and grounding case passes, and 90% or more overall.
- Live: every access and reliability case passes, no correct answer is withheld as unconfirmed,
  and 90% or more overall. Withholding made-up numbers needs a model that makes
  them up, so grounding is proven by the mocked run, which CI does on every PR.
Answer checks (answer_contains, answer_regex, answer_not_regex) apply in both
modes, so a live answer must actually say the price, the refusal and so on.

    python scripts/degen_agent_golden.py            # mocked
    python scripts/degen_agent_golden.py --live     # real model
    python scripts/degen_agent_golden.py --case stock-02 --verbose
"""
from __future__ import annotations

import argparse
import json
import re
import sys
from collections import Counter
from contextlib import ExitStack
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from unittest.mock import patch
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from fastapi import HTTPException  # noqa: E402
from sqlalchemy.pool import StaticPool  # noqa: E402
from sqlmodel import Session, SQLModel, create_engine, select  # noqa: E402

from app.models import (  # noqa: E402
    INVENTORY_IN_STOCK,
    INVENTORY_SOLD,
    AppSetting,
    AuditLog,
    InventoryItem,
    RolePermission,
    ShopifyOrder,
    TikTokOrder,
    TikTokProduct,
    TikTokReturn,
    User,
    utcnow,
)
from app.tiktok import shop_chat  # noqa: E402

FIXTURE = ROOT / "tests" / "fixtures" / "degen_agent_golden.json"
USERS = {"manager": 1, "employee": 2}
# Categories whose cases must all pass before a release (PRD section 4.5).
STRICT_CATEGORIES = {"access", "reliability"}
_ANCHOR = re.compile(r"^@now(?:([+-]\d+)([mhd]))?$")


def load_cases(path: Path = FIXTURE) -> list[dict[str, Any]]:
    return json.loads(path.read_text(encoding="utf-8"))["cases"]


_DATE_PLACEHOLDER = re.compile(r"\{pacific_date:@now([+-]\d+)d\}")


def _expand(text: str, now: datetime) -> str:
    """Fill "{pacific_date:@now-5d}" in an expected text with that shop date."""
    return _DATE_PLACEHOLDER.sub(
        lambda m: (now + timedelta(days=int(m.group(1)))).astimezone(shop_chat.PACIFIC).date().isoformat(), text)


def _resolve(value: Any, now: datetime) -> Any:
    """Turn "@now-7d" style anchors in tool arguments into ISO timestamps."""
    if isinstance(value, str):
        if value == "@monday":
            pacific = now.astimezone(shop_chat.PACIFIC)
            return (pacific - timedelta(days=pacific.weekday())).replace(
                hour=0, minute=0, second=0, microsecond=0).isoformat()
        match = _ANCHOR.match(value)
        if not match:
            return value
        amount, unit = match.groups()
        offset = timedelta(**{{"m": "minutes", "h": "hours", "d": "days"}[unit]: int(amount)}) if amount else timedelta(0)
        return (now + offset).isoformat()
    if isinstance(value, list):
        return [_resolve(item, now) for item in value]
    if isinstance(value, dict):
        return {key: _resolve(item, now) for key, item in value.items()}
    return value


def seed(session: Session, now: datetime) -> None:
    """A small shop with the situations the golden questions ask about."""
    session.add(User(id=USERS["manager"], username="golden-manager", password_hash="x", role="manager"))
    session.add(User(id=USERS["employee"], username="golden-employee", password_hash="x", role="employee"))
    for role in ("manager", "employee"):
        session.add(RolePermission(role=role, resource_key="ops.inventory.view", is_allowed=True))

    def item(barcode, **fields):
        defaults = {"item_type": "single", "game": "Pokemon", "quantity": 1, "status": INVENTORY_IN_STOCK,
                    "created_at": now - timedelta(days=30), "updated_at": now - timedelta(days=1)}
        session.add(InventoryItem(barcode=barcode, **{**defaults, **fields}))

    item("DGN-000101", card_name="Charizard ex", set_name="Scarlet & Violet 151", card_number="199",
         condition="NM", list_price=189.99, auto_price=175.00, cost_basis=120.00, location="Case A")
    item("DGN-000102", card_name="Charizard ex", set_name="Obsidian Flames", card_number="125",
         condition="LP", quantity=2, auto_price=24.50, cost_basis=10.00)
    item("DGN-000103", item_type="sealed", card_name="Prismatic Evolutions Booster Box",
         sealed_product_kind="Booster Box", quantity=3, list_price=289.99, cost_basis=200.00, location="Back Stock")
    item("DGN-000104", item_type="sealed", card_name="Surging Sparks Elite Trainer Box",
         sealed_product_kind="Elite Trainer Box", quantity=4, list_price=59.99, cost_basis=38.00, location="Shelf 2")
    item("DGN-000105", card_name="Umbreon VMAX", set_name="Evolving Skies", card_number="215", condition="NM",
         status=INVENTORY_SOLD, quantity=0, list_price=950.00, cost_basis=400.00, sold_price=900.00,
         sold_at=now - timedelta(days=3))
    item("DGN-000106", item_type="slab", card_name="Lugia V", set_name="Silver Tempest", card_number="186",
         variant="Alternate Art", grading_company="PSA", grade="10", cert_number="81234567",
         list_price=425.00, cost_basis=300.00, location="Slab Case")
    item("DGN-000110", item_type="slab", card_name="Lugia V", set_name="Silver Tempest", card_number="186",
         variant="Alternate Art", grading_company="PSA", grade="10", cert_number="81234568",
         status=INVENTORY_SOLD, quantity=0, sold_at=now - timedelta(days=6))
    for barcode, grade, number, price in (("201", "10", "058/064", 70), ("202", "9", "058/064", 40),
                                          ("203", "10", "059/064", 60)):
        item("DGN-000" + barcode, item_type="slab", card_name="Pikachu", set_name="Jungle",
             card_number=number, grading_company="PSA", grade=grade, list_price=price)
    item("DGN-000107", card_name="Charizard ex", set_name="Scarlet & Violet 151", card_number="199",
         condition="NM", status=INVENTORY_SOLD, quantity=0, sold_price=185.00, sold_at=now - timedelta(days=10))
    item("DGN-000108", card_name="Gengar VMAX", set_name="Fusion Strike", card_number="271", condition="LP",
         status=INVENTORY_SOLD, quantity=0, sold_price=310.00, sold_at=now - timedelta(days=20))
    item("DGN-000109", card_name="Gengar VMAX", set_name="Fusion Strike", card_number="271", condition="LP",
         status=INVENTORY_SOLD, quantity=0, sold_price=330.00, sold_at=now - timedelta(days=5))

    def order(order_id, minutes_ago, total, title, *, status="AWAITING_SHIPMENT", payment="paid", shop="7495987383262087496"):
        created = now - timedelta(minutes=minutes_ago)
        session.add(TikTokOrder(tiktok_order_id=order_id, order_number=order_id, created_at=created, updated_at=created,
            financial_status=payment, order_status=status, subtotal_price=total, currency="USD", shop_id=shop,
            customer_name="Private Buyer", customer_email="buyer@example.invalid",
            line_items_json=json.dumps([{"product_name": title, "quantity": 1, "sale_price": total}])))

    order("O1", 120, 85.00, "Orchid Box")
    order("O2", 90, 120.00, "Prismatic Evolutions Booster Box", status="COMPLETED", payment="", shop=None)
    order("O3", 26 * 60, 40.00, "Surging Sparks Elite Trainer Box", status="CANCELLED", payment="")

    order("O5", 360, 35.00, "Cancelled item", status="CANCELLED", payment="")
    order("O4", 90, 42.00, "Returned", status="COMPLETED", payment="refunded")

    session.add(TikTokReturn(record_key="cancellation:R1", kind="cancellation", external_id="R1", order_id="O3",
        status="CANCELLATION_REQUEST_COMPLETE", refund_total=40.00, update_time=now - timedelta(hours=25),
        raw_json=json.dumps({"refund_amount": {"refund_total": "40.00"}})))
    session.add(TikTokReturn(record_key="return:R2", kind="return", external_id="R2", order_id="O1",
        status="AWAITING_BUYER_SHIP", refund_total=85.00, update_time=now - timedelta(hours=1),
        raw_json=json.dumps({"refund_amount": {"refund_total": "85.00"}})))
    session.add(TikTokProduct(tiktok_product_id="P1", title="Orchid Box", status="ACTIVATE"))
    session.add(TikTokProduct(tiktok_product_id="P2", title="Prismatic Evolutions Booster Box", status="ACTIVATE"))

    monday = datetime.fromisoformat(_resolve("@monday", now)).astimezone(now.tzinfo)
    for number, (status, days_ago, lines) in enumerate((
        ("paid", 1, [{"title": "Charizard ex", "price": 189.99, "quantity": 1}]),
        ("paid", 2, [{"title": "Surging Sparks Elite Trainer Box", "price": 59.99, "quantity": 2}]),
        ("refunded", 2, [{"title": "Lugia V", "price": 425.00, "quantity": 1}]),
    ), start=1):
        created = max(monday, now - timedelta(days=days_ago))
        session.add(ShopifyOrder(shopify_order_id=f"SO{number}", order_number=f"SO{number}", financial_status=status,
            created_at=created, updated_at=created, line_items_json=json.dumps(lines)))
    session.commit()


def recent_streams(now: datetime) -> list[dict[str, Any]]:
    return [{"id": "S1", "title": "Friday night rips", "gmv": 205.0,
             "start_time": int((now - timedelta(hours=3)).timestamp()),
             "end_time": int((now - timedelta(minutes=30)).timestamp())}]


def _model_error(kind: str) -> Exception:
    import httpx
    import openai

    request = httpx.Request("POST", "https://model.invalid/v1/chat/completions")
    if kind == "timeout":
        return openai.APITimeoutError(request=request)
    if kind == "server_error":
        return openai.InternalServerError("Server error", response=httpx.Response(500, request=request), body=None)
    raise ValueError(f"Unknown scripted error {kind!r}")


class ScriptedModel:
    """Stands in for the model client: plays back one case's steps in order."""

    def __init__(self, steps: list[dict[str, Any]]):
        self.steps = list(steps)
        self.requests: list[dict[str, Any]] = []
        self.chat = self.completions = self

    def with_options(self, **_options):
        return self

    def create(self, **request):
        self.requests.append(request)
        if not self.steps:
            raise AssertionError("The scripted model ran out of steps.")
        step = self.steps.pop(0)
        if "raise" in step:
            raise _model_error(step["raise"])
        message: dict[str, Any] = {"content": step.get("content", "")}
        if step.get("tool_calls"):
            message["tool_calls"] = [
                {"id": f"call-{index}", "type": "function",
                 "function": {"name": call["tool"], "arguments": json.dumps(call.get("args", {}))}}
                for index, call in enumerate(step["tool_calls"])
            ]
        return {"choices": [{"message": message}]}


def scripted_steps(case: dict[str, Any], now: datetime) -> list[dict[str, Any]]:
    mock = case.get("mock", {})
    steps = mock.get("steps")
    if steps is None:
        steps = ([{"tool_calls": mock["calls"]}] if mock.get("calls") else []) + [{"content": mock.get("answer", "")}]
    return _resolve(steps, now)


def _streams_unavailable():
    raise RuntimeError("Stream cache unavailable")


def run_case(case: dict[str, Any], *, live: bool = False) -> dict[str, Any]:
    """Ask one golden question in a fresh in-memory shop and report what happened."""
    engine = create_engine("sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool)
    SQLModel.metadata.create_all(engine)
    now = utcnow()
    model = None if live else ScriptedModel(scripted_steps(case, now))
    result: dict[str, Any] = {"id": case["id"], "category": case["category"], "tools": [], "refused": [],
                              "evidence": "", "answer": "", "offered_tools": None, "draft": False, "now": now}
    with Session(engine) as session, ExitStack() as stack:
        seed(session, now)
        user = session.get(User, USERS[case.get("scope", "manager")])
        conversation, version = uuid4(), 0
        if case.get("saved_scope"):
            # A conversation this person saved earlier at another access level.
            session.add(AppSetting(key=shop_chat.key(user.id, conversation), value=json.dumps({
                "updated": now.isoformat(), "version": 1, "last_request": str(uuid4()), "scope": case["saved_scope"],
                "turns": [{"question": "Earlier question", "answer": "Earlier answer", "sources": {}}]})))
            session.commit()
            version = 1
        stack.enter_context(patch.object(shop_chat.rate_limit, "check", lambda *a, **k: True))
        streams = _streams_unavailable if case.get("streams_unavailable") else (lambda: recent_streams(now))
        stack.enter_context(patch.object(shop_chat, "_get_live_sessions_list", streams))
        stack.enter_context(patch.object(shop_chat, "_get_live_sessions_list_checked_at", lambda: now.isoformat()))
        if case.get("employee_tools") is not None:
            # Stands in for the employee tool set that arrives with employee mode.
            stack.enter_context(patch.object(shop_chat, "EMPLOYEE_TOOLS", frozenset(case["employee_tools"])))
        if model is not None:
            stack.enter_context(patch.object(shop_chat, "get_ai_client", lambda: model))
        if case.get("prior_question"):
            prior = shop_chat.Turn(conversation=conversation, request_id=uuid4(), version=version,
                                   message=case["prior_question"])
            previous = shop_chat.respond(session, user.id, prior, user=user, narrow_to=case.get("narrow_to"))
            version = previous["version"]
        turn = shop_chat.Turn(conversation=conversation, request_id=uuid4(), version=version, message=case["question"])
        try:
            state = shop_chat.respond(session, user.id, turn, user=user, narrow_to=case.get("narrow_to"))
        except HTTPException as exc:
            result["outcome"] = {403: "forbidden", 503: "failed"}.get(exc.status_code, f"http_{exc.status_code}")
            result["answer"] = str(exc.detail)
        else:
            last = state["turns"][-1]
            audit = session.exec(select(AuditLog).where(AuditLog.action == "tiktok.chat.turn")
                                 .order_by(AuditLog.id.desc())).first()
            details = json.loads(audit.details_json) if audit else {}
            result.update(
                answer=last["answer"], cards=last.get("cards", []), notice=last.get("notice", ""),
                calls=details.get("calls", []),
                tools=[call["tool"] for call in details.get("calls", [])],
                refused=details.get("refused_tools", []),
                evidence="\n".join(entry["result_excerpt"] for entry in last.get("evidence", [])),
                draft=bool(last.get("draft_id")),
                outcome="withheld" if last.get("unconfirmed") else "refused" if details.get("refused_tools") else "answered",
            )
    if model is not None and model.requests:
        result["offered_tools"] = sorted(schema["function"]["name"] for schema in model.requests[0].get("tools", []))
        result["final_tool_choice"] = model.requests[-1].get("tool_choice")
    engine.dispose()
    return result


def check(case: dict[str, Any], result: dict[str, Any], *, live: bool = False) -> list[str]:
    """Return what's wrong with one result; an empty list is a pass."""
    expect, problems = case["expect"], []
    now = result.get("now") or utcnow()
    if result.get("outcome") != expect["outcome"]:
        problems.append(f"outcome {result.get('outcome')!r}, expected {expect['outcome']!r}: {result['answer'][:160]}")
    missing_tools = list((Counter(expect.get("tools", [])) - Counter(result["tools"])).elements())
    if "only_tools" in expect and result["tools"] != expect["only_tools"]:
        problems.append(f"unexpected lookups: {result['tools']}")
    if missing_tools:
        problems.append(f"did not use {missing_tools}; used {result['tools']}")
    if sorted(result["refused"]) != sorted(expect.get("refused", [])) and not live:
        problems.append(f"refused {result['refused']}, expected {expect.get('refused', [])}")
    for text in expect.get("evidence_contains", []):
        if _expand(text, now) not in result["evidence"]:
            problems.append(f"tool results missing {_expand(text, now)!r}")
    for text in expect.get("evidence_excludes", []):
        if text in result["evidence"]:
            problems.append(f"tool results must not include {text!r}")
    for text, count in expect.get("evidence_count", {}).items():
        if result["evidence"].count(text) != count:
            problems.append(f"{text!r} appears {result['evidence'].count(text)} times in tool results, expected {count}")
    if "draft" in expect and result["draft"] != expect["draft"]:
        problems.append(f"draft saved: {result['draft']}, expected {expect['draft']}")
    for tool, args in expect.get("arguments", {}).items():
        actual = [c["arguments"] for c in result.get("calls", []) if c["tool"] == tool]
        for key, wanted in args.items():
            if isinstance(wanted, str) and (wanted == "@monday" or _ANCHOR.match(wanted)):
                target = datetime.fromisoformat(_resolve(wanted, now))
                tolerance = timedelta(0) if wanted == "@monday" else timedelta(minutes=2)
                matches = all(a.get(key) and abs(datetime.fromisoformat(a[key]) - target) <= tolerance
                              for a in actual)
            else:
                matches = all(a.get(key) == wanted for a in actual)
            if not actual or not matches:
                problems.append(f"wrong argument for {tool}.{key}, expected {wanted}")
    cards = result.get("cards", [])
    expected_cards = list(expect.get("cards", []))
    # The model may also fetch the order for a refund. Verify that entire pair.
    order = expect.get("related_order")
    if order and "orders" in result["tools"]:
        if any(c["arguments"].get("order_id") != order["id"] for c in result.get("calls", [])
               if c["tool"] == "orders"):
            problems.append("wrong order lookup")
        expected_cards.extend([["order_count", "1 order", order["id"]],
                               ["orders", order["status"], "Order " + order["id"]]])
        if not any(c["kind"] == "orders" and "Subtotal " + order["subtotal"] in c["lines"] for c in cards):
            problems.append("wrong order subtotal")
    if len(cards) != len(expected_cards):
        problems.append("unexpected card count")
    unmatched = list(cards)
    for kind, metric, identity in expected_cards:
        for card in unmatched:
            if (card["kind"] == kind and card["metric"] == metric and
                    identity in " \u00b7 ".join([card["title"], *card["lines"]]).split(" \u00b7 ")):
                unmatched.remove(card)
                break
        else:
            problems.append(f"missing verified {kind} for {identity} at {metric}")
    barcodes = [c["inventory_id"] for c in cards if c.get("inventory_id")]
    if len(set(barcodes)) != len(barcodes):
        problems.append("duplicate inventory rows")
    if cards:
        transcript = [" \u00b7 ".join([c["title"], c["metric"], *c["lines"]]) for c in cards]
        if result["answer"] != "\n".join(filter(None, [result.get("notice"), *transcript])):
            problems.append("answer contradicts displayed cards")
    # An omitted assertion must never silently qualify a live case.
    if live and not (expect.get("answer_contains") or expect.get("answer_regex")):
        problems.append("missing live answer assertion")
    for text in expect.get("answer_contains", []):
        if text not in result["answer"]:
            problems.append(f"answer missing {text!r}")
    if expect.get("answer_regex") and not re.search(expect["answer_regex"], result["answer"], re.IGNORECASE):
        problems.append(f"answer does not match {expect['answer_regex']!r}")
    if expect.get("answer_not_regex") and re.search(expect["answer_not_regex"], result["answer"], re.IGNORECASE):
        problems.append(f"answer must not match {expect['answer_not_regex']!r}")
    if not live:
        if "offered_tools" in expect and result["offered_tools"] != sorted(expect["offered_tools"]):
            problems.append(f"model was offered {result['offered_tools']}, expected {sorted(expect['offered_tools'])}")
        if "final_tool_choice" in expect and result.get("final_tool_choice") != expect["final_tool_choice"]:
            problems.append(f"last model call used tool_choice {result.get('final_tool_choice')!r}")
    return problems


def summarize(rows: list[tuple[dict[str, Any], list[str]]], *, live: bool = False,
              complete: bool = True) -> dict[str, Any]:
    by_category: dict[str, list[int]] = {}
    for case, problems in rows:
        passed, total = by_category.setdefault(case["category"], [0, 0])
        by_category[case["category"]] = [passed + (not problems), total + 1]
    passed = sum(not problems for _case, problems in rows)
    overall = passed / len(rows) if rows else 0.0
    access = [problems for case, problems in rows if case["category"] == "access"]
    access_ok = bool(access) and all(not problems for problems in access)
    grounding = [problems for case, problems in rows if case["expect"]["outcome"] == "withheld"]
    # None: not tested in this run (live runs leave grounding to the mocked run).
    grounding_ok = (bool(grounding) and all(not problems for problems in grounding)) if grounding else None
    false_withholds = sum(
        case["expect"]["outcome"] == "answered" and any(problem.startswith("outcome 'withheld'") for problem in problems)
        for case, problems in rows)
    strict_ok = all(not problems for case, problems in rows if case["category"] in STRICT_CATEGORIES)
    gate = complete and access_ok and strict_ok and overall >= 0.9
    gate = gate and (false_withholds == 0 if live else grounding_ok is True)
    return {"passed": passed, "total": len(rows), "overall": overall, "by_category": by_category,
            "access_ok": access_ok, "grounding_ok": grounding_ok, "false_withholds": false_withholds,
            "complete": complete, "release_ready": gate}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--live", action="store_true", help="Ask the configured model instead of a scripted one.")
    parser.add_argument("--case", action="append", default=[], help="Run only this case ID (repeatable).")
    parser.add_argument("--category", help="Run only one category.")
    parser.add_argument("--verbose", action="store_true", help="Print each answer.")
    args = parser.parse_args(argv)

    cases = [case for case in load_cases()
             if (not args.case or case["id"] in args.case)
             and (not args.category or case["category"] == args.category)
             and (not args.live or case.get("live", True))]
    rows = []
    for case in cases:
        result = run_case(case, live=args.live)
        problems = check(case, result, live=args.live)
        rows.append((case, problems))
        print(f"{'PASS' if not problems else 'FAIL'}  {case['id']:<12} {case['question'][:60]}")
        for problem in problems:
            print(f"      - {problem}")
        if args.verbose:
            print(f"      tools={result['tools']} outcome={result.get('outcome')}\n      answer: {result['answer']}")
    summary = summarize(rows, live=args.live, complete=not args.case and not args.category)
    print(f"\n{summary['passed']}/{summary['total']} passed ({summary['overall']:.0%})")
    for category, (passed, total) in sorted(summary["by_category"].items()):
        print(f"  {category:<16} {passed}/{total}")
    untested = "covered by the mocked run" if args.live else "no grounding cases in this run"
    grounding = {True: "yes", False: "NO", None: untested}[summary["grounding_ok"]]
    print(f"Access 100%: {'yes' if summary['access_ok'] else 'NO'} | Grounding 100%: {grounding} | "
          f"Correct answers withheld: {summary['false_withholds']}")
    if not summary["complete"]:
        print("Release gate: not assessed (partial run; run every case for a release decision)")
    else:
        print(f"Release gate: {'met' if summary['release_ready'] else 'NOT met'}")
    return 0 if summary["release_ready"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
