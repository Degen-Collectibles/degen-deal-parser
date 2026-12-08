import asyncio
from unittest.mock import patch

import pytest

from app import ledger
from app.models import Transaction
from app.discord import parser
from app.discord.bank_reconciliation import transaction_bank_match_block_reason
from app.discord.corrections import get_exact_correction_match, get_learned_rule_match, get_relevant_correction_hints
from app.discord.financials import compute_financials


@pytest.mark.parametrize("message,amount,method,flow", [
    ("Sold for 2975 (2600 cash  375 selle", 2975, "mixed", (2975, 0)),
    ("sold 1000 zelle and 330+ tax on card", 1330, "mixed", (1330, 0)),
    ("Sold 30th umbreon ex a dollar", 1, "unknown", (1, 0)),
    ("Buy sealed/singles 560 store credit", 560, "store_credit", (0, 0)),
    ("Buy sealed 100 cash and 50 store credit", 150, "mixed", (0, 100)),
])
def test_booked_amount_and_cash_flow(message, amount, method, flow):
    rule = parser.parse_by_rules(message)
    assert (rule["parsed_amount"], rule["parsed_payment_method"]) == (amount, method)
    summary = compute_financials(parsed_type=rule["parsed_type"], parsed_category=None,
                                 cash_direction=None, payment_method=method,
                                 amount=amount, message_text=message)
    assert (summary.money_in, summary.money_out) == flow


def test_conflicting_amount_reaches_review():
    text = "sold 1000 zelle and 330+ tax on card"
    rule = parser.parse_by_rules(text)
    ai = dict(rule, parsed_amount=1000)
    result = parser.reconcile_parses(rule, parser.enforce_store_conventions(text, ai, rule))
    assert result["needs_review"]
    assert "parsed_amount" in result["_parse_disagreement"]["fields"]


def test_generic_trade_caption_cannot_replay_a_correction():
    caption = "Top (OUT), Bottom (IN)"
    assert get_exact_correction_match(caption) is None
    assert get_learned_rule_match(caption) == (None, None)
    assert get_relevant_correction_hints(caption) == []


def test_image_trade_uses_its_own_evidence():
    text = "Top out bottom in"
    current = dict(parser.parse_by_rules(text), parsed_trade_summary="current photo")
    with patch.object(parser, "get_exact_correction_match") as exact, patch.object(
        parser, "get_learned_rule_match"
    ) as learned, patch.object(parser, "parse_deal_with_ai_async", return_value=current):
        result = asyncio.run(parser.parse_message(text, ["https://example.com/current.png"]))
    exact.assert_not_called()
    learned.assert_not_called()
    assert result["parsed_trade_summary"] == "current photo"

def test_store_credit_ledger_edit_preserves_face_value():
    from datetime import datetime

    tx = Transaction(source_message_id=1, occurred_at=datetime(2026, 12, 1),
                     entry_kind="buy", amount=560, money_in=0, money_out=0,
                     payment_method="store_credit")
    view = ledger._discord_deal_row_view(tx)
    assert view["amount"] == 0
    assert view["matched_transaction"]["amount"] == 560
    assert transaction_bank_match_block_reason(tx)


def test_image_trade_requires_review_when_the_photo_cannot_be_read():
    with patch.object(parser, "parse_deal_with_ai_async", side_effect=TimeoutError):
        result = asyncio.run(parser.parse_message("Top out bottom in", ["https://example.com/photo.png"]))
    assert result["needs_review"]
    assert result["parsed_amount"] is None
