"""Block Degen Agent answers that state numbers no lookup produced.

Every dollar amount and every count of things ("3 orders", "12 left") in an
answer must match a number the agent actually saw: a tool result from this
turn, the evidence or answers already in the conversation, or the question
itself. Anything else is treated as made up and the answer is withheld.

The check is deliberately literal. It doesn't try to follow arithmetic, so the
system prompt tells the model to quote figures as the tools return them.
"""
from __future__ import annotations

import json
import re
from collections.abc import Iterable
from typing import Any

UNCONFIRMED_ANSWER = (
    "I couldn't confirm that from the shop's records, so I won't guess. "
    "Please check the source page or ask a manager."
)

# $85, $1,234.50, $ 12, $1.2k
_MONEY = re.compile(r"\$\s?(\d{1,3}(?:,\d{3})+|\d+)(\.\d{1,2})?(\s?[kK]\b)?")
# 3 orders, 12 left, 2 sealed boxes, 1,204 items in stock
_COUNT_NOUNS = (
    r"orders?|items?|units?|copies|copy|cards?|sales?|products?|refunds?|returns?|cases?|"
    r"boxes|box|packs?|streams?|messages?|emails?|listings?|slabs?|singles?|pieces?|"
    r"left|in\s+stock|available|sold|buyers?|customers?|drafts?"
)
_COUNT = re.compile(
    r"(?<![\w$.,/#-])(\d{1,3}(?:,\d{3})+|\d+)(?![\w.,/%:-])\s+(?:[A-Za-z][\w&'-]*\s+)?(?:" + _COUNT_NOUNS + r")\b",
    re.IGNORECASE,
)
_NUMBER = re.compile(r"\d[\d,]*(?:\.\d+)?")
_DATETIME = re.compile(r"\d{4}-\d{2}-\d{2}(?:[T ]\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?(?:Z|[+-]\d{2}:?\d{2})?)?")
_LIST_WORD_BEFORE = re.compile(r"\b(?:top|first|last|latest|newest|recent|next|past|previous)\s+$", re.IGNORECASE)


def _numbers_in_text(text: str) -> set[float]:
    # Dates and times are not amounts or counts. Leaving their parts in would let
    # "27 orders" pass because a timestamp happened to say 14:27.
    found = set()
    for token in _NUMBER.findall(_DATETIME.sub(" ", text or "")):
        try:
            found.add(float(token.replace(",", "")))
        except ValueError:
            continue
    return found


def _numbers_in_value(value: Any, found: set[float]) -> None:
    if isinstance(value, bool) or value is None:
        return
    if isinstance(value, (int, float)):
        found.add(float(value))
    elif isinstance(value, str):
        found.update(_numbers_in_text(value))
    elif isinstance(value, dict):
        for key, item in value.items():
            found.update(_numbers_in_text(str(key)))
            _numbers_in_value(item, found)
    elif isinstance(value, (list, tuple, set)):
        found.add(float(len(value)))
        for item in value:
            _numbers_in_value(item, found)
    else:
        found.update(_numbers_in_text(json.dumps(value, default=str)))


def supported_numbers(*sources: Any) -> set[float]:
    """Every number in the given tool results, texts and records, plus list lengths."""
    found: set[float] = set()
    for source in sources:
        _numbers_in_value(source, found)
    return found


def _money_claims(answer: str) -> Iterable[tuple[str, float, float]]:
    for match in _MONEY.finditer(answer or ""):
        whole, cents, thousands = match.group(1), match.group(2), match.group(3)
        value = float(whole.replace(",", "") + (cents or ""))
        if thousands:
            # "$1.2k" stands for anything that rounds to 1.2 thousand.
            places = len(cents) - 1 if cents else 0
            yield match.group(0).strip(), value * 1000, 500 / (10 ** places)
        elif cents:
            yield match.group(0).strip(), value, 0.005 + 1e-9
        else:
            # A whole-dollar figure may be a rounded price ($85 for 84.99).
            yield match.group(0).strip(), value, 0.5 + 1e-9


def _count_claims(answer: str) -> Iterable[tuple[str, float]]:
    for match in _COUNT.finditer(answer or ""):
        # "the top 5 products" or "the last 3 orders" describe a list, not a count.
        if _LIST_WORD_BEFORE.search(answer[max(0, match.start() - 16):match.start()]):
            continue
        yield match.group(0).strip(), float(match.group(1).replace(",", ""))


def unsupported_claims(answer: str, supported: set[float]) -> list[str]:
    """Return the dollar amounts and counts in ``answer`` that no source supports."""
    missing: list[str] = []
    for text, value, tolerance in _money_claims(answer):
        if not any(abs(value - number) <= tolerance for number in supported):
            missing.append(text)
    for text, value in _count_claims(answer):
        if value not in supported:
            missing.append(text)
    return missing
