"""Secondary checks for prose outside the server-rendered shop cards.

Every dollar amount and every count of things ("3 orders", "12 left") in an
answer must match a number the agent actually saw. Evidence is kept by kind:

* Money comes from price and amount fields of tool results ("sticker_price",
  "gmv", "revenue"), and from dollar amounts written in text the agent saw.
* Counts come from count fields ("quantity", "paid_orders"), the length of
  lists in tool results, and counted phrases in text ("3 boxes").

Names, barcodes, card numbers ("199/165"), locations ("Case 3"), dates and
the bare numbers in a question ("Charizard 151", "PSA 10") are not evidence.
Zero is always allowed ("0 open refunds").

The check is deliberately literal. It doesn't follow arithmetic, so the system
prompt tells the model to quote figures as the tools return them, and the
tools return the breakdowns people ask for.
"""
from __future__ import annotations

import json
import re
from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import Any

UNCONFIRMED_ANSWER = (
    "I couldn't confirm that from the shop's records, so I won't guess. "
    "Please check the source page or ask a manager."
)

_NUM = r"(\d{1,3}(?:,\d{3})+|\d+)(\.\d+)?"
_MULTIPLIERS = {"k": 1e3, "thousand": 1e3, "m": 1e6, "mm": 1e6, "million": 1e6, "b": 1e9, "bn": 1e9, "billion": 1e9}
_SCALE = r"(?:\s?(k|thousand|mm|m|million|bn|b|billion)\b)?"
# $85, $1,234.50, $ 12, $1.2k, $1M, $3 million
_DOLLAR_SIGN = re.compile(r"\$\s?" + _NUM + _SCALE, re.IGNORECASE)
# 85 dollars, 1.2k dollars, USD 85, 85 USD
_DOLLAR_WORD = re.compile(r"(?<![\w.,$])" + _NUM + _SCALE + r"\s?(?:dollars?|bucks|usd)\b", re.IGNORECASE)
_USD_FIRST = re.compile(r"\bUSD\s?" + _NUM + _SCALE, re.IGNORECASE)

_LABELED_PRICE = re.compile(
    r"\b(?:(?:price|cost|gmv|revenue|subtotal|amount|sticker)\s*(?:[:=]|is\b|was\b|of\b)|priced at|sells for)\s*"
    + _NUM + _SCALE + r"(?!\w|[.,]\d|\s*%|[/-]\d)", re.IGNORECASE,
)

_COUNT_NOUNS = (
    r"orders?|items?|units?|copies|copy|cards?|sales?|products?|refunds?|returns?|cancellations?|cases?|"
    r"boxes|box|packs?|streams?|messages?|emails?|listings?|slabs?|singles?|pieces?|deals?|transactions?|"
    r"etbs?|bundles?|left|in\s+stock|available|sold|buyers?|customers?|drafts?"
)
# 3 orders, 12 left, 2 sealed boxes, 999 Elite Trainer Boxes, 1,204 items in stock
_COUNT = re.compile(
    r"(?<![\w$.,/#-])" + r"(\d{1,3}(?:,\d{3})+|\d+)" + r"(?![\w.,/%:-])\s+(?:(?:sealed|open|paid|unpaid|cancelled|total|pending|active|new|remaining|elite trainer|booster|tiktok|shopify|pokemon|completed|repeat|unfulfilled|are)\s+){0,3}(?:"
    + _COUNT_NOUNS + r")\b",
    re.IGNORECASE,
)
# Orders: 42, Sold = 3
_LABELED_COUNT = re.compile(
    r"\b(?:qty|quantity|stock|total|" + _COUNT_NOUNS + r")\s*[:=]\s*(\d{1,3}(?:,\d{3})+|\d+)(?![\w/%:-]|[.,]\d|\s+(?:days?|hours?|minutes?|weeks?|months?|years?)\b)", re.IGNORECASE
)
# "the top 5 products" or "the last 3 orders" describe a list, not a count.
_LIST_WORD_BEFORE = re.compile(r"\b(?:top|first|last|latest|newest|recent|next|past|previous)\s+$", re.IGNORECASE)
# "Case 3 has the boxes", "PSA 10 slabs", "order 5 items": a label, not a count.
_LABEL_WORD_BEFORE = re.compile(
    r"(?:\b(?:case|shelf|bin|row|slot|aisle|drawer|binder|page|tote|grade|psa|bgs|cgc|sgc|tag|lot|set|"
    r"cert|certificate|order|stream|number|no\.?|version|v)|#)\s*$",
    re.IGNORECASE,
)

_MONTHS = (r"(?:jan(?:uary)?|feb(?:ruary)?|mar(?:ch)?|apr(?:il)?|may|june?|july?|aug(?:ust)?|"
           r"sep(?:t(?:ember)?)?|oct(?:ober)?|nov(?:ember)?|dec(?:ember)?)")
_DATES = re.compile(
    r"\d{4}-\d{2}-\d{2}(?:[T ]\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?(?:Z|[+-]\d{2}:?\d{2})?)?"  # ISO
    + r"|\b" + _MONTHS + r"\.?\s+\d{1,2}(?:st|nd|rd|th)?\b(?:,?\s+\d{4}\b)?"            # Dec 11, 2026
    + r"|\b\d{1,2}(?:st|nd|rd|th)?\s+(?:of\s+)?" + _MONTHS + r"\b(?:,?\s+\d{4}\b)?"     # 11th of December
    + r"|\bthe\s+\d{1,2}(?:st|nd|rd|th)\b"                                               # the 11th
    + r"|(?<![\d/])\d{1,2}/\d{1,2}(?:/\d{2,4})?(?![\d/])"                                # 12/11, 12/11/26
    + r"|\b\d{1,2}(?::\d{2}){1,2}\s*(?:[ap]\.?m\.?)?(?![\w])"                            # 14:27, 3:05 pm
    + r"|\b\d{1,2}\s*[ap]\.?m\.?(?![\w])"                                                # 3 PM, 3pm
    + r"|\b(?:in|since|during|from|through|for)\s+(?:19|20)\d{2}\b(?![.,]\d)",                                      # 2026
    re.IGNORECASE,
)
_MARKDOWN = re.compile(r"[*_`~]+")
_PLAIN_NUMBER = re.compile(r"-?\d[\d,]*(?:\.\d+)?")

_ID_KEY = re.compile(r"(?:^|_)(?:ids?|barcode|upc|cert|cert_number|sku|number|zip|phone|version|cipher|key)$", re.IGNORECASE)
_MONEY_KEY = re.compile(
    r"price|amount|revenue|gmv|subtotal|refund_total|aov|fee|payout|value|spent|spend|net|gross|avg|average|"
    r"discount|tax|shipping|money|cash|dollars?",
    re.IGNORECASE,
)
_COUNT_KEY = re.compile(
    r"count|orders|qty|quantity|items|units|cases|buyers|customers|streams|listings|scanned|copies|"
    r"turns|^n_|^num_",
    re.IGNORECASE,
)


@dataclass
class Evidence:
    """Numbers the agent saw, kept apart by what they measure."""

    labels: set[str] = field(default_factory=set)
    money: set[float] = field(default_factory=lambda: {0.0})
    counts: set[float] = field(default_factory=lambda: {0.0})

    def add_text(self, text: str) -> None:
        """Dollar amounts and counted phrases written in text the agent saw."""
        for _text, value, _tolerance in _money_claims(text):
            self.money.add(value)
        # A product name embedded in a shared message cannot prove a stock count.
        self.labels.update(m[0].lower() for m in re.finditer(
            r"\b151 (?:etbs?|booster (?:box(?:es)?|bundles?|packs?)|elite trainer box(?:es)?)\b", text, re.I))
        for _text, value in _count_claims(text, self.labels):
            self.counts.add(value)

    def add_result(self, value: Any, key: str = "") -> None:
        """Walk one tool result, reading each number by the field it sits in."""
        if isinstance(value, bool) or value is None:
            return
        if isinstance(value, dict):
            for child_key, child in value.items():
                self.add_result(child, str(child_key))
            return
        if isinstance(value, (list, tuple, set)):
            self.counts.add(float(len(value)))
            for child in value:
                self.add_result(child, key)
            return
        if _ID_KEY.search(key) or key in {"name", "title", "set", "location", "query", "grade", "product_name"}:
            self.labels.add(str(value).lower())
            return
        if re.search(r"(?:^|_)(?:rate|ratio|pct|percent|percentage)(?:_|$)", key, re.I):
            return
        if isinstance(value, (int, float)):
            numbers = [float(value)]
        elif isinstance(value, str):
            if key and (_MONEY_KEY.search(key) or _COUNT_KEY.search(key)):
                numbers = _plain_numbers(value)
            else:
                # Names, locations, card numbers and message text: only what is
                # written as money or as a count is evidence.
                self.add_text(value)
                return
        else:
            self.add_text(json.dumps(value, default=str))
            return
        if _MONEY_KEY.search(key):
            self.money.update(numbers)
        elif _COUNT_KEY.search(key) or key in {"returns", "cancellations"}:
            self.counts.update(numbers)

    def add_excerpt(self, excerpt: str) -> None:
        """A saved tool result. Long ones were cut off, so read key-value pairs directly."""
        try:
            self.add_result(json.loads(excerpt))
            return
        except (TypeError, ValueError):
            pass
        for match in re.finditer(r'"([^"\\]{1,64})":\s*("(?:[^"\\]|\\.)*"|-?\d+(?:\.\d+)?)(?=\s*[,}\]])', excerpt or ""):
            raw = match.group(2)
            self.add_result(json.loads(raw), match.group(1))


def collect_evidence(*, results: Iterable[Any] = (), texts: Iterable[str] = (),
                     excerpts: Iterable[str] = ()) -> Evidence:
    """Only tool results and excerpts establish figures. Chat text is label context."""
    evidence = Evidence()
    for result in results:
        evidence.add_result(result)
    for text in texts:
        evidence.labels.add((text or "").lower())
        # A question or old reply cannot establish a current price or count.
    for excerpt in excerpts:
        evidence.add_excerpt(excerpt or "")
    return evidence


def _plain_numbers(text: str) -> list[float]:
    found = []
    for token in _PLAIN_NUMBER.findall(_DATES.sub(" ", text or "")):
        try:
            found.append(float(token.replace(",", "")))
        except ValueError:
            continue
    return found


def _clean(answer: str) -> str:
    # "**42** orders" is "42 orders"; dates and times are not amounts or counts.
    return _DATES.sub(" ", _MARKDOWN.sub("", answer or ""))


def _money_value(whole: str, decimals: str | None, scale: str | None) -> tuple[float, float]:
    value = float(whole.replace(",", "") + (decimals or ""))
    places = len(decimals) - 1 if decimals else 0
    multiplier = _MULTIPLIERS.get((scale or "").lower(), 1.0)
    if multiplier > 1:
        # "$1.2k" stands for anything that rounds to 1.2 thousand.
        return value * multiplier, 0.5 * multiplier / (10 ** places) + 1e-9
    if decimals:
        return value, 0.005 + 1e-9
    # A whole-dollar figure may be a rounded amount ($85 for 84.99).
    return value, 0.5 + 1e-9


def _money_claims(answer: str) -> Iterable[tuple[str, float, float]]:
    # Currency markers take precedence over year-like digits.
    text = _MARKDOWN.sub("", answer or "")
    seen_spans = []
    for pattern in (_DOLLAR_SIGN, _USD_FIRST, _DOLLAR_WORD, _LABELED_PRICE):
        for match in pattern.finditer(text):
            if any(start < match.end() and match.start() < end for start, end in seen_spans):
                continue
            seen_spans.append(match.span())
            value, tolerance = _money_value(match.group(1), match.group(2), match.group(3))
            yield match.group(0).strip(), value, tolerance


def _count_claims(answer: str, labels: Iterable[str] = ()) -> Iterable[tuple[str, float]]:
    # A Seller Academy link followed by a "Product" or "Customer" heading
    # can otherwise turn its article ID into a count across paragraphs.
    text = re.sub(r"https://seller-us\.tiktok\.com/university/essay\?knowledge_id=\d+\b",
                  " <article> ", answer or "")
    text = _clean(text)
    # Mask explicit prices before looking for counts ("USD 50 per box").
    for pattern in (_DOLLAR_SIGN, _USD_FIRST, _DOLLAR_WORD, _LABELED_PRICE):
        text = pattern.sub(" <price> ", text)
    for match in _COUNT.finditer(text):
        before = text[max(0, match.start() - 16):match.start()]
        if _LIST_WORD_BEFORE.search(before) or _LABEL_WORD_BEFORE.search(before):
            continue
        # A product name can itself end in "151 Booster Box". Never
        # suppress a different claim just because its digits occur in a name.
        phrase = match.group().lower()
        if re.search(r"\b(?:etbs?|booster bundles?|packs?|box(?:es)?)$", phrase) and any(
                phrase in label for label in labels):
            continue
        yield match.group(0).strip(), float(match.group(1).replace(",", ""))
    for match in _LABELED_COUNT.finditer(text):
        if re.match(r"(?:order|case|stream|product)\b", match[0], re.I) and match[1] in labels:
            continue
        yield match.group(0).strip(), float(match.group(1).replace(",", ""))


def unsupported_claims(answer: str, evidence: Evidence) -> list[str]:
    """Return the dollar amounts and counts in ``answer`` that no evidence supports."""
    missing: list[str] = []
    for text, value, tolerance in _money_claims(answer):
        if not any(abs(value - number) <= tolerance for number in evidence.money):
            missing.append(text)
    for text, value in _count_claims(answer, evidence.labels):
        if value not in evidence.counts:
            missing.append(text)
    return missing
