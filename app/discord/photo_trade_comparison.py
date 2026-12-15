"""Shadow opinions on post-activation photo trades. The primary owns the ledger."""
import asyncio
from datetime import datetime, timezone
import logging
import math
import re

from ..models import AppSetting
from . import parser, parser_router

logger = logging.getLogger(__name__)
SETTING = "discord_photo_trade_comparison_since"
SOL = "openai/openai/eccn-gpt-6.2-sol"
FIELDS = ("parsed_type", "parsed_amount", "parsed_cash_direction", "parsed_payment_method",
          "parsed_items_in", "parsed_items_out", "needs_review")


def eligible(session, created_at, content, images, primary, channel):
    if not images or not (primary.get("parsed_type") == "trade" or parser.has_explicit_trade_signal(content)):
        return False
    if parser._canonical_channel_leaf_name(channel) in parser.FINANCIALS_CHANNEL_NAMES | parser.LOAN_CHANNEL_NAMES:
        return False
    setting = session.get(AppSetting, SETTING)
    if not setting or not setting.value:
        return False
    try:
        cutoff = datetime.fromisoformat(setting.value)
        if cutoff.tzinfo is None:
            raise ValueError("missing timezone")
    except ValueError:
        logger.error("Invalid Discord photo comparison cutoff; shadow comparison is disabled")
        return False
    timestamp = created_at.replace(tzinfo=timezone.utc) if created_at.tzinfo is None else created_at
    return timestamp >= cutoff


def opinion(result):
    raw = result.get("_photo_opinion")
    if not isinstance(raw, dict) or any(key not in raw for key in FIELDS):
        return None
    amount = raw["parsed_amount"]
    if amount is not None and (type(amount) not in (int, float) or not math.isfinite(amount) or amount < 0):
        return None
    if type(raw["needs_review"]) is not bool:
        return None
    for key in ("parsed_items_in", "parsed_items_out"):
        if not isinstance(raw[key], list) or not all(isinstance(v, str) for v in raw[key]):
            return None
    return {key: raw[key] for key in FIELDS}


def comparable(value):
    if isinstance(value, list):
        return sorted(" ".join(re.findall(r"\w+", item.casefold())) for item in value)
    return value


async def compare(primary, content, images, author, channel):
    base = opinion(primary)
    shadow_model = SOL
    if parser_router.enabled():
        shadow_model = parser_router.SOL if primary.get("_openai_model") == parser_router.OPUS else parser_router.OPUS
    secondary = None
    try:
        async with parser.api_semaphore:
            result = await asyncio.to_thread(parser.parse_deal_with_ai, author, content, images, channel, shadow_model)
        secondary = opinion(result)
    except Exception as exc:
        logger.warning("Secondary photo trade comparison failed (%s)", type(exc).__name__)
    fields = [key for key in FIELDS if comparable(base[key]) != comparable(secondary[key])] if base and secondary else []
    status = "incomplete" if not (base and secondary) else "disagree" if fields else "agree"
    return {"status": status, "primary_model": primary.get("_openai_model") or parser.MODEL,
            "shadow_model": shadow_model, "primary": base, "shadow": secondary, "fields": fields}
