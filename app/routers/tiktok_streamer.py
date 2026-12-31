"""
TikTok Streamer Dashboard routes.

Extracted from app/main.py -- all routes under /tiktok/streamer/.
"""
from __future__ import annotations

import asyncio
import difflib
import hashlib
import json
import logging
import re
import threading
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Optional
from urllib.parse import urlencode

import httpx
from fastapi import APIRouter, Depends, Query, Request
from fastapi.responses import HTMLResponse, JSONResponse
from sqlalchemy import and_, func, or_
from sqlalchemy.orm import defer
from sqlmodel import Session, select

from ..csrf import CSRFProtectedRoute
from ..auth import has_permission
from ..shared import *  # noqa: F401,F403 -- shared helpers, constants, state
from ..shared import (  # noqa: F401 - explicit imports for underscore-prefixed names
    _BUILD_VERSION,
    _GMV_CACHE_TTL_SECONDS,
    _get_app_setting,
    _get_live_analytics_snapshot,
    _get_live_session_snapshot,
    _get_live_sessions_list,
    _get_live_sessions_list_checked_at,
    _fetch_live_product_performance_list,
    _gmv_cache,
    _gmv_cache_lock,
    _resolve_tiktok_api_creds,
    _save_stream_range,
    _set_app_setting,
    _stream_range,
    _stream_range_source,
)
from ..db import get_session, managed_session
from ..models import (
    ITEM_TYPE_SEALED,
    ITEM_TYPE_SINGLE,
    ITEM_TYPE_SLAB,
    InventoryItem,
    TikTokAuth,
    TikTokOrder,
)
from ..reporting import (
    TIKTOK_PAID_STATUSES,
    TIKTOK_REVERSE_PENDING,
    classify_tiktok_reporting_status,
    tiktok_order_is_paid,
)

router = APIRouter(route_class=CSRFProtectedRoute)
logger = logging.getLogger(__name__)


def _order_rows_select():
    """select(TikTokOrder) without raw_payload (~4 KB per order), which these
    views never read; the live feed re-queries every 10s per open tab."""
    return select(TikTokOrder).options(defer(TikTokOrder.raw_payload))


def _require_live_stream(request: Request, session: Optional[Session] = None):
    if denial := require_role_response(request, "employee"):
        return denial
    user = getattr(request.state, "current_user", None) or get_request_user(request)
    if not user:
        return redirect_to_login(request)
    try:
        if session is not None:
            allowed = has_permission(session, user, "ops.live_stream.view")
        else:
            with managed_session() as permission_session:
                allowed = has_permission(permission_session, user, "ops.live_stream.view")
    except Exception:
        allowed = False
    if not allowed:
        return HTMLResponse("You do not have permission to view this page.", status_code=403)
    return None

STREAM_CREATOR_CHOICES: tuple[dict[str, str], ...] = (
    {"id": "degencollectibles", "label": "Main", "handle": "degencollectibles"},
    {"id": "degenboss0", "label": "Secondary", "handle": "degenboss0"},
)
DEFAULT_STREAM_CREATOR = "degencollectibles"
CREATOR_ORDER_ATTRIBUTION_TIME_WINDOW = "time_window"
CREATOR_ORDER_ATTRIBUTION_AFFILIATE_ORDERS = "affiliate_orders"
CREATOR_ORDER_ATTRIBUTION_AFFILIATE_SCOPE_MISSING = "affiliate_scope_missing"
CREATOR_ORDER_ATTRIBUTION_LIVE_PRODUCTS = "live_products"
CREATOR_ORDER_ATTRIBUTION_NO_SESSION = "no_session"
CREATOR_ORDER_ATTRIBUTION_RECENT_ORDERS = "recent_orders"
STREAM_METRIC_SOURCE_TIKTOK_LIVE_SESSION = "tiktok_live_session"
STREAM_METRIC_SOURCE_LOCAL_ORDER_ESTIMATE = "local_order_estimate"
STREAM_METRIC_SOURCE_ORDER_ACTIVITY_FALLBACK = "order_activity_fallback"
RECENT_ORDER_ACTIVITY_FALLBACK_MINUTES = 30
ORDER_ACTIVITY_FALLBACK_LOOKBACK_HOURS = 12
ORDER_ACTIVITY_FALLBACK_STREAM_RANGE_MAX_DAYS = 7
LIVE_SESSION_OPEN_MAX_SECONDS = 24 * 60 * 60
# The order poll cursor is TikTok's update_time, which also moves when an old
# order ships or is delivered. Only recent, not-yet-fulfilled orders are pushed
# to the browser as new sales.
LIVE_FEED_NEW_ORDER_MAX_AGE_HOURS = 6
LIVE_FEED_FULFILLED_STATUSES = frozenset(TIKTOK_PAID_STATUSES - {"paid", "awaiting_shipment"})
_LIVE_PRODUCTS_CACHE_TTL_SECONDS = 10.0
_live_products_cache: dict[str, Any] = {}
_live_products_cache_lock = threading.Lock()
PUBLIC_LIVE_STATUS_STALE_SECONDS = 900
SURPRISE_SET_AUCTION_SKU_TYPE = "UNKNOWN"
SURPRISE_SET_GAP_MINUTES = 15
SURPRISE_SET_DOMINANT_TITLE_SHARE = 0.60
SURPRISE_SET_TOP_ITEMS_LIMIT = 5
SURPRISE_SET_BANK_UNIT_VALUE = 0.30
SURPRISE_SET_PACK_FLOOR_UNIT_VALUE = 1.50
SURPRISE_SET_PACK_FLOOR_MIN_QTY = 20
SURPRISE_SET_PRICE_CACHE_TTL_SECONDS = 6 * 60 * 60
SURPRISE_SET_CHASE_NAME_LIMIT = 2
SURPRISE_SET_MANUAL_PRICE_SETTING_KEY = "surprise_set_manual_prices"
_surprise_set_price_cache: dict[str, dict[str, Any]] = {}
_surprise_set_price_cache_lock = threading.Lock()
PUBLIC_TIKTOK_LIVE_STATUS_HEADERS = {
    "Access-Control-Allow-Origin": "*",
    "Access-Control-Allow-Methods": "GET, OPTIONS",
    "Access-Control-Allow-Headers": "Content-Type",
    "Cache-Control": "no-store, max-age=0",
}


# ---------------------------------------------------------------------------
# Helpers (only used by streamer routes)
# ---------------------------------------------------------------------------

def _stream_session_recency_key(session_data: dict) -> tuple[int, int, int]:
    end_ts = int(session_data.get("end_time") or 0)
    start_ts = int(session_data.get("start_time") or 0)
    is_active = 1 if end_ts == 0 and start_ts > 0 and not _stream_session_is_stale_open(session_data) else 0
    return (is_active, end_ts, start_ts)


def _sorted_stream_sessions() -> list[dict]:
    return sorted(_get_live_sessions_list(), key=_stream_session_recency_key, reverse=True)


def _session_username(session_data: Optional[dict]) -> str:
    if not session_data:
        return ""
    return str(session_data.get("username") or "").strip().lstrip("@").lower()


def _stream_session_is_stale_open(session_data: Optional[dict], now: Optional[datetime] = None) -> bool:
    if not session_data:
        return False
    try:
        start_ts = int(session_data.get("start_time") or 0)
        end_ts = int(session_data.get("end_time") or 0)
    except (TypeError, ValueError):
        return False
    if start_ts <= 0 or end_ts > 0:
        return False
    now_ts = int((_coerce_utc_datetime(now) or datetime.now(timezone.utc)).timestamp())
    if now_ts < start_ts or (now_ts - start_ts) <= LIVE_SESSION_OPEN_MAX_SECONDS:
        return False
    # Marathon streams keep one session open for days. Orders still arriving
    # mean it is live, not a session TikTok forgot to close.
    try:
        last_order_ts = int(session_data.get("last_order_at") or 0)
    except (TypeError, ValueError):
        last_order_ts = 0
    return not (last_order_ts and now_ts - last_order_ts <= LIVE_SESSION_ORDER_ACTIVITY_MAX_GAP_SECONDS)


def _stream_session_is_live(session_data: Optional[dict]) -> bool:
    if not session_data:
        return False
    start_ts = int(session_data.get("start_time") or 0)
    end_ts = int(session_data.get("end_time") or 0)
    if start_ts <= 0:
        return False
    if end_ts <= 0:
        return not _stream_session_is_stale_open(session_data)
    now_ts = datetime.now(timezone.utc).timestamp()
    return (now_ts - end_ts) < 900


def _stream_session_interval(session_data: Optional[dict]) -> Optional[tuple[int, int]]:
    if not session_data:
        return None
    start_ts = int(session_data.get("start_time") or 0)
    if start_ts <= 0:
        return None
    end_ts = int(session_data.get("end_time") or 0)
    if end_ts <= 0:
        if _stream_session_is_stale_open(session_data):
            return None
        end_ts = int(datetime.now(timezone.utc).timestamp())
    if end_ts < start_ts:
        end_ts = start_ts
    return start_ts, end_ts


def _overlapping_creator_handles(session_data: Optional[dict], creator: str) -> list[str]:
    return sorted({_session_username(session) for session in _overlapping_creator_sessions(session_data, creator)})


def _overlapping_creator_sessions(session_data: Optional[dict], creator: str) -> list[dict]:
    selected_interval = _stream_session_interval(session_data)
    if not selected_interval:
        return []
    selected_id = str((session_data or {}).get("id") or "").strip()
    selected_start, selected_end = selected_interval
    overlaps: list[dict] = []
    for other in _sorted_stream_sessions():
        other_username = _session_username(other)
        if other_username == creator or not _normalize_creator(other_username):
            continue
        if selected_id and str(other.get("id") or "").strip() == selected_id:
            continue
        other_interval = _stream_session_interval(other)
        if not other_interval:
            continue
        other_start, other_end = other_interval
        if max(selected_start, other_start) <= min(selected_end, other_end):
            copied = dict(other)
            copied["ok"] = True
            overlaps.append(copied)
    return overlaps


def _normalize_creator(value: Optional[str]) -> str:
    creator = str(value or "").strip().lstrip("@").lower()
    allowed = {choice["id"] for choice in STREAM_CREATOR_CHOICES}
    return creator if creator in allowed else ""


def _creator_label(creator: str) -> str:
    for choice in STREAM_CREATOR_CHOICES:
        if choice["id"] == creator:
            return f"{choice['label']} - @{choice['handle']}"
    return f"@{creator}" if creator else ""


def _creator_options(selected_creator: str) -> list[dict[str, Any]]:
    return [
        {
            "id": choice["id"],
            "label": f"{choice['label']} - @{choice['handle']}",
            "handle": choice["handle"],
            "selected": choice["id"] == selected_creator,
        }
        for choice in STREAM_CREATOR_CHOICES
    ]


def _streamer_url(selected_creator: str = "", selected_stream_id: str = "") -> str:
    params: dict[str, str] = {}
    if selected_creator and selected_creator != DEFAULT_STREAM_CREATOR:
        params["creator"] = selected_creator
    if selected_stream_id:
        params["stream"] = selected_stream_id
    return "/tiktok/streamer" + (f"?{urlencode(params)}" if params else "")


def _surprise_set_price_editor_url(selected_creator: str = "", selected_stream_id: str = "") -> str:
    params: dict[str, str] = {}
    if selected_creator and selected_creator != DEFAULT_STREAM_CREATOR:
        params["creator"] = selected_creator
    if selected_stream_id:
        params["stream"] = selected_stream_id
    return "/tiktok/streamer/surprise-set-prices" + (f"?{urlencode(params)}" if params else "")


def _find_stream_session(stream_id: Optional[str]) -> Optional[dict]:
    wanted = str(stream_id or "").strip()
    if not wanted:
        return None
    for session_data in _get_live_sessions_list():
        if str(session_data.get("id") or "").strip() == wanted:
            selected = dict(session_data)
            selected["ok"] = True
            return selected
    return None


def _creator_from_stream_id(stream_id: Optional[str]) -> str:
    session_data = _find_stream_session(stream_id)
    return _normalize_creator(_session_username(session_data))


def _creator_stream_sessions(creator: str) -> list[dict]:
    sessions = []
    for session_data in _sorted_stream_sessions():
        if _session_username(session_data) == creator:
            copied = dict(session_data)
            copied["ok"] = True
            sessions.append(copied)
    return sessions


def _format_stream_session_label(session_data: dict) -> str:
    title = str(session_data.get("title") or "").strip() or "Untitled live"
    username = str(session_data.get("username") or "").strip()
    start_ts = int(session_data.get("start_time") or 0)
    date_label = ""
    if start_ts > 0:
        start_dt = datetime.fromtimestamp(start_ts, tz=PACIFIC_TZ)
        date_label = f"{start_dt.strftime('%b')} {start_dt.day}"
    bits = [title]
    if username:
        bits.append(f"@{username}")
    if date_label:
        bits.append(date_label)
    return " - ".join(bits)


def _build_stream_context(
    selected_creator: Optional[str] = None,
    legacy_stream_id: Optional[str] = None,
) -> dict[str, Any]:
    creator = _normalize_creator(selected_creator) or _creator_from_stream_id(legacy_stream_id) or DEFAULT_STREAM_CREATOR
    creator_sessions = _creator_stream_sessions(creator)
    live_session = next(
        (session_data for session_data in creator_sessions if not _stream_session_is_stale_open(session_data)),
        None,
    )
    snapshot = _get_live_session_snapshot()
    if not live_session and snapshot.get("ok") and _session_username(snapshot) == creator:
        live_session = dict(snapshot)
        if _stream_session_is_stale_open(live_session):
            live_session = None

    start = None
    end = None
    source = "creator"

    if live_session and live_session.get("ok"):
        start_ts = int(live_session.get("start_time") or 0)
        end_ts = int(live_session.get("end_time") or 0)
        if start_ts > 0:
            start = datetime.fromtimestamp(start_ts, tz=timezone.utc)
            end = datetime.fromtimestamp(end_ts, tz=timezone.utc) if end_ts > 0 else None
    overlap_handles = _overlapping_creator_handles(live_session, creator) if live_session else []
    if start is None:
        order_attribution = CREATOR_ORDER_ATTRIBUTION_NO_SESSION
    elif overlap_handles:
        order_attribution = CREATOR_ORDER_ATTRIBUTION_LIVE_PRODUCTS
    else:
        order_attribution = CREATOR_ORDER_ATTRIBUTION_TIME_WINDOW

    return {
        "selected_creator": creator,
        "selected_creator_label": _creator_label(creator),
        "selected_stream_id": str(live_session.get("id") or "") if live_session else "",
        "selected_stream_label": _format_stream_session_label(live_session) if live_session else "",
        "start": start,
        "end": end,
        "source": source,
        "sessions": creator_sessions,
        "live_session": live_session,
        "is_live": _stream_session_is_live(live_session) if live_session else False,
        "creator_filter_enabled": True,
        "creator_order_attribution": order_attribution,
        "creator_order_overlap_handles": overlap_handles,
    }


def _order_affiliate_creator(order: TikTokOrder) -> str:
    return _normalize_creator(getattr(order, "affiliate_creator_username", None))


def _order_has_affiliate_creator_signal(order: TikTokOrder) -> bool:
    if str(getattr(order, "affiliate_creator_username", "") or "").strip():
        return True
    raw = getattr(order, "affiliate_attribution_json", "") or ""
    if not raw or raw == "{}":
        return False
    try:
        data = json.loads(raw)
    except Exception:
        return False
    if not isinstance(data, dict):
        return False
    creator = (
        data.get("affiliate_creator_username")
        or data.get("creator_username")
        or data.get("creator_handle")
        or data.get("username")
    )
    return bool(str(creator or "").strip())


def _order_matches_affiliate_creator(order: TikTokOrder, selected_creator: str) -> bool:
    creator = _normalize_creator(selected_creator)
    if not creator:
        return True
    if _order_affiliate_creator(order) == creator:
        return True
    raw = getattr(order, "affiliate_attribution_json", "") or ""
    if not raw or raw == "{}":
        return False
    try:
        data = json.loads(raw)
    except Exception:
        return False
    candidates = data.get("creator_usernames") or []
    if isinstance(candidates, str):
        candidates = [candidates]
    if not isinstance(candidates, list):
        return False
    return any(_normalize_creator(candidate) == creator for candidate in candidates)


def _order_created_within(
    order: TikTokOrder,
    start: Optional[datetime],
    end: Optional[datetime],
) -> bool:
    created = _coerce_utc_datetime(getattr(order, "created_at", None))
    if created is None:
        return False
    if start is not None and created < start:
        return False
    if end is not None and created > end:
        return False
    return True


def _filter_orders_to_affiliate_creator(
    orders: list[TikTokOrder],
    stream_context: Optional[dict[str, Any]],
) -> list[TikTokOrder]:
    """Split a shared-shop order list to the selected creator, honestly.

    TikTok does not expose per-creator order attribution for DC LLC's in-house
    shared-shop livestreams (``affiliate_creator_username`` is never populated in
    production), so we must never duplicate GMV across both creators nor present
    a deceptive false-zero. Resolution order:

    1. Authoritative TikTok creator attribution, if ever present, always wins.
    2. If overlapping shared-shop lives require attribution but TikTok scope is
       missing, return nothing instead of duplicating the same orders.
    3. Otherwise, if this creator's live window is known, return a clearly-labeled
       estimate by order time (the UI marks it non-authoritative).
    4. Otherwise (idle, no window): the MAIN creator maps to the whole DC LLC shop;
       the SECONDARY creator has no honest per-creator view, so return nothing.
    """
    stream_context = stream_context or {}
    if stream_context.get("creator_order_attribution") == CREATOR_ORDER_ATTRIBUTION_AFFILIATE_SCOPE_MISSING:
        return []
    if not stream_context.get("creator_filter_enabled"):
        return orders
    selected_creator = _normalize_creator(stream_context.get("selected_creator"))
    if not selected_creator:
        return orders
    if stream_context.get("creator_order_attribution") == CREATOR_ORDER_ATTRIBUTION_AFFILIATE_ORDERS:
        return [order for order in orders if _order_matches_affiliate_creator(order, selected_creator)]
    start = _coerce_utc_datetime(stream_context.get("start"))
    end = _coerce_utc_datetime(stream_context.get("end"))
    if start is not None:
        return [
            order
            for order in orders
            if _order_created_within(order, start, end)
            and (
                not _order_has_affiliate_creator_signal(order)
                or _order_matches_affiliate_creator(order, selected_creator)
            )
        ]
    if selected_creator == DEFAULT_STREAM_CREATOR:
        return orders
    return []


def _has_affiliate_creator_orders(
    session: Optional[Session],
    stream_context: Optional[dict[str, Any]],
    *,
    fallback_start: Optional[datetime] = None,
) -> bool:
    if session is None:
        return False
    stream_context = stream_context or {}
    selected_creator = _normalize_creator(stream_context.get("selected_creator"))
    if not selected_creator:
        return False
    start = _coerce_utc_datetime(stream_context.get("start")) or _coerce_utc_datetime(fallback_start)
    end = _coerce_utc_datetime(stream_context.get("end"))
    query = _order_rows_select().where(TikTokOrder.affiliate_creator_username == selected_creator)
    if start is not None:
        query = query.where(TikTokOrder.created_at >= start)
    if end is not None:
        query = query.where(TikTokOrder.created_at <= end)
    rows = session.exec(query.order_by(TikTokOrder.created_at.desc(), TikTokOrder.id.desc()).limit(25)).all()
    return any(_is_enriched_order(order) and tiktok_order_is_paid(order) for order in rows)


def _finalize_creator_order_attribution(
    session: Optional[Session],
    stream_context: Optional[dict[str, Any]],
) -> dict[str, Any]:
    context = dict(stream_context or {})
    if not context.get("creator_filter_enabled"):
        return context
    affiliate_scope_authorized = tiktok_affiliate_order_scope_authorized(session)
    context["affiliate_order_scope_authorized"] = affiliate_scope_authorized
    if _has_affiliate_creator_orders(session, context):
        context["creator_order_attribution"] = CREATOR_ORDER_ATTRIBUTION_AFFILIATE_ORDERS
        context["creator_order_overlap_handles"] = []
        return context
    selected_creator = _normalize_creator(context.get("selected_creator"))
    attribution = context.get("creator_order_attribution")
    if (
        not affiliate_scope_authorized
        and (
            attribution == CREATOR_ORDER_ATTRIBUTION_LIVE_PRODUCTS
            or (selected_creator != DEFAULT_STREAM_CREATOR and attribution == CREATOR_ORDER_ATTRIBUTION_NO_SESSION)
        )
    ):
        context["creator_order_attribution"] = CREATOR_ORDER_ATTRIBUTION_AFFILIATE_SCOPE_MISSING
    return context


def _build_effective_stream_context(
    session: Optional[Session],
    selected_creator: Optional[str] = None,
    legacy_stream_id: Optional[str] = None,
) -> dict[str, Any]:
    context = _finalize_creator_order_attribution(
        session,
        _build_stream_context(selected_creator, legacy_stream_id=legacy_stream_id),
    )
    context = _apply_order_activity_fallback(session, context)
    return _finalize_creator_order_attribution(session, context)


def _coerce_utc_datetime(value: Optional[datetime]) -> Optional[datetime]:
    if value is None:
        return None
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _pacific_today_start_utc(now: Optional[datetime] = None) -> datetime:
    now_utc = _coerce_utc_datetime(now) or datetime.now(timezone.utc)
    today_pacific = now_utc.astimezone(PACIFIC_TZ).replace(hour=0, minute=0, second=0, microsecond=0)
    return today_pacific.astimezone(timezone.utc)


def _session_end_datetime(session_data: Optional[dict[str, Any]]) -> Optional[datetime]:
    if not session_data:
        return None
    try:
        end_ts = int(session_data.get("end_time") or 0)
    except (TypeError, ValueError):
        end_ts = 0
    if end_ts <= 0:
        return None
    return datetime.fromtimestamp(end_ts, tz=timezone.utc)


def _latest_known_stream_end(stream_context: Optional[dict[str, Any]]) -> Optional[datetime]:
    stream_context = stream_context or {}
    candidates: list[datetime] = []
    if end_dt := _session_end_datetime(stream_context.get("live_session")):
        candidates.append(end_dt)
    for session_data in stream_context.get("sessions") or []:
        if end_dt := _session_end_datetime(session_data):
            candidates.append(end_dt)
    return max(candidates) if candidates else None


def _recent_order_activity_fallback_start(
    stream_context: Optional[dict[str, Any]],
    now: Optional[datetime] = None,
) -> datetime:
    now_utc = _coerce_utc_datetime(now) or datetime.now(timezone.utc)
    recent_cutoff = now_utc - timedelta(minutes=RECENT_ORDER_ACTIVITY_FALLBACK_MINUTES)
    latest_end = _latest_known_stream_end(stream_context)
    if latest_end:
        return max(latest_end, recent_cutoff)
    return recent_cutoff


def _infer_order_activity_fallback_start(
    session: Optional[Session],
    stream_context: Optional[dict[str, Any]],
    fallback_start: datetime,
    *,
    now: Optional[datetime] = None,
) -> datetime:
    if session is None:
        return fallback_start

    stream_context = stream_context or {}
    now_utc = _coerce_utc_datetime(now) or datetime.now(timezone.utc)
    fallback_start = _coerce_utc_datetime(fallback_start) or now_utc
    lookback_start = now_utc - timedelta(hours=ORDER_ACTIVITY_FALLBACK_LOOKBACK_HOURS)
    latest_end = _latest_known_stream_end(stream_context)
    if latest_end and latest_end > lookback_start:
        lookback_start = latest_end

    account_scope = _stream_account_scope_for_context(session, stream_context)
    query = (
        _order_rows_select()
        .where(TikTokOrder.created_at >= lookback_start, TikTokOrder.created_at <= now_utc)
        .order_by(TikTokOrder.created_at.desc())
    )
    query = _apply_tiktok_account_scope(query, account_scope)
    rows = session.exec(query).all()
    order_times = [
        _coerce_utc_datetime(order.created_at)
        for order in rows
        if _is_enriched_order(order) and tiktok_order_is_paid(order)
    ]
    order_times = [ts for ts in order_times if ts is not None]
    if not order_times:
        return fallback_start

    order_times.sort(reverse=True)
    latest_order_at = order_times[0]
    if latest_order_at < fallback_start:
        return fallback_start

    gap = timedelta(minutes=RECENT_ORDER_ACTIVITY_FALLBACK_MINUTES)
    activity_start = latest_order_at
    previous_at = latest_order_at
    for order_at in order_times[1:]:
        if previous_at - order_at > gap:
            break
        activity_start = order_at
        previous_at = order_at

    return activity_start


def _persisted_stream_range_fallback_start(
    activity_start: datetime,
    stream_context: Optional[dict[str, Any]] = None,
    *,
    now: Optional[datetime] = None,
) -> Optional[datetime]:
    """Return the saved stream start only when it can describe the current order run.

    The saved range auto-follows TikTok's latest reported session. Once that
    session has ended, its start must not be reused for a later burst of orders:
    that widened the live feed back to the previous stream.
    """
    start = _coerce_utc_datetime(_stream_range.get("start"))
    if start is None:
        return None
    now_utc = _coerce_utc_datetime(now) or datetime.now(timezone.utc)
    if start > now_utc:
        return None
    if now_utc - start > timedelta(days=ORDER_ACTIVITY_FALLBACK_STREAM_RANGE_MAX_DAYS):
        return None
    ended_at = [
        end
        for end in (_coerce_utc_datetime(_stream_range.get("end")), _latest_known_stream_end(stream_context))
        if end is not None and end >= start
    ]
    # Orders that kept flowing past a (possibly lagging) end still belong to that
    # stream; a gap means the current activity is a new run.
    gap = timedelta(minutes=RECENT_ORDER_ACTIVITY_FALLBACK_MINUTES)
    if ended_at and max(ended_at) + gap < activity_start:
        return None
    return start


def _has_fresh_creator_order_activity(
    session: Optional[Session],
    stream_context: Optional[dict[str, Any]],
    fallback_start: datetime,
    *,
    now: Optional[datetime] = None,
) -> bool:
    if session is None:
        return False
    stream_context = stream_context or {}
    selected_creator = stream_context.get("selected_creator") or DEFAULT_STREAM_CREATOR

    now_utc = _coerce_utc_datetime(now) or datetime.now(timezone.utc)
    recent_cutoff = now_utc - timedelta(minutes=RECENT_ORDER_ACTIVITY_FALLBACK_MINUTES)
    activity_start = max(_coerce_utc_datetime(fallback_start) or recent_cutoff, recent_cutoff)
    if _has_affiliate_creator_orders(
        session,
        {**stream_context, "start": activity_start, "end": None},
    ):
        return True

    account_scope = _stream_account_scope_for_context(session, stream_context)
    if selected_creator != DEFAULT_STREAM_CREATOR and not _account_scope_has_identity(account_scope):
        return False
    query = _order_rows_select().where(TikTokOrder.created_at >= activity_start)
    query = _apply_tiktok_account_scope(query, account_scope)
    rows = session.exec(query.order_by(TikTokOrder.created_at.desc(), TikTokOrder.id.desc()).limit(50)).all()
    return any(_is_enriched_order(order) and tiktok_order_is_paid(order) for order in rows)


def _apply_order_activity_fallback(
    session: Optional[Session],
    stream_context: Optional[dict[str, Any]],
    *,
    now: Optional[datetime] = None,
) -> dict[str, Any]:
    stream_context = dict(stream_context or {})
    if not stream_context.get("creator_filter_enabled"):
        return stream_context
    if stream_context.get("is_live"):
        return stream_context
    account_scope = _stream_account_scope_for_context(session, stream_context)
    fallback_start = _recent_order_activity_fallback_start(stream_context, now)
    has_creator_attributed_activity = _has_affiliate_creator_orders(
        session,
        {**stream_context, "start": fallback_start, "end": None},
    )
    if (
        stream_context.get("selected_creator") != DEFAULT_STREAM_CREATOR
        and not _account_scope_has_identity(account_scope)
        and not has_creator_attributed_activity
    ):
        return stream_context

    if not has_creator_attributed_activity and not _has_fresh_creator_order_activity(
        session,
        stream_context,
        fallback_start,
        now=now,
    ):
        return stream_context
    if not has_creator_attributed_activity or _account_scope_has_identity(account_scope):
        activity_start = _infer_order_activity_fallback_start(
            session,
            stream_context,
            fallback_start,
            now=now,
        )
        fallback_start = (
            _persisted_stream_range_fallback_start(activity_start, stream_context, now=now)
            or activity_start
        )

    stream_context.update(
        {
            "selected_stream_id": "",
            "selected_stream_label": "Fresh TikTok order activity",
            "start": fallback_start,
            "end": None,
            "source": STREAM_METRIC_SOURCE_ORDER_ACTIVITY_FALLBACK,
            "live_session": {},
            "is_live": True,
            "creator_order_attribution": CREATOR_ORDER_ATTRIBUTION_RECENT_ORDERS,
            "creator_order_overlap_handles": [],
            "order_activity_fallback": True,
        }
    )
    return stream_context


def _isoformat_utc(value: Optional[datetime]) -> Optional[str]:
    if value is None:
        return None
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc).isoformat()


def _timestamp_iso(session_data: dict[str, Any], key: str) -> Optional[str]:
    try:
        timestamp = int(session_data.get(key) or 0)
    except (TypeError, ValueError):
        timestamp = 0
    if timestamp <= 0:
        return None
    return datetime.fromtimestamp(timestamp, tz=timezone.utc).isoformat()


def _public_tiktok_live_status_payload(session: Optional[Session] = None) -> dict[str, Any]:
    checked_at = _get_live_sessions_list_checked_at()
    checked_at_text = _isoformat_utc(checked_at)
    channels: list[dict[str, Any]] = []

    for choice in STREAM_CREATOR_CHOICES:
        context = _build_effective_stream_context(session, choice["id"])
        live_session = context.get("live_session") or {}
        fallback_active = bool(context.get("order_activity_fallback"))
        session_title = str(live_session.get("title") or "").strip() or None
        if fallback_active:
            session_title = "Fresh TikTok order activity"
        is_live = bool(context.get("is_live")) and (checked_at is not None or fallback_active)
        status_source = (
            "fresh_orders"
            if fallback_active
            else (STREAM_METRIC_SOURCE_TIKTOK_LIVE_SESSION if is_live else "none")
        )
        channels.append(
            {
                "id": choice["id"],
                "label": choice["label"],
                "handle": f"@{choice['handle']}",
                "url": f"https://www.tiktok.com/@{choice['handle']}",
                "isLive": is_live,
                "statusSource": status_source,
                "title": session_title,
                "startedAt": _timestamp_iso(live_session, "start_time"),
                "endedAt": _timestamp_iso(live_session, "end_time"),
                "lastCheckedAt": checked_at_text,
            }
        )

    return {
        "ok": checked_at is not None,
        "source": "ops-tiktok-live-session-cache",
        "generatedAt": datetime.now(timezone.utc).isoformat(),
        "updatedAt": checked_at_text,
        "staleAfterSeconds": PUBLIC_LIVE_STATUS_STALE_SECONDS,
        "channels": channels,
    }


@router.options("/public/tiktok/live-status")
def public_tiktok_live_status_options():
    return JSONResponse({}, headers=PUBLIC_TIKTOK_LIVE_STATUS_HEADERS)


@router.get("/public/tiktok/live-status")
def public_tiktok_live_status(session: Optional[Session] = Depends(get_session)):
    db_session = session if hasattr(session, "exec") else None
    return JSONResponse(
        _public_tiktok_live_status_payload(db_session),
        headers=PUBLIC_TIKTOK_LIVE_STATUS_HEADERS,
    )


def _stream_context_cache_key(stream_context: Optional[dict[str, Any]]) -> tuple:
    stream_context = stream_context or {}
    start = stream_context.get("start")
    end = stream_context.get("end")
    return (
        stream_context.get("selected_creator"),
        stream_context.get("selected_stream_id"),
        start.isoformat() if isinstance(start, datetime) else "",
        end.isoformat() if isinstance(end, datetime) else "",
        stream_context.get("source") or "",
        stream_context.get("creator_order_attribution") or "",
    )


def _clean_account_identifier(value: Any) -> str:
    return str(value or "").strip()


def _clean_creator_match_text(value: Any) -> str:
    return "".join(ch for ch in str(value or "").strip().lstrip("@").lower() if ch.isalnum())


def _new_account_scope(selected_creator: str = "") -> dict[str, Any]:
    return {
        "shop_ids": set(),
        "shop_ciphers": set(),
        "seller_ids": set(),
        "include_unattributed": selected_creator == DEFAULT_STREAM_CREATOR,
        "source": "",
    }


def _add_account_scope_value(scope: dict[str, Any], key: str, value: Any) -> None:
    cleaned = _clean_account_identifier(value)
    if not cleaned:
        return
    if key == "shop_ids" and cleaned.startswith("pending:"):
        return
    scope.setdefault(key, set()).add(cleaned)


def _account_scope_has_identity(scope: Optional[dict[str, Any]]) -> bool:
    scope = scope or {}
    return bool(scope.get("shop_ids") or scope.get("shop_ciphers") or scope.get("seller_ids"))


def _account_scope_from_live_session(
    live_session: Optional[dict[str, Any]],
    selected_creator: str = "",
) -> dict[str, Any]:
    scope = _new_account_scope(selected_creator)
    if not live_session:
        return scope
    for key in ("shop_id", "shopId", "tiktok_shop_id", "tiktokShopId"):
        _add_account_scope_value(scope, "shop_ids", live_session.get(key))
    for key in ("shop_cipher", "shopCipher"):
        _add_account_scope_value(scope, "shop_ciphers", live_session.get(key))
    for key in ("seller_id", "sellerId"):
        _add_account_scope_value(scope, "seller_ids", live_session.get(key))
    if _account_scope_has_identity(scope):
        scope["source"] = "live_session"
    return scope


def _auth_row_matches_creator(auth_row: TikTokAuth, selected_creator: str) -> bool:
    creator_key = _clean_creator_match_text(selected_creator)
    if not creator_key:
        return False
    for value in (
        auth_row.shop_name,
        auth_row.seller_name,
        auth_row.open_id,
        auth_row.tiktok_shop_id,
        auth_row.shop_cipher,
        auth_row.raw_payload,
    ):
        text_key = _clean_creator_match_text(value)
        if creator_key and creator_key in text_key:
            return True
    return False


def _add_auth_row_to_account_scope(scope: dict[str, Any], auth_row: TikTokAuth) -> None:
    _add_account_scope_value(scope, "shop_ids", auth_row.tiktok_shop_id)
    _add_account_scope_value(scope, "shop_ciphers", auth_row.shop_cipher)
    _add_account_scope_value(scope, "seller_ids", auth_row.seller_id)


def _stream_account_scope_for_context(
    session: Optional[Session],
    stream_context: Optional[dict[str, Any]],
) -> dict[str, Any]:
    stream_context = stream_context or {}
    selected_creator = stream_context.get("selected_creator") or DEFAULT_STREAM_CREATOR
    scope = _account_scope_from_live_session(stream_context.get("live_session"), selected_creator)
    if _account_scope_has_identity(scope) or session is None:
        return scope

    configured_shop_id = (settings.tiktok_shop_id or "").strip()
    configured_shop_cipher = (settings.tiktok_shop_cipher or "").strip()
    if selected_creator == DEFAULT_STREAM_CREATOR:
        _add_account_scope_value(scope, "shop_ids", configured_shop_id)
        _add_account_scope_value(scope, "shop_ciphers", configured_shop_cipher)

    auth_rows = list(
        session.exec(select(TikTokAuth).order_by(TikTokAuth.updated_at.desc(), TikTokAuth.id.desc())).all()
    )
    if selected_creator == DEFAULT_STREAM_CREATOR:
        if not _account_scope_has_identity(scope) and len(auth_rows) == 1:
            _add_auth_row_to_account_scope(scope, auth_rows[0])
            scope["source"] = "single_auth"
        elif _account_scope_has_identity(scope):
            scope["source"] = "configured_main"
        return scope

    matched = [row for row in auth_rows if _auth_row_matches_creator(row, selected_creator)]
    if not matched:
        non_main_rows = [
            row
            for row in auth_rows
            if not (
                (configured_shop_id and row.tiktok_shop_id == configured_shop_id)
                or (configured_shop_cipher and row.shop_cipher == configured_shop_cipher)
            )
        ]
        if len(non_main_rows) == 1:
            matched = non_main_rows
    for row in matched:
        _add_auth_row_to_account_scope(scope, row)
    if matched and _account_scope_has_identity(scope):
        scope["source"] = "auth_row"
    return scope


def _apply_tiktok_account_scope(stmt, account_scope: Optional[dict[str, Any]]):
    if not _account_scope_has_identity(account_scope):
        return stmt
    account_scope = account_scope or {}
    shop_ids = sorted(account_scope.get("shop_ids") or [])
    shop_ciphers = sorted(account_scope.get("shop_ciphers") or [])
    seller_ids = sorted(account_scope.get("seller_ids") or [])
    predicates = []
    if shop_ids:
        predicates.append(TikTokOrder.shop_id.in_(shop_ids))
    if shop_ciphers:
        predicates.append(TikTokOrder.shop_cipher.in_(shop_ciphers))
    if seller_ids:
        predicates.append(TikTokOrder.seller_id.in_(seller_ids))
    predicate = (
        or_(*predicates)
        if len(predicates) > 1
        else (predicates[0] if predicates else None)
    )
    if account_scope.get("include_unattributed"):
        unattributed = (
            and_(
                TikTokOrder.shop_id == None,
                TikTokOrder.shop_cipher == None,
                TikTokOrder.seller_id == None,
            )
        )
        predicate = or_(predicate, unattributed) if predicate is not None else unattributed
    if predicate is None:
        return stmt
    return stmt.where(predicate)


def _creator_order_rows_are_precise(stream_context: Optional[dict[str, Any]]) -> bool:
    stream_context = stream_context or {}
    if not stream_context.get("creator_filter_enabled"):
        return True
    attribution = stream_context.get("creator_order_attribution")
    selected_creator = _normalize_creator(stream_context.get("selected_creator"))
    if attribution == CREATOR_ORDER_ATTRIBUTION_NO_SESSION:
        return selected_creator == DEFAULT_STREAM_CREATOR
    return attribution in {
        CREATOR_ORDER_ATTRIBUTION_TIME_WINDOW,
        CREATOR_ORDER_ATTRIBUTION_AFFILIATE_ORDERS,
        CREATOR_ORDER_ATTRIBUTION_LIVE_PRODUCTS,
        CREATOR_ORDER_ATTRIBUTION_RECENT_ORDERS,
    }


def _creator_order_attribution_message(stream_context: Optional[dict[str, Any]]) -> str:
    stream_context = stream_context or {}
    attribution = stream_context.get("creator_order_attribution")
    selected_creator = _normalize_creator(stream_context.get("selected_creator"))
    is_main_creator = bool(selected_creator) and selected_creator == DEFAULT_STREAM_CREATOR
    if attribution == CREATOR_ORDER_ATTRIBUTION_AFFILIATE_ORDERS:
        return "Filtering by TikTok creator order attribution."
    if attribution == CREATOR_ORDER_ATTRIBUTION_AFFILIATE_SCOPE_MISSING:
        return (
            "TikTok does not expose per-creator order attribution for this shared shop; "
            "this overlapping feed is paused instead of duplicating orders."
        )
    if attribution == CREATOR_ORDER_ATTRIBUTION_LIVE_PRODUCTS:
        handles = [f"@{h}" for h in stream_context.get("creator_order_overlap_handles") or []]
        suffix = f" (overlapping with {', '.join(handles)})" if handles else ""
        return (
            "Estimated from the live products shown in this window"
            f"{suffix} — by product, not TikTok order attribution."
        )
    if attribution == CREATOR_ORDER_ATTRIBUTION_TIME_WINDOW:
        return (
            "Estimated from this creator's live window (by order time) — "
            "TikTok does not expose per-creator order attribution."
        )
    if attribution == CREATOR_ORDER_ATTRIBUTION_NO_SESSION:
        if is_main_creator:
            return (
                "Showing the whole DC LLC shop — TikTok does not expose per-creator "
                "order attribution, and no live window is active."
            )
        return (
            "No active live window for this creator. Per-creator orders aren't available "
            "from TikTok; start a live to see a window estimate."
        )
    if attribution == CREATOR_ORDER_ATTRIBUTION_RECENT_ORDERS:
        return "TikTok live session API has not reported this stream yet; showing fresh TikTok orders since the last known stream ended."
    return ""


def _creator_feed_without_order_signal(stream_context: Optional[dict[str, Any]]) -> bool:
    stream_context = stream_context or {}
    if not stream_context.get("creator_filter_enabled"):
        return False
    selected_creator = _normalize_creator(stream_context.get("selected_creator"))
    if not selected_creator or selected_creator == DEFAULT_STREAM_CREATOR:
        return False
    if _coerce_utc_datetime(stream_context.get("start")) is not None:
        return False
    return stream_context.get("creator_order_attribution") in {
        CREATOR_ORDER_ATTRIBUTION_NO_SESSION,
        CREATOR_ORDER_ATTRIBUTION_AFFILIATE_SCOPE_MISSING,
    }


def _parse_order_line_items(order: TikTokOrder) -> list[dict[str, Any]]:
    items: list[dict[str, Any]] = []
    for field_name in ("line_items_json", "line_items_summary_json"):
        raw_text = getattr(order, field_name, "") or ""
        try:
            raw_items = json.loads(raw_text) if raw_text else []
        except (json.JSONDecodeError, TypeError):
            raw_items = []
        if isinstance(raw_items, dict):
            raw_items = [raw_items]
        if isinstance(raw_items, list):
            items.extend([item for item in raw_items if isinstance(item, dict)])
    return items


def _order_product_ids(order: TikTokOrder) -> set[str]:
    product_ids: set[str] = set()
    for item in _parse_order_line_items(order):
        product_id = str(
            item.get("product_id") or item.get("item_id") or item.get("id") or ""
        ).strip()
        if product_id:
            product_ids.add(product_id)
    return product_ids


def _safe_metric_float(value: Any, default: float = 0.0) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def _safe_metric_int(value: Any, default: int = 0) -> int:
    try:
        return int(float(value))
    except (TypeError, ValueError):
        return default


def _session_metric_float(session_data: Optional[dict], key: str, default: float = 0.0) -> float:
    return _safe_metric_float((session_data or {}).get(key), default)


def _session_metric_int(session_data: Optional[dict], key: str, default: int = 0) -> int:
    return _safe_metric_int((session_data or {}).get(key), default)


def _session_avg_price(session_data: Optional[dict]) -> float:
    avg_price = _session_metric_float(session_data, "avg_price")
    if avg_price > 0:
        return avg_price
    gmv = _session_metric_float(session_data, "gmv")
    items = _session_metric_int(session_data, "items_sold") or _session_metric_int(session_data, "sku_orders")
    return gmv / items if gmv > 0 and items > 0 else 0.0


def _session_datetime_window(session_data: Optional[dict]) -> tuple[Optional[datetime], Optional[datetime]]:
    interval = _stream_session_interval(session_data)
    if not interval:
        return None, None
    start_ts, end_ts = interval
    return datetime.fromtimestamp(start_ts, tz=timezone.utc), datetime.fromtimestamp(end_ts, tz=timezone.utc)


def _line_item_product_id(item: dict[str, Any]) -> str:
    return str(item.get("product_id") or item.get("item_id") or item.get("id") or "").strip()


def _line_item_title(item: dict[str, Any]) -> str:
    return str(
        item.get("product_name") or item.get("title") or item.get("item_name") or item.get("sku_name") or ""
    ).strip() or "Unknown item"


def _line_item_quantity(item: dict[str, Any]) -> int:
    return max(_safe_metric_int(item.get("quantity") or item.get("sku_quantity") or item.get("qty"), 1), 1)


def _line_item_unit_price(item: dict[str, Any]) -> float:
    for key in ("sale_price", "sku_sale_price", "price", "unit_price", "original_price"):
        if item.get(key) not in (None, ""):
            value = _safe_metric_float(item.get(key), 0.0)
            if value > 0:
                return value
    return 0.0


def _line_item_image(item: dict[str, Any]) -> Optional[str]:
    return str(item.get("sku_image") or item.get("product_image") or item.get("image_url") or "").strip() or None


def _parse_first_order_line_items(order: TikTokOrder) -> list[dict[str, Any]]:
    for field_name in ("line_items_json", "line_items_summary_json"):
        raw_text = getattr(order, field_name, "") or ""
        try:
            raw_items = json.loads(raw_text) if raw_text else []
        except (json.JSONDecodeError, TypeError):
            raw_items = []
        if isinstance(raw_items, dict):
            raw_items = [raw_items]
        if isinstance(raw_items, list):
            items = [item for item in raw_items if isinstance(item, dict)]
            if items:
                return items
    return []


def _line_item_sku_type(item: dict[str, Any]) -> str:
    return str(item.get("sku_type") or item.get("skuType") or "").strip().upper()


def _surprise_set_item_title(item: dict[str, Any]) -> str:
    for key in (
        "surprise_set_name",
        "set_name",
        "live_product_name",
        "product_name",
        "product_title",
        "title",
        "item_name",
        "sku_name",
    ):
        title = str(item.get(key) or "").strip()
        if title:
            return " ".join(title.split())
    return "Unknown surprise set"


def _surprise_set_order_key(order: TikTokOrder) -> str:
    return str(order.tiktok_order_id or order.order_number or order.id or "").strip()


def _surprise_set_datetime(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _surprise_set_time_label(value: datetime) -> str:
    local_value = _surprise_set_datetime(value).astimezone(PACIFIC_TZ)
    return local_value.strftime("%I:%M %p").lstrip("0")


def _surprise_set_date_label(value: datetime) -> str:
    local_value = _surprise_set_datetime(value).astimezone(PACIFIC_TZ)
    return local_value.strftime("%b %d").replace(" 0", " ")


def _surprise_set_value_key(value: Any) -> str:
    return re.sub(r"[^a-z0-9]+", "", str(value or "").lower())


def _surprise_set_display_norm(value: Any) -> str:
    return re.sub(r"\s+", " ", re.sub(r"[^a-z0-9]+", " ", str(value or "").lower())).strip()


def _surprise_set_is_bank_floor(title: str) -> bool:
    key = _surprise_set_value_key(title)
    return key in {"bangex", "bagnex", "bnagex", "bngaex", "bagngex"}


def _surprise_set_is_pack_floor(title: str, qty: int) -> bool:
    if qty < SURPRISE_SET_PACK_FLOOR_MIN_QTY:
        return False
    norm = _surprise_set_display_norm(title)
    return any(token in norm for token in ("booster pack", "sleeved pack", "sleeve pack"))


def _canonical_surprise_set_price_query(title: str) -> str:
    query = _surprise_set_display_norm(title)
    replacements = {
        "bagn ex": "bang ex",
        "choas": "chaos",
        "cahos": "chaos",
        "synphonia": "symphonia",
        "masquederade": "masquerade",
        "reighn": "reign",
        "etb": "elite trainer box",
        "heros": "heroes",
        "lances": "lance's",
        "lance s": "lance's",
        "gyerados": "gyarados",
        "gyrados": "gyarados",
        "latios ex box": "latios ex collection box",
        "latias ex box": "latias ex collection box",
    }
    for wrong, right in replacements.items():
        query = re.sub(rf"\b{re.escape(wrong)}\b", right, query)
    query = re.sub(r"\bspc\b", "surprise collection", query)
    query = re.sub(r"\belite trainer box\s+box\b", "elite trainer box", query)
    return " ".join(query.split())


def _surprise_set_pricing_item_type(title: str) -> str:
    norm = _surprise_set_display_norm(title)
    if re.search(r"\b(psa|bgs|cgc|sgc|beckett)\s*\d", norm):
        return ITEM_TYPE_SLAB
    if any(
        token in norm
        for token in (
            "booster",
            "bundle",
            "box",
            "collection",
            "etb",
            "elite trainer",
            "sleeve",
            "sleeved",
            "tin",
            "upc",
        )
    ):
        return ITEM_TYPE_SEALED
    return ITEM_TYPE_SINGLE


def _surprise_set_price_cache_key(title: str) -> str:
    query = _canonical_surprise_set_price_query(title)
    item_type = _surprise_set_pricing_item_type(title)
    return f"{item_type}:{query}"


def _surprise_set_price_cache_get(cache_key: str) -> Optional[dict[str, Any]]:
    with _surprise_set_price_cache_lock:
        cached = _surprise_set_price_cache.get(cache_key)
        if not cached:
            return None
        if time.monotonic() - float(cached.get("at") or 0) > SURPRISE_SET_PRICE_CACHE_TTL_SECONDS:
            _surprise_set_price_cache.pop(cache_key, None)
            return None
        return dict(cached.get("data") or {})


def _surprise_set_price_cache_set(cache_key: str, data: dict[str, Any]) -> None:
    with _surprise_set_price_cache_lock:
        _surprise_set_price_cache[cache_key] = {"at": time.monotonic(), "data": dict(data)}


def _surprise_set_manual_price_key(title: str) -> str:
    return _surprise_set_price_cache_key(title)


def _normalize_surprise_set_manual_prices(value: Any) -> dict[str, dict[str, Any]]:
    if isinstance(value, str):
        try:
            value = json.loads(value or "{}")
        except (TypeError, ValueError):
            value = {}
    if not isinstance(value, dict):
        return {}
    out: dict[str, dict[str, Any]] = {}
    for key, row in value.items():
        if not isinstance(row, dict):
            continue
        unit_value = _safe_metric_float(row.get("unit_value") or row.get("market_price") or row.get("price"), 0.0)
        if unit_value <= 0:
            continue
        clean_key = str(key or "").strip()
        title = str(row.get("title") or "").strip()
        if not clean_key:
            clean_key = _surprise_set_manual_price_key(title)
        if not clean_key:
            continue
        query = str(row.get("query") or _canonical_surprise_set_price_query(title)).strip()
        out[clean_key] = {
            "key": clean_key,
            "title": title,
            "query": query,
            "unit_value": round(unit_value, 2),
            "updated_at": str(row.get("updated_at") or ""),
            "updated_by": str(row.get("updated_by") or ""),
        }
    return out


def _load_surprise_set_manual_prices(session: Session) -> dict[str, dict[str, Any]]:
    raw = _get_app_setting(session, SURPRISE_SET_MANUAL_PRICE_SETTING_KEY, "{}")
    return _normalize_surprise_set_manual_prices(raw)


def _persist_surprise_set_manual_prices(session: Session, prices: dict[str, dict[str, Any]]) -> None:
    clean = _normalize_surprise_set_manual_prices(prices)
    _set_app_setting(
        session,
        SURPRISE_SET_MANUAL_PRICE_SETTING_KEY,
        json.dumps(clean, sort_keys=True, separators=(",", ":")),
    )


def _save_surprise_set_manual_price(
    session: Session,
    title: str,
    unit_value: Any,
    *,
    updated_by: str = "",
) -> dict[str, Any]:
    clean_title = str(title or "").strip()
    price = _safe_metric_float(unit_value, -1.0)
    if not clean_title:
        raise ValueError("Missing surprise set product title")
    if price <= 0:
        raise ValueError("Manual price must be a positive number")
    key = _surprise_set_manual_price_key(clean_title)
    prices = _load_surprise_set_manual_prices(session)
    row = {
        "key": key,
        "title": clean_title,
        "query": _canonical_surprise_set_price_query(clean_title),
        "unit_value": round(price, 2),
        "updated_at": datetime.now(timezone.utc).isoformat(),
        "updated_by": str(updated_by or ""),
    }
    prices[key] = row
    _persist_surprise_set_manual_prices(session, prices)
    return row


def _delete_surprise_set_manual_price(session: Session, title: str) -> None:
    if not str(title or "").strip():
        raise ValueError("Missing surprise set product title")
    key = _surprise_set_manual_price_key(title)
    prices = _load_surprise_set_manual_prices(session)
    prices.pop(key, None)
    _persist_surprise_set_manual_prices(session, prices)


def _manual_surprise_set_price_result(title: str, manual_prices: dict[str, dict[str, Any]]) -> Optional[dict[str, Any]]:
    key = _surprise_set_manual_price_key(title)
    row = manual_prices.get(key)
    if not row:
        return None
    unit_value = _safe_metric_float(row.get("unit_value"), 0.0)
    if unit_value <= 0:
        return None
    return {
        "title": title,
        "query": row.get("query") or _canonical_surprise_set_price_query(title),
        "item_type": _surprise_set_pricing_item_type(title),
        "status": "priced",
        "market_price": round(unit_value, 2),
        "matched_title": row.get("title") or title,
        "source": "manual",
        "confidence": "manual",
        "manual_override": True,
        "price_key": key,
        "updated_by": row.get("updated_by") or "",
        "updated_at": row.get("updated_at") or "",
    }


def _surprise_set_price_editor_chase_row(
    chase: dict[str, Any],
    manual_prices: dict[str, dict[str, Any]],
    *,
    seen_in_current_sets: bool = True,
) -> Optional[dict[str, Any]]:
    title = str(chase.get("title") or "").strip()
    if not title:
        return None
    key = str(chase.get("price_key") or _surprise_set_manual_price_key(title))
    manual = manual_prices.get(key)
    qty = _safe_metric_int(chase.get("qty"), 0)
    unit_value = _safe_metric_float(
        (manual or {}).get("unit_value") if manual else chase.get("unit_value"),
        0.0,
    )
    return {
        "key": key,
        "title": title,
        "query": (manual or {}).get("query") or chase.get("query") or _canonical_surprise_set_price_query(title),
        "item_type": _surprise_set_pricing_item_type(title),
        "qty": qty,
        "unit_value": round(unit_value, 2) if unit_value > 0 else None,
        "total_value": round(qty * unit_value, 2) if unit_value > 0 and qty > 0 else 0.0,
        "source": "manual" if manual else (chase.get("source") or "tcgtracking"),
        "status": "priced" if manual else (chase.get("status") or "missing"),
        "confidence": "manual" if manual else (chase.get("confidence") or "missing"),
        "manual_override": bool(manual),
        "seen_in_current_sets": seen_in_current_sets,
        "updated_by": (manual or {}).get("updated_by") or chase.get("updated_by") or "",
        "updated_at": (manual or {}).get("updated_at") or chase.get("updated_at") or "",
    }


def _build_surprise_set_price_editor_sets(
    surprise_sets: list[dict[str, Any]],
    manual_prices: Optional[dict[str, dict[str, Any]]] = None,
) -> list[dict[str, Any]]:
    manual_prices = _normalize_surprise_set_manual_prices(manual_prices or {})
    out: list[dict[str, Any]] = []
    seen_keys: set[str] = set()

    for index, surprise_set in enumerate(surprise_sets or [], start=1):
        if not isinstance(surprise_set, dict):
            continue
        valuation = dict(surprise_set.get("valuation") or {})
        floors = [dict(row) for row in (valuation.get("floors") or []) if isinstance(row, dict)]
        chases: list[dict[str, Any]] = []
        for chase in valuation.get("chases") or []:
            if not isinstance(chase, dict):
                continue
            row = _surprise_set_price_editor_chase_row(chase, manual_prices, seen_in_current_sets=True)
            if row is None:
                continue
            chases.append(row)
            seen_keys.add(row["key"])

        floor_value = round(sum(float(row.get("total_value") or 0.0) for row in floors), 2)
        chase_value = round(sum(float(row.get("total_value") or 0.0) for row in chases), 2)
        game_value = round(floor_value + chase_value, 2)
        total_gmv = _safe_metric_float(surprise_set.get("gmv"), 0.0)
        edited_set = dict(surprise_set)
        edited_set["id"] = str(edited_set.get("id") or f"set-{index}")
        edited_set["valuation"] = {
            **valuation,
            "floors": floors,
            "chases": chases,
            "floor_value": floor_value,
            "chase_value": chase_value,
            "game_value": game_value,
        }
        edited_set["game_value"] = game_value
        edited_set["estimated_spread"] = round(total_gmv - game_value, 2)
        out.append(edited_set)

    saved_chases: list[dict[str, Any]] = []
    for key, manual in sorted(manual_prices.items(), key=lambda item: str(item[1].get("title") or item[0]).lower()):
        if key in seen_keys:
            continue
        title = str(manual.get("title") or "").strip()
        if not title:
            continue
        row = _surprise_set_price_editor_chase_row(
            {
                "title": title,
                "qty": 0,
                "unit_value": manual.get("unit_value"),
                "query": manual.get("query"),
                "price_key": key,
                "source": "manual",
                "status": "saved_manual",
                "confidence": "manual",
            },
            manual_prices,
            seen_in_current_sets=False,
        )
        if row:
            row["status"] = "saved_manual"
            saved_chases.append(row)

    if saved_chases:
        out.append(
            {
                "id": "saved-manual-prices",
                "name": "Saved manual prices",
                "name_source": "manual_overrides",
                "gmv": 0.0,
                "auction_orders": 0,
                "item_count": 0,
                "start_label": "",
                "end_label": "",
                "date_label": "",
                "top_items": [],
                "valuation": {
                    "floors": [],
                    "chases": saved_chases,
                    "floor_value": 0.0,
                    "chase_value": 0.0,
                    "game_value": 0.0,
                    "confidence": "manual",
                    "unpriced_chase_count": 0,
                },
                "game_value": 0.0,
                "estimated_spread": 0.0,
                "saved_manual_group": True,
            }
        )

    return out


def _surprise_set_price_result_from_response(title: str, response: Optional[dict[str, Any]]) -> dict[str, Any]:
    query = _canonical_surprise_set_price_query(title)
    item_type = _surprise_set_pricing_item_type(title)
    if not response:
        return {
            "title": title,
            "query": query,
            "item_type": item_type,
            "status": "missing",
            "market_price": None,
            "matched_title": "",
            "source": "tcgtracking",
            "confidence": "missing",
        }

    raw = response.get("raw") or {}
    match = raw.get("match") if isinstance(raw.get("match"), dict) else {}
    product = raw.get("product") if isinstance(raw.get("product"), dict) else {}
    matched_title = (
        str(match.get("name") or match.get("clean_name") or "").strip()
        or str(product.get("clean_name") or product.get("name") or "").strip()
        or str(response.get("matched_title") or "").strip()
    )
    price = response.get("market_price")
    if price is None:
        price = response.get("low_price")
    market_price = _safe_metric_float(price, 0.0)
    query_norm = _surprise_set_display_norm(query)
    matched_norm = _surprise_set_display_norm(matched_title)
    match_ratio = difflib.SequenceMatcher(None, query_norm, matched_norm).ratio() if matched_norm else 0.0
    if market_price <= 0:
        status = "missing"
        confidence = "missing"
    elif match_ratio >= 0.82:
        status = "priced"
        confidence = "high"
    elif match_ratio >= 0.62:
        status = "priced"
        confidence = "medium"
    else:
        status = "priced"
        confidence = "low"
    return {
        "title": title,
        "query": query,
        "item_type": item_type,
        "status": status,
        "market_price": round(market_price, 2) if market_price > 0 else None,
        "matched_title": matched_title,
        "source": str(response.get("source") or "tcgtracking"),
        "confidence": confidence,
    }


async def _fetch_surprise_set_chase_price(title: str) -> dict[str, Any]:
    query = _canonical_surprise_set_price_query(title)
    item_type = _surprise_set_pricing_item_type(title)
    barcode_hash = hashlib.sha1(f"{item_type}:{query}".encode("utf-8")).hexdigest()[:10].upper()
    item = InventoryItem(
        barcode=f"SS-{barcode_hash}",
        item_type=item_type,
        game="Pokemon",
        card_name=query,
        condition="NM" if item_type == ITEM_TYPE_SINGLE else None,
        quantity=1,
    )
    if item_type == ITEM_TYPE_SLAB:
        company_match = re.search(r"\b(PSA|BGS|CGC|SGC|BECKETT)\b", title.upper())
        if company_match:
            item.grading_company = company_match.group(1)
        if grade_match := re.search(r"\b(?:PSA|BGS|CGC|SGC|BECKETT)\s*(10|9\.5|9|8\.5|8)\b", title.upper()):
            item.grade = grade_match.group(1)

    try:
        from ..inventory.pricing import fetch_price_for_item
        async with httpx.AsyncClient(timeout=12.0, follow_redirects=True) as client:
            response = await fetch_price_for_item(item, client)
    except Exception:
        response = None
    return _surprise_set_price_result_from_response(title, response)


def _lookup_surprise_set_chase_prices(titles: list[str]) -> dict[str, dict[str, Any]]:
    unique_titles = []
    seen = set()
    for title in titles:
        clean = str(title or "").strip()
        if not clean or clean.lower() in seen:
            continue
        unique_titles.append(clean)
        seen.add(clean.lower())

    out: dict[str, dict[str, Any]] = {}
    missing: list[str] = []
    for title in unique_titles:
        cache_key = _surprise_set_price_cache_key(title)
        cached = _surprise_set_price_cache_get(cache_key)
        if cached is not None:
            out[title] = cached
        else:
            missing.append(title)

    if missing:
        async def _run() -> list[dict[str, Any]]:
            return await asyncio.gather(*[_fetch_surprise_set_chase_price(title) for title in missing])

        lookup_task = _run()
        try:
            fetched = asyncio.run(lookup_task)
        except RuntimeError:
            lookup_task.close()
            logger.warning(
                "Surprise set chase price lookup failed from an active async context; returning missing prices",
                exc_info=True,
            )
            fetched = []
        for title, result in zip(missing, fetched):
            cache_key = _surprise_set_price_cache_key(title)
            _surprise_set_price_cache_set(cache_key, result)
            out[title] = result
    for title in missing:
        out.setdefault(title, _surprise_set_price_result_from_response(title, None))
    return out


def _build_surprise_set_valuation(
    items: list[dict[str, Any]],
    *,
    price_lookup: Optional[Any] = None,
    manual_prices: Optional[dict[str, dict[str, Any]]] = None,
) -> dict[str, Any]:
    floors: list[dict[str, Any]] = []
    chase_items: list[dict[str, Any]] = []
    for item in items:
        title = str(item.get("title") or "Unknown").strip() or "Unknown"
        qty = int(item.get("qty") or 0)
        if _surprise_set_is_bank_floor(title):
            unit_value = SURPRISE_SET_BANK_UNIT_VALUE
            floors.append({
                "title": title,
                "qty": qty,
                "unit_value": unit_value,
                "total_value": round(qty * unit_value, 2),
                "rule": "bank_floor",
                "status": "assumed",
            })
        elif _surprise_set_is_pack_floor(title, qty):
            unit_value = SURPRISE_SET_PACK_FLOOR_UNIT_VALUE
            floors.append({
                "title": title,
                "qty": qty,
                "unit_value": unit_value,
                "total_value": round(qty * unit_value, 2),
                "rule": "pack_floor",
                "status": "assumed",
            })
        else:
            chase_items.append(item)

    manual_prices = _normalize_surprise_set_manual_prices(manual_prices or {})
    manual_price_map: dict[str, dict[str, Any]] = {}
    lookup_titles: list[str] = []
    for item in chase_items:
        title = str(item.get("title") or "").strip()
        manual_row = _manual_surprise_set_price_result(title, manual_prices)
        if manual_row:
            manual_price_map[title] = manual_row
        else:
            lookup_titles.append(title)
    lookup = price_lookup or _lookup_surprise_set_chase_prices
    price_map = lookup(lookup_titles) if lookup_titles else {}
    chases: list[dict[str, Any]] = []
    for item in chase_items:
        title = str(item.get("title") or "Unknown").strip() or "Unknown"
        qty = int(item.get("qty") or 0)
        price_row = dict(
            manual_price_map.get(title)
            or price_map.get(title)
            or _surprise_set_price_result_from_response(title, None)
        )
        unit_value = _safe_metric_float(price_row.get("market_price"), 0.0)
        chases.append({
            "title": title,
            "qty": qty,
            "unit_value": round(unit_value, 2) if unit_value > 0 else None,
            "total_value": round(qty * unit_value, 2) if unit_value > 0 else 0.0,
            "source": price_row.get("source") or "tcgtracking",
            "matched_title": price_row.get("matched_title") or "",
            "confidence": price_row.get("confidence") or "missing",
            "status": price_row.get("status") or "missing",
            "query": price_row.get("query") or _canonical_surprise_set_price_query(title),
            "price_key": price_row.get("price_key") or _surprise_set_manual_price_key(title),
            "manual_override": bool(price_row.get("manual_override")),
            "updated_by": price_row.get("updated_by") or "",
            "updated_at": price_row.get("updated_at") or "",
        })

    floor_value = round(sum(float(row.get("total_value") or 0.0) for row in floors), 2)
    chase_value = round(sum(float(row.get("total_value") or 0.0) for row in chases), 2)
    missing_chases = [row for row in chases if row.get("status") != "priced" or not row.get("unit_value")]
    low_confidence = [row for row in chases if row.get("confidence") in {"low", "missing"}]
    confidence = "high"
    if missing_chases:
        confidence = "partial"
    elif low_confidence:
        confidence = "review"
    return {
        "game_value": round(floor_value + chase_value, 2),
        "floor_value": floor_value,
        "chase_value": chase_value,
        "floors": sorted(floors, key=lambda row: (float(row.get("total_value") or 0), int(row.get("qty") or 0)), reverse=True),
        "chases": sorted(chases, key=lambda row: (float(row.get("total_value") or 0), float(row.get("unit_value") or 0)), reverse=True),
        "unpriced_chase_count": len(missing_chases),
        "confidence": confidence,
        "assumptions": {
            "bank_unit_value": SURPRISE_SET_BANK_UNIT_VALUE,
            "pack_floor_unit_value": SURPRISE_SET_PACK_FLOOR_UNIT_VALUE,
        },
    }


def _apply_surprise_set_chase_name(summary: dict[str, Any]) -> None:
    valuation = summary.get("valuation") or {}
    chases = [row for row in (valuation.get("chases") or []) if row.get("title")]
    if not chases:
        return
    priced = [row for row in chases if row.get("status") == "priced" and row.get("unit_value")]
    source_rows = priced or chases
    source_rows = sorted(
        source_rows,
        key=lambda row: (float(row.get("total_value") or 0.0), float(row.get("unit_value") or 0.0)),
        reverse=True,
    )
    titles = [str(row.get("title") or "").strip() for row in source_rows[:SURPRISE_SET_CHASE_NAME_LIMIT]]
    titles = [title for title in titles if title]
    if titles:
        summary["name"] = " / ".join(titles)
        summary["name_source"] = "highest_value_chases" if priced else "unpriced_chases"


def _auction_events_for_order(order: TikTokOrder) -> list[dict[str, Any]]:
    if not tiktok_order_is_paid(order):
        return []
    if not order.created_at:
        return []

    created_at = _surprise_set_datetime(order.created_at)
    order_key = _surprise_set_order_key(order)
    events: list[dict[str, Any]] = []
    for item in _parse_first_order_line_items(order):
        if _line_item_sku_type(item) != SURPRISE_SET_AUCTION_SKU_TYPE:
            continue
        quantity = _line_item_quantity(item)
        unit_price = _line_item_unit_price(item)
        gmv = round(unit_price * quantity, 2)
        if gmv <= 0:
            continue
        events.append(
            {
                "created_at": created_at,
                "order_key": order_key,
                "title": _surprise_set_item_title(item),
                "qty": quantity,
                "gmv": gmv,
            }
        )
    return events


def _summarize_surprise_set_events(
    events: list[dict[str, Any]],
    index: int,
    *,
    include_valuation: bool = False,
    price_lookup: Optional[Any] = None,
    manual_prices: Optional[dict[str, dict[str, Any]]] = None,
) -> dict[str, Any]:
    start_at = events[0]["created_at"]
    end_at = events[-1]["created_at"]
    total_gmv = round(sum(float(event.get("gmv") or 0.0) for event in events), 2)
    item_count = sum(int(event.get("qty") or 0) for event in events)
    order_keys = {str(event.get("order_key") or "") for event in events if event.get("order_key")}

    by_title: dict[str, dict[str, Any]] = {}
    for event in events:
        title = str(event.get("title") or "Unknown surprise set").strip() or "Unknown surprise set"
        key = title.lower()
        row = by_title.setdefault(
            key,
            {"title": title, "gmv": 0.0, "qty": 0, "orders": set()},
        )
        row["gmv"] = round(float(row["gmv"]) + float(event.get("gmv") or 0.0), 2)
        row["qty"] = int(row["qty"]) + int(event.get("qty") or 0)
        if event.get("order_key"):
            row["orders"].add(str(event["order_key"]))

    all_items: list[dict[str, Any]] = []
    for row in sorted(by_title.values(), key=lambda item: (float(item["gmv"]), int(item["qty"])), reverse=True):
        all_items.append(
            {
                "title": row["title"],
                "gmv": round(float(row["gmv"]), 2),
                "qty": int(row["qty"]),
                "orders": len(row["orders"]),
            }
        )
    top_items = all_items[:SURPRISE_SET_TOP_ITEMS_LIMIT]

    if not top_items:
        name = f"Surprise Set {index}"
        name_source = "empty"
    elif len(top_items) == 1 or (total_gmv > 0 and float(top_items[0]["gmv"]) / total_gmv >= SURPRISE_SET_DOMINANT_TITLE_SHARE):
        name = str(top_items[0]["title"])
        name_source = "auction_product_title"
    else:
        name = "Mixed: " + " / ".join(str(item["title"]) for item in top_items[:3])
        name_source = "mixed_auction_titles"

    summary = {
        "id": f"{int(start_at.timestamp())}-{index}",
        "name": name,
        "name_source": name_source,
        "gmv": total_gmv,
        "auction_orders": len(order_keys),
        "item_count": item_count,
        "auction_events": len(events),
        "start_at": start_at.isoformat(),
        "end_at": end_at.isoformat(),
        "start_label": _surprise_set_time_label(start_at),
        "end_label": _surprise_set_time_label(end_at),
        "date_label": _surprise_set_date_label(start_at),
        "top_items": top_items,
    }
    if include_valuation:
        valuation = _build_surprise_set_valuation(
            all_items,
            price_lookup=price_lookup,
            manual_prices=manual_prices,
        )
        summary["valuation"] = valuation
        summary["game_value"] = valuation["game_value"]
        summary["estimated_spread"] = round(total_gmv - float(valuation["game_value"] or 0.0), 2)
        _apply_surprise_set_chase_name(summary)
    return summary


def _build_surprise_set_summaries(
    orders: list[TikTokOrder],
    *,
    gap_minutes: int = SURPRISE_SET_GAP_MINUTES,
    include_valuation: bool = False,
    price_lookup: Optional[Any] = None,
    manual_prices: Optional[dict[str, dict[str, Any]]] = None,
) -> list[dict[str, Any]]:
    gap = timedelta(minutes=max(int(gap_minutes or SURPRISE_SET_GAP_MINUTES), 1))
    events: list[dict[str, Any]] = []
    for order in orders:
        events.extend(_auction_events_for_order(order))
    events.sort(key=lambda event: event["created_at"])

    grouped: list[list[dict[str, Any]]] = []
    current: list[dict[str, Any]] = []
    previous_at: Optional[datetime] = None
    for event in events:
        event_at = event["created_at"]
        if current and previous_at is not None and event_at - previous_at > gap:
            grouped.append(current)
            current = []
        current.append(event)
        previous_at = event_at
    if current:
        grouped.append(current)

    return [
        _summarize_surprise_set_events(
            group_events,
            idx,
            include_valuation=include_valuation,
            price_lookup=price_lookup,
            manual_prices=manual_prices,
        )
        for idx, group_events in enumerate(grouped, start=1)
    ]


def _aggregate_product_stats(orders: list[TikTokOrder]) -> list[dict[str, Any]]:
    stats: dict[str, dict[str, Any]] = {}
    for order in orders:
        order_items = _parse_order_line_items(order)
        if not order_items:
            continue
        seen_in_order: set[str] = set()
        for item in order_items:
            product_id = _line_item_product_id(item)
            if not product_id:
                continue
            quantity = _line_item_quantity(item)
            unit_price = _line_item_unit_price(item)
            revenue = round(unit_price * quantity, 2)
            row = stats.setdefault(
                product_id,
                {
                    "id": product_id,
                    "name": _line_item_title(item),
                    "qty": 0,
                    "orders": 0,
                    "direct_gmv": 0.0,
                    "sku_image": _line_item_image(item),
                },
            )
            if product_id not in seen_in_order:
                row["orders"] += 1
                seen_in_order.add(product_id)
            row["qty"] += quantity
            row["direct_gmv"] = round(row["direct_gmv"] + revenue, 2)
            if not row.get("sku_image"):
                row["sku_image"] = _line_item_image(item)
    for row in stats.values():
        orders_count = max(int(row.get("orders") or 0), 1)
        row["avg_order_value"] = round(float(row.get("direct_gmv") or 0) / orders_count, 2)
    return sorted(
        stats.values(),
        key=lambda row: (int(row.get("orders") or 0), float(row.get("direct_gmv") or 0)),
        reverse=True,
    )


def _orders_for_session_window(db_session: Session, session_data: Optional[dict]) -> list[TikTokOrder]:
    start_dt, end_dt = _session_datetime_window(session_data)
    if start_dt is None:
        return []
    query = _order_rows_select().where(TikTokOrder.created_at >= start_dt)
    if end_dt is not None:
        query = query.where(TikTokOrder.created_at <= end_dt)
    account_scope = _stream_account_scope_for_context(
        db_session,
        {
            "selected_creator": _session_username(session_data),
            "live_session": session_data or {},
        },
    )
    query = _apply_tiktok_account_scope(query, account_scope)
    rows = db_session.exec(query.order_by(TikTokOrder.created_at.desc(), TikTokOrder.id.desc())).all()
    return [order for order in rows if _is_enriched_order(order)]


def _infer_product_ids_for_creator_session(
    db_session: Session,
    session_data: Optional[dict],
    *,
    limit_cap: int = 20,
) -> tuple[set[str], list[dict[str, Any]]]:
    orders = _orders_for_session_window(db_session, session_data)
    product_stats = _aggregate_product_stats(orders)
    if not product_stats:
        return set(), []

    avg_price = _session_avg_price(session_data)
    price_cap = avg_price * 4 if avg_price > 0 else None
    frequent_cutoff = max(3, int((_session_metric_int(session_data, "items_sold") or 0) * 0.02))
    candidates: list[dict[str, Any]] = []
    for product in product_stats:
        avg_order_value = _safe_metric_float(product.get("avg_order_value"))
        order_count = _safe_metric_int(product.get("orders"))
        if price_cap is None or avg_order_value <= price_cap or order_count >= frequent_cutoff:
            candidates.append(product)
    if not candidates:
        candidates = product_stats

    def _candidate_sort_key(product: dict[str, Any]) -> tuple[int, int, float]:
        avg_order_value = _safe_metric_float(product.get("avg_order_value"))
        order_count = _safe_metric_int(product.get("orders"))
        direct_gmv = _safe_metric_float(product.get("direct_gmv"))
        price_match = price_cap is None or avg_order_value <= price_cap
        return (1 if price_match else 0, order_count, direct_gmv)

    candidates = sorted(candidates, key=_candidate_sort_key, reverse=True)

    limit = max(
        _session_metric_int(session_data, "products_added"),
        _session_metric_int(session_data, "different_products_sold"),
    )
    if limit <= 0:
        limit = 8
    limit = max(1, min(limit, limit_cap))
    selected = candidates[:limit]
    return {str(product.get("id") or "").strip() for product in selected if product.get("id")}, selected


def _infer_live_product_scope(db_session: Session, stream_context: Optional[dict[str, Any]]) -> dict[str, Any]:
    stream_context = stream_context or {}
    selected_creator = stream_context.get("selected_creator") or ""
    live_session = stream_context.get("live_session") or {}
    if not live_session:
        return {"available": False, "products": [], "product_ids": set(), "exclude_product_ids": set(), "source": ""}

    if selected_creator == DEFAULT_STREAM_CREATOR:
        selected_ids, selected_products = _infer_product_ids_for_creator_session(
            db_session,
            live_session,
            limit_cap=100,
        )
        excluded_ids: set[str] = set()
        excluded_products: list[dict[str, Any]] = []
        for other_session in _overlapping_creator_sessions(live_session, selected_creator):
            product_ids, products = _infer_product_ids_for_creator_session(db_session, other_session)
            excluded_ids.update(product_ids)
            excluded_products.extend(products)
        if excluded_ids:
            return {
                "available": True,
                "products": excluded_products,
                "product_ids": set(),
                "selected_product_ids": selected_ids,
                "selected_products": selected_products,
                "exclude_product_ids": excluded_ids,
                "source": "local_overlap_exclusion",
            }
        return {
            "available": bool(selected_ids),
            "products": selected_products,
            "product_ids": set(),
            "selected_product_ids": selected_ids,
            "selected_products": selected_products,
            "exclude_product_ids": set(),
            "source": "local_main_inference" if selected_ids else "",
        }

    product_ids, products = _infer_product_ids_for_creator_session(db_session, live_session)
    return {
        "available": bool(product_ids),
        "products": products,
        "product_ids": product_ids,
        "selected_product_ids": product_ids,
        "selected_products": products,
        "exclude_product_ids": set(),
        "source": "local_product_inference" if product_ids else "",
    }


def _fetch_live_product_scope(stream_context: Optional[dict[str, Any]]) -> dict[str, Any]:
    stream_context = stream_context or {}
    live_id = str(stream_context.get("selected_stream_id") or "").strip()
    if not live_id:
        return {"available": False, "products": [], "product_ids": set(), "exclude_product_ids": set(), "source": ""}

    now = time.monotonic()
    with _live_products_cache_lock:
        cached = _live_products_cache.get(live_id)
        if cached and now - cached.get("at", 0) < _LIVE_PRODUCTS_CACHE_TTL_SECONDS:
            return cached["data"]

    scope: dict[str, Any] = {"available": False, "products": [], "product_ids": set(), "exclude_product_ids": set(), "source": ""}
    if _fetch_live_product_performance_list is None:
        return scope

    access_token, shop_cipher, app_key = _resolve_tiktok_api_creds()
    app_secret = (settings.tiktok_app_secret or "").strip()
    if not access_token or not shop_cipher or not app_key or not app_secret:
        return scope

    try:
        with httpx.Client(timeout=20.0, follow_redirects=True) as client:
            products = _fetch_live_product_performance_list(
                client,
                base_url=resolve_tiktok_shop_pull_base_url(),
                app_key=app_key,
                app_secret=app_secret,
                access_token=access_token,
                shop_cipher=shop_cipher,
                live_id=live_id,
                currency="USD",
            )
    except Exception:
        products = []

    product_ids = {str(p.get("id") or "").strip() for p in products if str(p.get("id") or "").strip()}
    scope = {
        "available": bool(products),
        "products": products,
        "product_ids": product_ids,
        "selected_product_ids": product_ids,
        "selected_products": products,
        "exclude_product_ids": set(),
        "source": "tiktok_live_products" if products else "",
    }
    with _live_products_cache_lock:
        _live_products_cache[live_id] = {"at": time.monotonic(), "data": scope}
    return scope


def _should_use_live_product_scope(stream_context: Optional[dict[str, Any]]) -> bool:
    stream_context = stream_context or {}
    return bool(
        stream_context.get("creator_filter_enabled")
        and stream_context.get("selected_stream_id")
        and stream_context.get("creator_order_attribution") == CREATOR_ORDER_ATTRIBUTION_LIVE_PRODUCTS
    )


def _filter_orders_to_live_products(
    orders: list[TikTokOrder],
    stream_context: Optional[dict[str, Any]],
    product_scope: Optional[dict[str, Any]] = None,
    db_session: Optional[Session] = None,
) -> tuple[list[TikTokOrder], dict[str, Any]]:
    if not _should_use_live_product_scope(stream_context):
        return orders, product_scope or {
            "available": False,
            "products": [],
            "product_ids": set(),
            "exclude_product_ids": set(),
            "source": "",
        }
    scope = product_scope or _fetch_live_product_scope(stream_context)
    if (
        stream_context
        and stream_context.get("creator_order_overlap_handles")
        and not scope.get("product_ids")
        and not scope.get("exclude_product_ids")
        and not scope.get("source")
    ):
        return [], {
            **scope,
            "available": False,
            "products": [],
            "product_ids": set(),
            "exclude_product_ids": set(),
            "source": "overlap_attribution_unavailable",
        }
    if not scope.get("product_ids") and not scope.get("exclude_product_ids") and db_session is not None:
        scope = _infer_live_product_scope(db_session, stream_context)
    selected_creator = (stream_context or {}).get("selected_creator") or ""
    if selected_creator == DEFAULT_STREAM_CREATOR:
        if scope.get("product_ids") and not scope.get("selected_product_ids"):
            scope = {
                **scope,
                "selected_product_ids": scope.get("product_ids") or set(),
                "selected_products": scope.get("products") or [],
            }
        explicit_live_product_ids = set(scope.get("product_ids") or set())
        if db_session is not None and (
            not scope.get("exclude_product_ids") or not scope.get("selected_product_ids")
        ):
            inferred_scope = _infer_live_product_scope(db_session, stream_context)
            scope = {
                **inferred_scope,
                **scope,
                "exclude_product_ids": scope.get("exclude_product_ids") or inferred_scope.get("exclude_product_ids") or set(),
                "selected_product_ids": scope.get("selected_product_ids") or inferred_scope.get("selected_product_ids") or set(),
                "selected_products": scope.get("selected_products") or inferred_scope.get("selected_products") or [],
            }
        exclude_product_ids = set(scope.get("exclude_product_ids") or set())
        if explicit_live_product_ids:
            exclude_product_ids -= explicit_live_product_ids
            scope = {**scope, "exclude_product_ids": exclude_product_ids}
            return [
                order
                for order in orders
                if (not _order_product_ids(order)) or (_order_product_ids(order) & explicit_live_product_ids)
            ], scope
        if exclude_product_ids:
            return [order for order in orders if not (_order_product_ids(order) & exclude_product_ids)], scope
        return orders, scope
    product_ids = scope.get("product_ids") or set()
    exclude_product_ids = scope.get("exclude_product_ids") or set()
    if exclude_product_ids:
        return [order for order in orders if not (_order_product_ids(order) & exclude_product_ids)], scope
    if not product_ids:
        return orders, scope
    return [order for order in orders if _order_product_ids(order) & product_ids], scope


def _live_product_top_sellers(product_scope: Optional[dict[str, Any]]) -> list[dict[str, Any]]:
    products = (product_scope or {}).get("products") or []
    sellers: list[dict[str, Any]] = []
    for product in products:
        title = str(product.get("name") or "").strip() or "Unknown item"
        sellers.append({
            "title": title,
            "variant": None,
            "sku_image": None,
            "qty": int(product.get("items_sold") or product.get("sku_orders") or 0),
            "revenue": round(float(product.get("direct_gmv") or 0), 2),
            "buyers": [],
        })
    return sorted(sellers, key=lambda row: row["revenue"], reverse=True)[:8]


def _apply_stream_order_scope(
    stmt,
    stream_context: Optional[dict[str, Any]],
    fallback_start: Optional[datetime] = None,
    account_scope: Optional[dict[str, Any]] = None,
):
    stream_context = stream_context or {}
    start = stream_context.get("start") or fallback_start
    end = stream_context.get("end")
    if stream_context.get("creator_filter_enabled") and stream_context.get("start") is None:
        return stmt.where(TikTokOrder.id == -1)
    if start is not None:
        stmt = stmt.where(TikTokOrder.created_at >= start)
    if end is not None:
        stmt = stmt.where(TikTokOrder.created_at <= end)
    return _apply_tiktok_account_scope(stmt, account_scope)


def _scoped_tiktok_order_count(
    session: Session,
    stream_context: Optional[dict[str, Any]],
    fallback_start: Optional[datetime],
) -> int:
    account_scope = _stream_account_scope_for_context(session, stream_context)
    count_query = _apply_stream_order_scope(
        select(func.count()).select_from(TikTokOrder),
        stream_context,
        fallback_start=fallback_start,
        account_scope=account_scope,
    )
    return int(session.exec(count_query).one())


def _load_scoped_stream_orders(
    session: Session,
    stream_context: Optional[dict[str, Any]],
    fallback_start: Optional[datetime],
    *,
    order_by_updated: bool = False,
    include_refund_updates: bool = False,
) -> tuple[list[TikTokOrder], dict[str, Any]]:
    account_scope = _stream_account_scope_for_context(session, stream_context)
    query = _apply_stream_order_scope(
        _order_rows_select(),
        stream_context,
        fallback_start=fallback_start,
        account_scope=account_scope,
    )
    if order_by_updated:
        query = query.order_by(TikTokOrder.updated_at.desc())
    else:
        query = query.order_by(TikTokOrder.created_at.desc(), TikTokOrder.id.desc())
    orders = session.exec(query).all()
    orders = [
        order
        for order in orders
        if _is_enriched_order(order)
        and (tiktok_order_is_paid(order) or (include_refund_updates and _is_refund_update_order(order)))
    ]
    orders = _filter_orders_to_affiliate_creator(orders, stream_context)
    return _filter_orders_to_live_products(orders, stream_context, db_session=session)


def _latest_updated_at_for_orders(orders: list[TikTokOrder]) -> Optional[datetime]:
    latest = None
    for order in orders:
        updated_at = order.updated_at
        if updated_at is None:
            continue
        if updated_at.tzinfo is None:
            updated_at = updated_at.replace(tzinfo=timezone.utc)
        if latest is None or updated_at > latest:
            latest = updated_at
    return latest


def _live_room_id_for_stream(chat_info: dict, stream_context: Optional[dict[str, Any]]) -> Optional[str]:
    room_id = str((chat_info or {}).get("room_id") or "").strip()
    if not room_id:
        return None
    live_session = (stream_context or {}).get("live_session") or {}
    session_username = str(live_session.get("username") or "").strip().lstrip("@").lower()
    chat_username = str(settings.tiktok_live_username or "").strip().lstrip("@").lower()
    if session_username and chat_username and session_username != chat_username:
        return None
    return room_id


def _apply_tiktok_session_metrics(gmv_data: dict[str, Any], stream_context: Optional[dict[str, Any]]) -> dict[str, Any]:
    result = dict(gmv_data)
    if (stream_context or {}).get("creator_order_attribution") == CREATOR_ORDER_ATTRIBUTION_RECENT_ORDERS:
        result["stream_metric_source"] = STREAM_METRIC_SOURCE_ORDER_ACTIVITY_FALLBACK
        result["stream_metric_label"] = "fresh order fallback"
        result["stream_metric_note"] = "TikTok live session API has not reported this stream yet."
        return result
    selected_creator = (stream_context or {}).get("selected_creator") or ""
    if selected_creator == DEFAULT_STREAM_CREATOR:
        return result
    live_session = (stream_context or {}).get("live_session") or {}
    if not live_session.get("ok"):
        return result
    tiktok_gmv = round(_session_metric_float(live_session, "gmv"), 2)
    tiktok_orders = _session_metric_int(live_session, "sku_orders")
    tiktok_items = _session_metric_int(live_session, "items_sold")
    has_tiktok_totals = tiktok_gmv > 0 or tiktok_orders > 0 or tiktok_items > 0
    has_local_totals = (
        _safe_metric_float(result.get("stream_gmv")) > 0
        or _safe_metric_int(result.get("stream_orders")) > 0
        or _safe_metric_int(result.get("stream_items")) > 0
    )
    if not has_tiktok_totals and has_local_totals:
        result["stream_metric_source"] = STREAM_METRIC_SOURCE_LOCAL_ORDER_ESTIMATE
        result["stream_metric_label"] = "local order estimate"
        result["stream_metric_note"] = "TikTok attribution delayed"
        return result

    result["stream_gmv"] = tiktok_gmv
    for target_key, session_key, value in (
        ("stream_orders", "sku_orders", tiktok_orders),
        ("stream_items", "items_sold", tiktok_items),
    ):
        if session_key in live_session:
            result[target_key] = value
    result["stream_metric_source"] = STREAM_METRIC_SOURCE_TIKTOK_LIVE_SESSION
    result["stream_metric_label"] = "TikTok live attribution"
    return result

def _is_refund_update_order(order: TikTokOrder) -> bool:
    """Return True when a row is a refund/cancel update worth polling to browsers."""
    return (classify_tiktok_reporting_status(order) == "refunded" or
            any((v or "").strip().lower() in TIKTOK_REVERSE_PENDING for v in (order.order_status, order.financial_status)))


def _is_live_feed_push_order(order: TikTokOrder, now: datetime) -> bool:
    """Return True when a changed order should be pushed to the live feed.

    The browser shows any order id it has not seen as a new sale, so status
    updates on older orders (shipped, delivered, completed) must not be pushed.
    """
    if _is_refund_update_order(order):
        return True
    created_at = _coerce_utc_datetime(order.created_at)
    if created_at is None or now - created_at > timedelta(hours=LIVE_FEED_NEW_ORDER_MAX_AGE_HOURS):
        return False
    statuses = {(value or "").strip().lower() for value in (order.financial_status, order.order_status)}
    return not (statuses & LIVE_FEED_FULFILLED_STATUSES)


def _is_enriched_order(o: TikTokOrder) -> bool:
    """Return True if the order has been enriched with full API data.

    Webhook payloads arrive with only an order ID; the enrichment step
    fills in prices and line items.  Before enrichment completes the row
    has subtotal_price/total_price = None and line_items_json = '[]'.
    Legitimate $0 orders (giveaways / ZERO_LOTTERY) will have real
    line-item detail (700+ chars).
    """
    if o.subtotal_price or o.total_price:
        return True
    li = o.line_items_json or ""
    return len(li) > 4

def _build_streamer_order_card(order: TikTokOrder) -> dict:
    """Build a card-ready dict from a TikTokOrder, extracting sku_image from raw line items."""
    raw_items: list[dict] = []
    try:
        raw_items = json.loads(order.line_items_json) if order.line_items_json else []
    except (json.JSONDecodeError, TypeError):
        pass
    if not isinstance(raw_items, list):
        raw_items = [raw_items] if isinstance(raw_items, dict) else []

    summary_items: list[dict] = []
    try:
        summary_items = json.loads(order.line_items_summary_json) if order.line_items_summary_json else []
    except (json.JSONDecodeError, TypeError):
        pass
    if not isinstance(summary_items, list):
        summary_items = []

    items: list[dict] = []
    for idx, raw in enumerate(raw_items):
        if not isinstance(raw, dict):
            continue
        title = str(
            raw.get("product_name") or raw.get("sku_name") or raw.get("title") or raw.get("item_name") or ""
        ).strip()
        if not title and idx < len(summary_items):
            title = str(summary_items[idx].get("title") or "").strip()
        if not title:
            title = "Unknown item"

        sku_name = str(raw.get("sku_name") or "").strip()
        variant = sku_name if sku_name and sku_name.lower() != "default" and sku_name.lower() != title.lower() else None

        qty_raw = raw.get("quantity") or raw.get("sku_quantity") or raw.get("count")
        try:
            quantity = int(qty_raw or 0)
        except (TypeError, ValueError):
            quantity = 0
        if quantity < 1 and idx < len(summary_items):
            try:
                quantity = int(summary_items[idx].get("quantity") or 1)
            except (TypeError, ValueError):
                quantity = 1
        if quantity < 1:
            quantity = 1

        sku_image = str(
            raw.get("sku_image") or raw.get("product_image") or raw.get("image_url") or ""
        ).strip() or None
        if not sku_image and idx < len(summary_items):
            sku_image = str(summary_items[idx].get("sku_image") or "").strip() or None

        unit_price: float = 0.0
        for price_key in ("sale_price", "sku_sale_price", "price", "unit_price"):
            val = raw.get(price_key)
            if val is not None:
                try:
                    unit_price = float(val)
                except (TypeError, ValueError):
                    pass
                else:
                    break

        items.append({
            "title": title,
            "variant": variant,
            "quantity": quantity,
            "sku_image": sku_image,
            "unit_price": unit_price,
        })

    if not items and summary_items:
        for si in summary_items:
            if not isinstance(si, dict):
                continue
            items.append({
                "title": str(si.get("title") or "Unknown item"),
                "variant": None,
                "quantity": int(si.get("quantity") or 1),
                "sku_image": str(si.get("sku_image") or "").strip() or None,
                "unit_price": float(si.get("unit_price") or 0),
            })

    created_at_val = order.created_at
    if created_at_val is not None and hasattr(created_at_val, "tzinfo") and created_at_val.tzinfo is None:
        created_at_val = created_at_val.replace(tzinfo=timezone.utc)
    updated_at_val = order.updated_at
    if updated_at_val is not None and hasattr(updated_at_val, "tzinfo") and updated_at_val.tzinfo is None:
        updated_at_val = updated_at_val.replace(tzinfo=timezone.utc)

    return {
        "tiktok_order_id": order.tiktok_order_id,
        "order_number": order.order_number or "",
        "customer_name": order.customer_name or "Guest",
        "created_at": created_at_val.isoformat() if created_at_val else "",
        "updated_at": updated_at_val.isoformat() if updated_at_val else "",
        "total_price": float(order.total_price or 0),
        "order_status": (order.order_status or "").strip().lower(),
        "financial_status": (order.financial_status or "").strip().lower(),
        "items": items,
    }

_buyer_lifetime_cache: dict = {}
_buyer_lifetime_cache_lock = threading.Lock()
_BUYER_LIFETIME_CACHE_TTL = 120  # seconds

def _compute_buyer_lifetime_totals(session: Session) -> dict[str, float]:
    """Return a dict mapping lowercased buyer name -> lifetime GMV across all paid orders.

    Uses SQL GROUP BY and caches for 120s to avoid full-table scans on every poll.
    """
    now = time.monotonic()
    with _buyer_lifetime_cache_lock:
        if now - _buyer_lifetime_cache.get("at", 0) < _BUYER_LIFETIME_CACHE_TTL and "data" in _buyer_lifetime_cache:
            return _buyer_lifetime_cache["data"]

    # Pre-filter coarsely in SQL on either status field being a paid candidate;
    # then refine in Python so refund/cancel on the OTHER status field overrides paid.
    paid_list = list(TIKTOK_PAID_STATUSES)
    fin_lower = func.lower(func.trim(func.coalesce(TikTokOrder.financial_status, "")))
    ord_lower = func.lower(func.trim(func.coalesce(TikTokOrder.order_status, "")))
    candidate_query = _order_rows_select().where(
        (fin_lower.in_(paid_list)) | (ord_lower.in_(paid_list))
    )
    candidate_rows = session.exec(candidate_query).all()

    agg: dict[str, float] = {}
    for order in candidate_rows:
        if not tiktok_order_is_paid(order):
            continue
        buyer = (order.customer_name or "guest").strip().lower() or "guest"
        amount = float(
            order.subtotal_price
            if order.subtotal_price is not None
            else (order.total_price or 0.0)
        )
        agg[buyer] = agg.get(buyer, 0.0) + amount

    with _buyer_lifetime_cache_lock:
        _buyer_lifetime_cache["data"] = agg
        _buyer_lifetime_cache["at"] = time.monotonic()
    return agg

def _enrich_cards_with_buyer_totals(cards: list[dict], buyer_totals: dict[str, float]) -> None:
    """Attach buyer_lifetime_spent to each card in-place."""
    for card in cards:
        buyer_key = (card.get("customer_name") or "").strip().lower() or "guest"
        card["buyer_lifetime_spent"] = round(buyer_totals.get(buyer_key, 0.0), 2)

def _streamer_session_gmv(session: Session, stream_context: Optional[dict[str, Any]] = None) -> dict:
    """Cached wrapper -- returns GMV data, recomputing at most once per _GMV_CACHE_TTL_SECONDS."""
    cache_key = _stream_context_cache_key(stream_context)
    now = time.monotonic()
    with _gmv_cache_lock:
        cached_at = _gmv_cache.get("at", 0)
        if (
            now - cached_at < _GMV_CACHE_TTL_SECONDS
            and _gmv_cache.get("key") == cache_key
            and "data" in _gmv_cache
        ):
            return _gmv_cache["data"]
    result = _streamer_session_gmv_uncached(session, stream_context=stream_context)
    with _gmv_cache_lock:
        _gmv_cache["data"] = result
        _gmv_cache["at"] = time.monotonic()
        _gmv_cache["key"] = cache_key
    return result

def _streamer_session_gmv_uncached(session: Session, stream_context: Optional[dict[str, Any]] = None) -> dict:
    """Calculate today's GMV and top sellers for the streamer dashboard (Pacific time)."""
    stream_context = stream_context or {}
    if _creator_feed_without_order_signal(stream_context):
        return {
            "session_gmv": 0.0,
            "session_orders": 0,
            "session_total_orders": 0,
            "top_sellers": [],
            "top_buyers": [],
            "surprise_sets": [],
            "surprise_sets_total_gmv": 0.0,
            "surprise_sets_scope_label": "Selected stream",
        }
    account_scope = (
        _stream_account_scope_for_context(session, stream_context)
        if stream_context.get("creator_filter_enabled")
        else {}
    )
    now_pacific = datetime.now(PACIFIC_TZ)
    today_start_pacific = now_pacific.replace(hour=0, minute=0, second=0, microsecond=0)
    today_start_utc = today_start_pacific.astimezone(timezone.utc)

    today_query = _order_rows_select().where(TikTokOrder.created_at >= today_start_utc)
    today_query = _apply_tiktok_account_scope(today_query, account_scope)
    today_orders = session.exec(today_query).all()
    today_orders = _filter_orders_to_affiliate_creator(today_orders, stream_context)
    if _should_use_live_product_scope(stream_context):
        today_orders, _today_product_scope = _filter_orders_to_live_products(
            today_orders,
            stream_context,
            db_session=session,
        )

    gmv = 0.0
    paid_count = 0
    product_agg: dict[str, dict] = {}
    customer_agg: dict[str, dict] = {}

    for o in today_orders:
        if not tiktok_order_is_paid(o):
            continue
        order_gmv = float(o.subtotal_price if o.subtotal_price is not None else (o.total_price or 0))
        gmv += order_gmv
        paid_count += 1

        buyer_name = (o.customer_name or "").strip() or "Guest"
        buyer_key = buyer_name.lower()
        if buyer_key in customer_agg:
            customer_agg[buyer_key]["spent"] += order_gmv
            customer_agg[buyer_key]["orders"] += 1
        else:
            customer_agg[buyer_key] = {"name": buyer_name, "spent": order_gmv, "orders": 1, "order_list": []}

        raw_items: list[dict] = []
        try:
            raw_items = json.loads(o.line_items_json) if o.line_items_json else []
        except (json.JSONDecodeError, TypeError):
            pass
        if not isinstance(raw_items, list):
            raw_items = [raw_items] if isinstance(raw_items, dict) else []

        order_items_merged: dict[str, dict] = {}
        for raw in raw_items:
            if not isinstance(raw, dict):
                continue
            title = str(
                raw.get("product_name") or raw.get("sku_name") or raw.get("title") or raw.get("item_name") or ""
            ).strip()
            if not title:
                title = "Unknown item"

            sku_name = str(raw.get("sku_name") or "").strip()
            variant = sku_name if sku_name and sku_name.lower() != "default" and sku_name.lower() != title.lower() else None
            key = (title.lower() + "||" + (variant or "").lower()).strip()

            qty_raw = raw.get("quantity") or raw.get("sku_quantity") or raw.get("count")
            try:
                qty = max(int(qty_raw or 0), 1)
            except (TypeError, ValueError):
                qty = 1

            unit_price = 0.0
            for pk in ("sale_price", "sku_sale_price", "price", "unit_price"):
                val = raw.get(pk)
                if val is not None:
                    try:
                        unit_price = float(val)
                    except (TypeError, ValueError):
                        continue
                    break

            sku_image = str(
                raw.get("sku_image") or raw.get("product_image") or raw.get("image_url") or ""
            ).strip() or None

            if key in order_items_merged:
                order_items_merged[key]["qty"] += qty
            else:
                order_items_merged[key] = {"title": title, "qty": qty, "sku_image": sku_image}

            if key in product_agg:
                product_agg[key]["qty"] += qty
                product_agg[key]["revenue"] += round(qty * unit_price, 2)
                if not product_agg[key]["sku_image"] and sku_image:
                    product_agg[key]["sku_image"] = sku_image
            else:
                product_agg[key] = {
                    "title": title,
                    "variant": variant,
                    "sku_image": sku_image,
                    "qty": qty,
                    "revenue": round(qty * unit_price, 2),
                    "buyers": {},
                }
            if buyer_name not in product_agg[key].get("buyers", {}):
                product_agg[key].setdefault("buyers", {})[buyer_name] = 0
            product_agg[key]["buyers"][buyer_name] += qty

        if len(customer_agg[buyer_key]["order_list"]) < 20:
            customer_agg[buyer_key]["order_list"].append({
                "order_number": o.order_number,
                "total": round(order_gmv, 2),
                "items": list(order_items_merged.values()),
                "created_at": o.created_at.isoformat() if o.created_at else None,
            })

    top_sellers = sorted(product_agg.values(), key=lambda p: p["revenue"], reverse=True)[:8]
    for ts in top_sellers:
        ts["revenue"] = round(ts["revenue"], 2)
        bd = ts.pop("buyers", {})
        ts["buyers"] = sorted(
            [{"name": n, "qty": q} for n, q in bd.items()],
            key=lambda x: x["qty"], reverse=True,
        )

    top_buyers = sorted(customer_agg.values(), key=lambda b: b["spent"], reverse=True)[:10]
    for tb in top_buyers:
        tb["spent"] = round(tb["spent"], 2)

    result: dict[str, Any] = {
        "session_gmv": round(gmv, 2),
        "session_orders": paid_count,
        "session_total_orders": len(today_orders),
        "top_sellers": top_sellers,
        "top_buyers": top_buyers,
    }
    surprise_set_orders = today_orders
    surprise_sets_scope_label = "Today"

    if stream_context.get("creator_filter_enabled"):
        sr_start = stream_context.get("start")
        sr_end = stream_context.get("end")
    else:
        sr_start = stream_context.get("start") or _stream_range.get("start")
        sr_end = stream_context.get("end") if "end" in stream_context else _stream_range.get("end")
    if sr_start is not None:
        result["stream_start_utc"] = sr_start.isoformat()
        if sr_end:
            result["stream_end_utc"] = sr_end.isoformat()

        stream_gmv = 0.0
        stream_paid = 0
        stream_items = 0
        stream_product_agg: dict[str, dict] = {}
        stream_customer_agg: dict[str, dict] = {}
        q = _order_rows_select().where(TikTokOrder.created_at >= sr_start)
        if sr_end is not None:
            q = q.where(TikTokOrder.created_at <= sr_end)
        q = _apply_tiktok_account_scope(q, account_scope)
        stream_orders_rows = session.exec(q).all()
        stream_orders_rows = _filter_orders_to_affiliate_creator(stream_orders_rows, stream_context)
        product_scope = None
        if _should_use_live_product_scope(stream_context):
            stream_orders_rows, product_scope = _filter_orders_to_live_products(
                stream_orders_rows,
                stream_context,
                db_session=session,
            )
        for o in stream_orders_rows:
            if not tiktok_order_is_paid(o):
                continue
            o_gmv = float(o.subtotal_price if o.subtotal_price is not None else (o.total_price or 0))
            stream_gmv += o_gmv
            stream_paid += 1

            buyer_name = (o.customer_name or "").strip() or "Guest"
            buyer_key = buyer_name.lower()
            if buyer_key in stream_customer_agg:
                stream_customer_agg[buyer_key]["spent"] += o_gmv
                stream_customer_agg[buyer_key]["orders"] += 1
            else:
                stream_customer_agg[buyer_key] = {"name": buyer_name, "spent": o_gmv, "orders": 1, "order_list": []}

            try:
                s_items = json.loads(o.line_items_json) if o.line_items_json else []
            except (json.JSONDecodeError, TypeError):
                s_items = []
            if not isinstance(s_items, list):
                s_items = [s_items] if isinstance(s_items, dict) else []
            s_order_merged: dict[str, dict] = {}
            for it in s_items:
                if not isinstance(it, dict):
                    continue
                s_title = str(
                    it.get("product_name") or it.get("sku_name") or it.get("title") or it.get("item_name") or ""
                ).strip() or "Unknown item"
                s_sku = str(it.get("sku_name") or "").strip()
                s_variant = s_sku if s_sku and s_sku.lower() != "default" and s_sku.lower() != s_title.lower() else None
                s_key = (s_title.lower() + "||" + (s_variant or "").lower()).strip()
                try:
                    s_qty = max(int(it.get("quantity") or it.get("sku_quantity") or 1), 1)
                except (TypeError, ValueError):
                    s_qty = 1
                stream_items += s_qty
                s_unit = 0.0
                for pk in ("sale_price", "sku_sale_price", "price", "unit_price"):
                    val = it.get(pk)
                    if val is not None:
                        try:
                            s_unit = float(val)
                        except (TypeError, ValueError):
                            continue
                        break
                s_img = str(it.get("sku_image") or it.get("product_image") or it.get("image_url") or "").strip() or None
                if s_key in s_order_merged:
                    s_order_merged[s_key]["qty"] += s_qty
                else:
                    s_order_merged[s_key] = {"title": s_title, "qty": s_qty, "sku_image": s_img}
                if s_key in stream_product_agg:
                    stream_product_agg[s_key]["qty"] += s_qty
                    stream_product_agg[s_key]["revenue"] += round(s_qty * s_unit, 2)
                    if not stream_product_agg[s_key]["sku_image"] and s_img:
                        stream_product_agg[s_key]["sku_image"] = s_img
                else:
                    stream_product_agg[s_key] = {
                        "title": s_title, "variant": s_variant, "sku_image": s_img,
                        "qty": s_qty, "revenue": round(s_qty * s_unit, 2),
                        "buyers": {},
                    }
                if buyer_name not in stream_product_agg[s_key].get("buyers", {}):
                    stream_product_agg[s_key].setdefault("buyers", {})[buyer_name] = 0
                stream_product_agg[s_key]["buyers"][buyer_name] += s_qty

            if len(stream_customer_agg[buyer_key]["order_list"]) < 20:
                stream_customer_agg[buyer_key]["order_list"].append({
                    "order_number": o.order_number,
                    "total": round(o_gmv, 2),
                    "items": list(s_order_merged.values()),
                    "created_at": o.created_at.isoformat() if o.created_at else None,
                })

        stream_top_sellers = sorted(stream_product_agg.values(), key=lambda p: p["revenue"], reverse=True)[:8]
        for sts in stream_top_sellers:
            sts["revenue"] = round(sts["revenue"], 2)
            sbd = sts.pop("buyers", {})
            sts["buyers"] = sorted(
                [{"name": n, "qty": q} for n, q in sbd.items()],
                key=lambda x: x["qty"], reverse=True,
            )
        stream_top_buyers = sorted(stream_customer_agg.values(), key=lambda b: b["spent"], reverse=True)[:10]
        for stb in stream_top_buyers:
            stb["spent"] = round(stb["spent"], 2)

        result["stream_gmv"] = round(stream_gmv, 2)
        result["stream_orders"] = stream_paid
        result["stream_items"] = stream_items
        result["stream_top_sellers"] = stream_top_sellers or _live_product_top_sellers(product_scope)
        result["stream_top_buyers"] = stream_top_buyers
        surprise_set_orders = stream_orders_rows
        surprise_sets_scope_label = "Selected stream" if stream_context.get("creator_filter_enabled") else "Stream window"

    surprise_sets = _build_surprise_set_summaries(
        surprise_set_orders,
        include_valuation=True,
        manual_prices=_load_surprise_set_manual_prices(session),
    )
    result["surprise_sets"] = surprise_sets
    result["surprise_sets_total_gmv"] = round(sum(float(row.get("gmv") or 0.0) for row in surprise_sets), 2)
    result["surprise_sets_scope_label"] = surprise_sets_scope_label

    return _apply_tiktok_session_metrics(result, stream_context)

def _compute_order_velocity(session: Session, stream_context: Optional[dict[str, Any]] = None) -> list[dict]:
    """Compute per-minute order counts for the current stream window."""
    stream_context = stream_context or {}
    account_scope = (
        _stream_account_scope_for_context(session, stream_context)
        if stream_context.get("creator_filter_enabled")
        else {}
    )
    start = stream_context.get("start") if stream_context.get("creator_filter_enabled") else stream_context.get("start") or _stream_range.get("start")
    if not start:
        return []
    if stream_context.get("creator_filter_enabled"):
        end_dt = stream_context.get("end") or datetime.now(timezone.utc)
    else:
        end_dt = stream_context.get("end") or _stream_range.get("end") or datetime.now(timezone.utc)
    orders_query = (
        _order_rows_select()
        .where(TikTokOrder.created_at >= start, TikTokOrder.created_at <= end_dt)
        .order_by(TikTokOrder.created_at)
    )
    orders_query = _apply_tiktok_account_scope(orders_query, account_scope)
    scoped_orders = session.exec(orders_query).all()
    scoped_orders = _filter_orders_to_affiliate_creator(scoped_orders, stream_context)
    if _should_use_live_product_scope(stream_context):
        scoped_orders, _scope = _filter_orders_to_live_products(
            scoped_orders,
            stream_context,
            db_session=session,
        )
    order_times = [order.created_at for order in scoped_orders if tiktok_order_is_paid(order)]
    if not order_times:
        return []
    buckets: dict[int, int] = {}
    for ts in order_times:
        if ts.tzinfo is None:
            ts = ts.replace(tzinfo=timezone.utc)
        minute_key = int(ts.timestamp()) // 60
        buckets[minute_key] = buckets.get(minute_key, 0) + 1
    start_min = int(start.timestamp()) // 60
    end_min = int(end_dt.timestamp()) // 60
    result = []
    for m in range(max(start_min, end_min - 59), end_min + 1):
        result.append({"minute": m, "count": buckets.get(m, 0)})
    return result

def _compute_stream_duration_minutes(gmv_data: dict) -> float | None:
    start_utc = gmv_data.get("stream_start_utc")
    end_utc = gmv_data.get("stream_end_utc")
    if not start_utc:
        return None
    try:
        st = datetime.fromisoformat(start_utc) if isinstance(start_utc, str) else start_utc
        if st.tzinfo is None:
            st = st.replace(tzinfo=timezone.utc)
        if end_utc:
            et = datetime.fromisoformat(end_utc) if isinstance(end_utc, str) else end_utc
            if et.tzinfo is None:
                et = et.replace(tzinfo=timezone.utc)
        else:
            et = datetime.now(timezone.utc)
        return round((et - st).total_seconds() / 60, 1)
    except Exception:
        return None


# ---------------------------------------------------------------------------
# Routes
# ---------------------------------------------------------------------------

@router.get("/tiktok/streamer", response_class=HTMLResponse)
def tiktok_streamer_page(
    request: Request,
    creator: Optional[str] = Query(default=None),
    stream: Optional[str] = Query(default=None),
    session: Session = Depends(get_session),
):
    # Employees can see the live stream dashboard (TikTok GMV + goal bar +
    # order feed). TikTok numbers are explicitly visible to floor staff so
    # they can chase goals during the stream.
    if denial := _require_live_stream(request, session):
        return denial

    stream_context = _build_effective_stream_context(session, creator, legacy_stream_id=stream)
    selected_creator = stream_context.get("selected_creator") or DEFAULT_STREAM_CREATOR
    selected_stream_id = stream_context.get("selected_stream_id") or ""
    current_streamer = get_current_streamer(session) or ""

    page_load_floor = datetime.now(timezone.utc) - timedelta(hours=24)
    scoped_orders, _product_scope = _load_scoped_stream_orders(
        session,
        stream_context,
        page_load_floor,
        include_refund_updates=True,
    )
    orders = scoped_orders[:500]

    cards = [_build_streamer_order_card(o) for o in orders]
    buyer_totals = _compute_buyer_lifetime_totals(session)
    _enrich_cards_with_buyer_totals(cards, buyer_totals)

    # Scope MAX(updated_at) to 24h window so old orders getting status-update
    # webhooks don't advance the cursor and cause stale orders to reappear.
    latest_updated_at = _latest_updated_at_for_orders(scoped_orders)
    latest_updated_at_text = None
    if latest_updated_at is not None:
        if latest_updated_at.tzinfo is None:
            latest_updated_at = latest_updated_at.replace(tzinfo=timezone.utc)
        latest_updated_at_text = latest_updated_at.isoformat()

    total_count = len(scoped_orders)
    gmv_data = _streamer_session_gmv(session, stream_context=stream_context)
    creator_order_rows_precise = _creator_order_rows_are_precise(stream_context)

    chat_info = get_chat_status()
    live_room_id = _live_room_id_for_stream(chat_info, stream_context)
    live_analytics = _get_live_analytics_snapshot()

    live_session = stream_context.get("live_session") or {}
    stream_data = {
        "stream_gmv": gmv_data.get("stream_gmv"),
        "stream_orders": gmv_data.get("stream_orders"),
        "stream_items": gmv_data.get("stream_items"),
        "stream_start_utc": gmv_data.get("stream_start_utc"),
        "tiktok_gmv": live_session.get("gmv") if live_session.get("ok") else None,
        "tiktok_items_sold": live_session.get("items_sold") if live_session.get("ok") else None,
        "tiktok_customers": live_session.get("customers") if live_session.get("ok") else None,
        "live_title": live_session.get("title") if live_session.get("ok") else None,
        "stream_range_source": stream_context.get("source"),
        "selected_creator": selected_creator,
        "selected_creator_label": stream_context.get("selected_creator_label") or "",
        "selected_stream_id": selected_stream_id,
        "selected_stream_label": stream_context.get("selected_stream_label") or "",
        "creator_filter_enabled": stream_context.get("creator_filter_enabled"),
        "creator_order_attribution": stream_context.get("creator_order_attribution"),
        "creator_order_attribution_message": _creator_order_attribution_message(stream_context),
        "creator_order_rows_precise": creator_order_rows_precise,
        "stream_metric_source": gmv_data.get("stream_metric_source"),
        "stream_metric_label": gmv_data.get("stream_metric_label"),
        "stream_metric_note": gmv_data.get("stream_metric_note"),
        "live_room_id": live_room_id,
        "is_live": stream_context.get("is_live"),
    }

    return templates.TemplateResponse(request, "tiktok_streamer.html", {
        "request": request,
        "title": "TikTok Live Orders",
        "orders_json": json.dumps(cards),
        "latest_updated_at": latest_updated_at_text,
        "total_count": total_count,
        "session_gmv": gmv_data["session_gmv"],
        "session_orders": gmv_data["session_orders"],
        "session_total_orders": gmv_data["session_total_orders"],
        "top_sellers_json": json.dumps(gmv_data.get("top_sellers", [])),
        "top_buyers_json": json.dumps(gmv_data.get("top_buyers", [])),
        "stream_top_sellers_json": json.dumps(gmv_data.get("stream_top_sellers", [])),
        "stream_top_buyers_json": json.dumps(gmv_data.get("stream_top_buyers", [])),
        "surprise_sets_json": json.dumps(gmv_data.get("surprise_sets", [])),
        "surprise_sets_scope_label": gmv_data.get("surprise_sets_scope_label") or "Today",
        "live_analytics_json": json.dumps(live_analytics),
        "stream_data_json": json.dumps(stream_data),
        "stream_sessions_json": json.dumps(stream_context.get("sessions") or []),
        "build_version": _BUILD_VERSION,
        "chat_status": chat_info["status"],
        "current_user": getattr(request.state, "current_user", None),
        "streamers": get_streamer_names(session),
        "platforms": PLATFORMS,
        "current_streamer": current_streamer,
        "creator_options": _creator_options(selected_creator),
        "selected_creator": selected_creator,
        "selected_creator_label": stream_context.get("selected_creator_label") or "",
        "selected_stream_id": selected_stream_id,
        "selected_stream_label": stream_context.get("selected_stream_label") or "",
        "creator_filter_enabled": stream_context.get("creator_filter_enabled"),
        "creator_order_attribution": stream_context.get("creator_order_attribution"),
        "creator_order_attribution_message": _creator_order_attribution_message(stream_context),
        "creator_order_rows_precise": creator_order_rows_precise,
        "live_room_id": live_room_id,
        "surprise_set_price_editor_url": _surprise_set_price_editor_url(selected_creator, selected_stream_id),
        "gmv_goal": float(_get_app_setting(session, "stream_gmv_goal", "0") or "0"),
        "high_value_threshold": float(_get_app_setting(session, "high_value_threshold", "100") or "100"),
        "vip_buyer_threshold": float(_get_app_setting(session, "vip_buyer_threshold", "5000") or "5000"),
        "team_shell": request.query_params.get("team_shell") == "1",
    })

@router.get("/tiktok/streamer/poll")
def tiktok_streamer_poll(
    request: Request,
    since: Optional[str] = Query(default=None),
    creator: Optional[str] = Query(default=None),
    stream: Optional[str] = Query(default=None),
    session: Session = Depends(get_session),
    snapshot: bool = False,
):
    if denial := _require_live_stream(request, session):
        return denial
    stream_context = _build_effective_stream_context(session, creator, legacy_stream_id=stream)
    selected_creator = stream_context.get("selected_creator") or DEFAULT_STREAM_CREATOR
    selected_stream_id = stream_context.get("selected_stream_id") or ""
    now_utc = datetime.now(timezone.utc)
    created_at_floor = now_utc - timedelta(hours=24)

    since_dt = None
    if since:
        try:
            since_dt = datetime.fromisoformat(since)
            if since_dt.tzinfo is None:
                since_dt = since_dt.replace(tzinfo=timezone.utc)
        except (ValueError, TypeError):
            since_dt = None

    # One load serves both the current scope (paid orders) and the changes since
    # the cursor (which may also include refund/cancel updates).
    window_orders, _product_scope = _load_scoped_stream_orders(
        session,
        stream_context,
        created_at_floor,
        order_by_updated=True,
        include_refund_updates=snapshot or since_dt is not None,
    )
    scoped_orders = [order for order in window_orders if tiktok_order_is_paid(order)]
    new_orders = [
        order
        for order in window_orders
        if since_dt is None or (_coerce_utc_datetime(order.updated_at) or since_dt) > since_dt
    ]
    if snapshot:
        orders = sorted(window_orders, key=lambda row: (row.created_at, row.id), reverse=True)[:500]
    else:
        orders = [order for order in new_orders if _is_live_feed_push_order(order, now_utc)]
    cards = [_build_streamer_order_card(o) for o in orders]
    for order, card in zip(orders, cards):
        card["push_as_sale"] = _is_live_feed_push_order(order, now_utc) and not _is_refund_update_order(order)
    if cards:
        buyer_totals = _compute_buyer_lifetime_totals(session)
        _enrich_cards_with_buyer_totals(cards, buyer_totals)

    # Scope MAX(updated_at) to the same 24h window used for order queries.
    # Using global MAX caused the cursor to jump forward when old orders got
    # status-update webhooks, which made stale orders reappear at the top. When
    # polling with a cursor, include refund-only updates so clients do not replay
    # the same cancel/refund alert forever.
    cursor_orders = [*scoped_orders, *new_orders] if since_dt is not None else scoped_orders
    latest_updated_at = _latest_updated_at_for_orders(cursor_orders)
    if since_dt is not None and (latest_updated_at is None or latest_updated_at < since_dt):
        latest_updated_at = since_dt
    latest_updated_at_text = None
    if latest_updated_at is not None:
        if latest_updated_at.tzinfo is None:
            latest_updated_at = latest_updated_at.replace(tzinfo=timezone.utc)
        latest_updated_at_text = latest_updated_at.isoformat()

    total_count = len(scoped_orders)
    creator_order_rows_precise = _creator_order_rows_are_precise(stream_context)

    gmv_data = _streamer_session_gmv(session, stream_context=stream_context)
    live_session = stream_context.get("live_session") or {}
    current_streamer = get_current_streamer(session) or ""
    chat_info = get_chat_status()
    live_room_id = _live_room_id_for_stream(chat_info, stream_context)
    # The browser keys rows by tiktok_order_id and shows the newest-created
    # orders, so reconcile against the same id and ordering.
    newest_created_orders = orders if snapshot else sorted(
        scoped_orders,
        key=lambda o: _coerce_utc_datetime(o.created_at) or datetime.min.replace(tzinfo=timezone.utc),
        reverse=True,
    )

    return {
        "orders": cards,
        "snapshot": snapshot,
        "current_order_ids": [str(o.tiktok_order_id) for o in newest_created_orders[:500]],
        "latest_updated_at": latest_updated_at_text,
        "total_count": total_count,
        "session_gmv": gmv_data["session_gmv"],
        "session_orders": gmv_data["session_orders"],
        "session_total_orders": gmv_data["session_total_orders"],
        "top_sellers": gmv_data.get("top_sellers", []),
        "top_buyers": gmv_data.get("top_buyers", []),
        "stream_top_sellers": gmv_data.get("stream_top_sellers", []),
        "stream_top_buyers": gmv_data.get("stream_top_buyers", []),
        "surprise_sets": gmv_data.get("surprise_sets", []),
        "surprise_sets_total_gmv": gmv_data.get("surprise_sets_total_gmv", 0.0),
        "surprise_sets_scope_label": gmv_data.get("surprise_sets_scope_label") or "Today",
        "live_analytics": _get_live_analytics_snapshot(),
        "stream_gmv": gmv_data.get("stream_gmv"),
        "stream_orders": gmv_data.get("stream_orders"),
        "stream_items": gmv_data.get("stream_items"),
        "stream_start_utc": gmv_data.get("stream_start_utc"),
        "tiktok_gmv": live_session.get("gmv") if live_session.get("ok") else None,
        "stream_range_source": stream_context.get("source"),
        "stream_metric_source": gmv_data.get("stream_metric_source"),
        "stream_metric_label": gmv_data.get("stream_metric_label"),
        "stream_metric_note": gmv_data.get("stream_metric_note"),
        "stream_sessions": stream_context.get("sessions") or [],
        "is_live": stream_context.get("is_live"),
        "live_room_id": live_room_id,
        "build_version": _BUILD_VERSION,
        "gmv_goal": float(_get_app_setting(session, "stream_gmv_goal", "0") or "0"),
        "high_value_threshold": float(_get_app_setting(session, "high_value_threshold", "100") or "100"),
        "vip_buyer_threshold": float(_get_app_setting(session, "vip_buyer_threshold", "5000") or "5000"),
        "order_velocity": _compute_order_velocity(session, stream_context=stream_context),
        "stream_end_utc": gmv_data.get("stream_end_utc"),
        "stream_duration_minutes": _compute_stream_duration_minutes(gmv_data),
        "current_streamer": current_streamer,
        "selected_creator": selected_creator,
        "selected_creator_label": stream_context.get("selected_creator_label") or "",
        "selected_stream_id": selected_stream_id,
        "selected_stream_label": stream_context.get("selected_stream_label") or "",
        "creator_filter_enabled": stream_context.get("creator_filter_enabled"),
        "creator_order_attribution": stream_context.get("creator_order_attribution"),
        "creator_order_attribution_message": _creator_order_attribution_message(stream_context),
        "creator_order_rows_precise": creator_order_rows_precise,
    }

@router.get("/tiktok/streamer/goal")
def get_streamer_goal(request: Request, session: Session = Depends(get_session)):
    if denial := _require_live_stream(request, session):
        return denial
    return {
        "gmv_goal": float(_get_app_setting(session, "stream_gmv_goal", "0") or "0"),
        "high_value_threshold": float(_get_app_setting(session, "high_value_threshold", "100") or "100"),
        "vip_buyer_threshold": float(_get_app_setting(session, "vip_buyer_threshold", "5000") or "5000"),
    }

@router.post("/tiktok/streamer/goal")
def set_streamer_goal(request: Request, session: Session = Depends(get_session), body: dict = None):
    if denial := require_role_response(request, "reviewer"):
        return denial
    if body is None:
        body = {}
    if "goal" in body:
        _set_app_setting(session, "stream_gmv_goal", str(float(body["goal"])))
    if "high_value_threshold" in body:
        _set_app_setting(session, "high_value_threshold", str(float(body["high_value_threshold"])))
    if "vip_buyer_threshold" in body:
        _set_app_setting(session, "vip_buyer_threshold", str(float(body["vip_buyer_threshold"])))
    if "vip_presence_timeout_min" in body:
        _set_app_setting(session, "vip_presence_timeout_min", str(max(1.0, float(body["vip_presence_timeout_min"]))))
    return {"ok": True}


@router.post("/tiktok/streamer/surprise-set-price")
def set_surprise_set_manual_price(request: Request, session: Session = Depends(get_session), body: dict = None):
    if denial := require_role_response(request, "reviewer"):
        return denial
    body = body or {}
    title = str(body.get("title") or "").strip()
    raw_price = body.get("unit_price")
    clear_price = bool(body.get("clear")) or str(body.get("action") or "").strip().lower() in {"clear", "delete"}
    user = getattr(request.state, "current_user", None) or get_request_user(request)
    updated_by = (
        str(getattr(user, "display_name", "") or getattr(user, "username", "") or "").strip()
        if user
        else ""
    )
    try:
        if not title:
            raise ValueError("Manual price title is required")
        if clear_price:
            _delete_surprise_set_manual_price(session, title)
            saved = None
        elif raw_price in (None, ""):
            saved = _load_surprise_set_manual_prices(session).get(_surprise_set_manual_price_key(title))
        else:
            saved = _save_surprise_set_manual_price(session, title, raw_price, updated_by=updated_by)
    except ValueError as exc:
        return JSONResponse({"ok": False, "error": str(exc)}, status_code=400)
    with _gmv_cache_lock:
        _gmv_cache.clear()
    return {"ok": True, "price": saved}


@router.get("/tiktok/streamer/surprise-set-prices", response_class=HTMLResponse)
def tiktok_streamer_surprise_set_prices(
    request: Request,
    creator: Optional[str] = Query(default=None),
    stream: Optional[str] = Query(default=None),
    session: Session = Depends(get_session),
):
    if denial := _require_live_stream(request, session):
        return denial

    stream_context = _build_effective_stream_context(session, creator, legacy_stream_id=stream)
    gmv_data = _streamer_session_gmv(session, stream_context=stream_context)
    manual_prices = _load_surprise_set_manual_prices(session)
    editor_sets = _build_surprise_set_price_editor_sets(gmv_data.get("surprise_sets", []), manual_prices)
    chase_count = sum(len((row.get("valuation") or {}).get("chases") or []) for row in editor_sets)
    selected_creator = stream_context.get("selected_creator") or DEFAULT_STREAM_CREATOR
    selected_stream_id = stream_context.get("selected_stream_id") or ""
    return templates.TemplateResponse(
        request,
        "tiktok_surprise_set_prices.html",
        {
            "request": request,
            "title": "Surprise Set Prices",
            "sets": editor_sets,
            "sets_json": json.dumps(editor_sets),
            "chase_count": chase_count,
            "surprise_sets_scope_label": gmv_data.get("surprise_sets_scope_label") or "Today",
            "surprise_sets_total_gmv": gmv_data.get("surprise_sets_total_gmv", 0.0),
            "selected_creator": selected_creator,
            "selected_creator_label": stream_context.get("selected_creator_label") or "",
            "selected_stream_id": selected_stream_id,
            "selected_stream_label": stream_context.get("selected_stream_label") or "",
            "streamer_url": _streamer_url(selected_creator, selected_stream_id),
            "current_user": getattr(request.state, "current_user", None),
        },
    )


@router.get("/tiktok/streamer/config", response_class=HTMLResponse)
def tiktok_streamer_config(request: Request, session: Session = Depends(get_session)):
    """Backend page to configure the stream date range shown on the streamer dashboard."""
    if denial := require_role_response(request, "admin"):
        return denial
    current_goal = float(_get_app_setting(session, "stream_gmv_goal", "0") or "0")
    current_threshold = float(_get_app_setting(session, "high_value_threshold", "100") or "100")
    s = _stream_range["start"]
    e = _stream_range["end"]
    start_val = s.astimezone(PACIFIC_TZ).strftime("%Y-%m-%dT%H:%M") if s else ""
    end_val = e.astimezone(PACIFIC_TZ).strftime("%Y-%m-%dT%H:%M") if e else ""
    source = _stream_range_source

    live_snap = _get_live_session_snapshot()
    has_auto = bool(live_snap.get("ok") and live_snap.get("start_time"))
    auto_title = str(live_snap.get("title") or "") if has_auto else ""
    auto_gmv = float(live_snap.get("gmv") or 0) if has_auto else 0.0
    auto_start_ts = int(live_snap.get("start_time") or 0) if has_auto else 0
    auto_end_ts = int(live_snap.get("end_time") or 0) if has_auto else 0
    if auto_start_ts > 0:
        auto_start_str = datetime.fromtimestamp(auto_start_ts, tz=PACIFIC_TZ).strftime("%b %d, %Y %I:%M %p")
    else:
        auto_start_str = ""
    if auto_end_ts > 0:
        auto_end_str = datetime.fromtimestamp(auto_end_ts, tz=PACIFIC_TZ).strftime("%b %d, %Y %I:%M %p")
    else:
        auto_end_str = ""

    phone_head = embedded_phone_head(request)
    if phone_head:
        from html import escape
        auto_title = escape(auto_title)
        source = "auto" if _get_app_setting(session, "stream_range_source", source) == "auto" else "manual"

    html = f"""<!DOCTYPE html>
<html><head>
<meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Stream Config</title>
{phone_head}
<link rel="stylesheet" href="https://cdn.jsdelivr.net/npm/flatpickr/dist/flatpickr.min.css">
<link rel="stylesheet" href="https://cdn.jsdelivr.net/npm/flatpickr/dist/themes/dark.css">
<style>
  body {{ font-family: system-ui, sans-serif; background: #0f0f0f; color: #e5e5e5;
         display: flex; justify-content: center; padding: 40px 16px; margin: 0; }}
  .card {{ background: #1a1a1a; border-radius: 16px; padding: 32px; max-width: 480px; width: 100%; }}
  h1 {{ font-size: 20px; margin: 0 0 8px; }}
  .subtitle {{ font-size: 13px; color: #888; margin-bottom: 24px; }}
  label {{ display: block; font-size: 11px; font-weight: 700; text-transform: uppercase;
           letter-spacing: .1em; color: #888; margin-bottom: 6px; }}
  .fp-input {{ width: 100%; padding: 12px 14px; border-radius: 10px;
    border: 1px solid #333; background: #111; color: #e5e5e5; font-size: 15px;
    margin-bottom: 18px; box-sizing: border-box; cursor: pointer; }}
  .fp-input:focus {{ outline: none; border-color: #22c55e; }}
  .row {{ display: flex; gap: 12px; margin-top: 8px; }}
  button {{ flex: 1; padding: 13px; border: none; border-radius: 10px; font-size: 14px;
            font-weight: 700; cursor: pointer; transition: all .15s; }}
  button:hover {{ opacity: .85; }}
  .btn-save {{ background: #22c55e; color: #000; }}
  .btn-clear {{ background: #333; color: #ccc; }}
  .btn-auto {{ background: #6366f1; color: #fff; }}
  .status {{ margin-top: 16px; font-size: 13px; color: #22c55e; display: none; text-align: center;
             padding: 8px; border-radius: 8px; background: rgba(34,197,94,.1); }}
  a {{ color: #22c55e; text-decoration: none; }}
  a:hover {{ text-decoration: underline; }}
  .flatpickr-calendar {{ font-family: system-ui, sans-serif !important; }}
  .source-badge {{ display: inline-block; font-size: 10px; font-weight: 700; text-transform: uppercase;
    letter-spacing: .08em; padding: 3px 8px; border-radius: 6px; }}
  .source-auto {{ background: rgba(99,102,241,.15); color: #818cf8; }}
  .source-manual {{ background: rgba(34,197,94,.15); color: #22c55e; }}
  .auto-card {{ background: #111; border: 1px solid #333; border-radius: 12px; padding: 16px;
    margin-bottom: 20px; }}
  .auto-card h3 {{ font-size: 13px; margin: 0 0 8px; color: #818cf8; }}
  .auto-row {{ font-size: 12px; color: #aaa; margin: 3px 0; }}
  .auto-row strong {{ color: #e5e5e5; }}
  hr {{ border: none; border-top: 1px solid #333; margin: 20px 0; }}
</style>
</head><body>
<div class="card">
  <h1>Stream Config <span class="source-badge {'source-auto' if source == 'auto' else 'source-manual'}">{source}</span></h1>
  <p class="subtitle">Set the date range for the current stream. GMV will be calculated from orders in this window.</p>
  {'<div class="auto-card" id="auto-card"><h3>Latest Detected Stream</h3>' +
   '<div class="auto-row"><strong>' + auto_title + '</strong></div>' +
   '<div class="auto-row">Start: <strong>' + auto_start_str + '</strong></div>' +
   '<div class="auto-row">End: <strong>' + (auto_end_str or 'ongoing') + '</strong></div>' +
   '<div class="auto-row">TikTok GMV: <strong style="color:#22c55e;">$' + f'{auto_gmv:,.2f}' + '</strong></div>' +
   '<div class="row" style="margin-top:12px;"><button class="btn-auto" onclick="useAuto()">Use This Stream</button></div></div>'
   if has_auto else '<div class="auto-card"><h3>Auto-Detection</h3><div class="auto-row">No live sessions detected yet. Data appears after a stream ends.</div></div>'}
  <hr>
  <label>Stream Start (Pacific)</label>
  <input class="fp-input" id="start" placeholder="Click to pick date & time" readonly>
  <label>Stream End (Pacific) — leave blank for ongoing</label>
  <input class="fp-input" id="end" placeholder="Click to pick date & time (optional)" readonly>
  <div class="row">
    <button class="btn-save" onclick="save()">Save (Manual)</button>
    <button class="btn-clear" onclick="clearRange()">Clear</button>
  </div>
  <div class="status" id="status"></div>
  <hr>
  <label>Stream GMV Goal ($)</label>
  <input class="fp-input" id="gmv-goal" type="number" min="0" step="100" value="{current_goal:.0f}" placeholder="e.g. 5000" style="cursor:text;">
  <label>High-Value Order Threshold ($)</label>
  <input class="fp-input" id="hv-threshold" type="number" min="0" step="10" value="{current_threshold:.0f}" placeholder="e.g. 100" style="cursor:text;">
  <label>VIP Buyer Lifetime Spend Threshold ($)</label>
  <input class="fp-input" id="vip-threshold" type="number" min="0" step="500" value="{float(_get_app_setting(session, 'vip_buyer_threshold', '5000') or '5000'):.0f}" placeholder="e.g. 5000" style="cursor:text;">
  <label>VIP Chat Presence Timeout (minutes)</label>
  <input class="fp-input" id="vip-presence-timeout" type="number" min="1" step="5" value="{float(_get_app_setting(session, 'vip_presence_timeout_min', '30') or '30'):.0f}" placeholder="e.g. 30" style="cursor:text;">
  <p style="font-size:11px;color:#666;margin:-12px 0 18px;">How long after a VIP's last activity before they drop off the "In Chat" panel. For long streams, try 60-120 min. They reappear instantly if they interact again.</p>
  <div class="row">
    <button style="background:#6366f1;color:#fff;" onclick="saveGoalSettings()">Save Goal Settings</button>
  </div>
  <div class="status" id="goal-status"></div>
  <p style="margin-top:24px;font-size:12px;text-align:center;">
    <a href="/tiktok/streamer">&larr; Back to Streamer Dashboard</a>
  </p>
</div>
"""
    if phone_head:
        # Native phone pickers and session-bound saves. Keep the desktop picker separate.
        from ..csrf import issue_token
        controls = templates.get_template("_ops_stream_settings.html").render(
            start=start_val, end=end_val, csrf_token=issue_token(request),
        )
        return HTMLResponse(html + controls + "</body></html>", headers={"Cache-Control": "no-store"})

    html += f"""<script src="https://cdn.jsdelivr.net/npm/flatpickr"></script>
<script>
var fpOpts = {{
  enableTime: true,
  dateFormat: 'Y-m-d H:i',
  altInput: true,
  altFormat: 'M j, Y  h:i K',
  time_24hr: false,
  theme: 'dark',
  disableMobile: true
}};
var fpStart = flatpickr('#start', Object.assign({{}}, fpOpts, {{
  defaultDate: '{start_val}'.replace('T', ' ') || null
}}));
var fpEnd = flatpickr('#end', Object.assign({{}}, fpOpts, {{
  defaultDate: '{end_val}'.replace('T', ' ') || null
}}));
function flash(msg, ok) {{
  var el = document.getElementById('status');
  el.textContent = msg;
  el.style.color = ok ? '#22c55e' : '#ef4444';
  el.style.background = ok ? 'rgba(34,197,94,.1)' : 'rgba(239,68,68,.1)';
  el.style.display = 'block';
  setTimeout(function() {{ el.style.display = 'none'; }}, 3000);
}}
function save() {{
  var s = document.getElementById('start').value;
  var e = document.getElementById('end').value;
  fetch('/tiktok/streamer/config', {{ method: 'POST', headers: {{'Content-Type': 'application/json'}},
    body: JSON.stringify({{ start: s, end: e }}) }})
    .then(function(r) {{ return r.json(); }})
    .then(function(d) {{ flash(d.ok ? 'Saved (manual)!' : (d.error || 'Error'), d.ok); }});
}}
function clearRange() {{
  fpStart.clear();
  fpEnd.clear();
  fetch('/tiktok/streamer/config', {{ method: 'POST', headers: {{'Content-Type': 'application/json'}},
    body: JSON.stringify({{ start: '', end: '' }}) }})
    .then(function(r) {{ return r.json(); }})
    .then(function() {{ flash('Cleared!', true); }});
}}
function useAuto() {{
  fetch('/tiktok/streamer/config/auto', {{ method: 'POST', headers: {{'Content-Type': 'application/json'}} }})
    .then(function(r) {{ return r.json(); }})
    .then(function(d) {{
      if (d.ok) {{ flash('Switched to auto mode!', true); setTimeout(function(){{ location.reload(); }}, 1000); }}
      else {{ flash('Error switching to auto', false); }}
    }});
}}
function saveGoalSettings() {{
  var goal = parseFloat(document.getElementById('gmv-goal').value) || 0;
  var threshold = parseFloat(document.getElementById('hv-threshold').value) || 100;
  var vipThreshold = parseFloat(document.getElementById('vip-threshold').value) || 5000;
  var presenceTimeout = parseFloat(document.getElementById('vip-presence-timeout').value) || 30;
  fetch('/tiktok/streamer/goal', {{ method: 'POST', headers: {{'Content-Type': 'application/json'}},
    body: JSON.stringify({{ goal: goal, high_value_threshold: threshold, vip_buyer_threshold: vipThreshold, vip_presence_timeout_min: presenceTimeout }}) }})
    .then(function(r) {{ return r.json(); }})
    .then(function(d) {{
      var el = document.getElementById('goal-status');
      el.textContent = 'Saved!';
      el.style.color = '#22c55e';
      el.style.background = 'rgba(34,197,94,.1)';
      el.style.display = 'block';
      setTimeout(function() {{ el.style.display = 'none'; }}, 3000);
    }});
}}
</script>
</body></html>"""
    return HTMLResponse(content=html)

@router.post("/tiktok/streamer/config")
def tiktok_streamer_config_save(request: Request, body: dict = None):
    if denial := require_role_response(request, "admin"):
        return denial
    if body is None:
        body = {}
    start_str = (body.get("start") or "").strip()
    end_str = (body.get("end") or "").strip()

    if start_str:
        try:
            naive = datetime.fromisoformat(start_str)
            _stream_range["start"] = naive.replace(tzinfo=PACIFIC_TZ).astimezone(timezone.utc)
        except (ValueError, TypeError):
            return {"ok": False, "error": "Invalid start date"}
    else:
        _stream_range["start"] = None

    if end_str:
        try:
            naive = datetime.fromisoformat(end_str)
            _stream_range["end"] = naive.replace(tzinfo=PACIFIC_TZ).astimezone(timezone.utc)
        except (ValueError, TypeError):
            return {"ok": False, "error": "Invalid end date"}
    else:
        _stream_range["end"] = None

    _save_stream_range(source="manual")
    return {"ok": True, "start": str(_stream_range["start"] or ""), "end": str(_stream_range["end"] or "")}

@router.post("/tiktok/streamer/config/auto")
def tiktok_streamer_config_auto(request: Request):
    """Switch stream range to auto mode, applying the latest detected session immediately."""
    if denial := require_role_response(request, "admin"):
        return denial
    snap = _get_live_session_snapshot()
    start_ts = snap.get("start_time") or 0
    end_ts = snap.get("end_time") or 0
    if isinstance(start_ts, int) and start_ts > 0:
        _stream_range["start"] = datetime.fromtimestamp(start_ts, tz=timezone.utc)
        _stream_range["end"] = datetime.fromtimestamp(end_ts, tz=timezone.utc) if isinstance(end_ts, int) and end_ts > 0 else None
    _save_stream_range(source="auto")
    return {
        "ok": True,
        "source": "auto",
        "start": str(_stream_range["start"] or ""),
        "end": str(_stream_range["end"] or ""),
        "session": snap if snap.get("ok") else None,
    }

@router.get("/tiktok/streamer/chat/poll")
def tiktok_streamer_chat_poll(
    request: Request,
    since: int = Query(default=0),
    session: Session = Depends(get_session),
):
    if denial := _require_live_stream(request):
        return denial
    messages = get_live_chat_messages(since_idx=since)
    status_info = get_chat_status()
    latest_idx = messages[-1]["idx"] if messages else since

    vip_threshold = float(_get_app_setting(session, "vip_buyer_threshold", "5000") or "5000")
    presence_timeout_min = float(_get_app_setting(session, "vip_presence_timeout_min", "30") or "30")
    vip_in_chat: list[dict] = []
    if vip_threshold > 0:
        viewers = get_stream_viewers(presence_timeout=presence_timeout_min * 60)
        buyer_totals = _compute_buyer_lifetime_totals(session)
        for v in viewers:
            key = v["username"].strip().lower()
            spent = buyer_totals.get(key, 0.0)
            if spent >= vip_threshold:
                vip_in_chat.append({
                    "username": v["username"],
                    "lifetime_spent": round(spent, 2),
                    "active": v["active"],
                })
        vip_in_chat.sort(key=lambda x: x["lifetime_spent"], reverse=True)

    return {
        "messages": messages,
        "latest_idx": latest_idx,
        "status": status_info["status"],
        "viewer_count": status_info["viewer_count"],
        "vip_in_chat": vip_in_chat,
    }


# ---------------------------------------------------------------------------
# Giveaway endpoints
# ---------------------------------------------------------------------------

@router.post("/tiktok/streamer/giveaway/start")
async def tiktok_giveaway_start(request: Request, body: dict = None):
    if denial := require_role_response(request, "admin"):
        return denial

    from ..tiktok_giveaway import get_giveaway_state, run_giveaway
    import app.tiktok_giveaway as _gmod

    state = get_giveaway_state()
    if state.status == "running":
        return {"ok": False, "error": "A giveaway is already running."}

    body = body or {}
    product_name = (body.get("product_name") or "").strip()
    if not product_name:
        return {"ok": False, "error": "product_name is required."}

    winners = int(body.get("winners", 1))
    keyword = (body.get("keyword") or "giveaway").strip()
    duration = (body.get("duration") or "5 min").strip()

    loop = asyncio.get_event_loop()
    task = loop.create_task(run_giveaway(product_name, winners, keyword, duration))
    _gmod._giveaway_task = task

    return {"ok": True, "message": "Giveaway started."}


@router.get("/tiktok/streamer/giveaway/status")
def tiktok_giveaway_status(request: Request):
    if denial := _require_live_stream(request):
        return denial

    from ..tiktok_giveaway import get_giveaway_state
    return get_giveaway_state().to_dict()


@router.post("/tiktok/streamer/giveaway/cancel")
def tiktok_giveaway_cancel(request: Request):
    if denial := require_role_response(request, "admin"):
        return denial

    from ..tiktok_giveaway import cancel_giveaway
    cancelled = cancel_giveaway()
    return {"ok": cancelled, "message": "Cancelled." if cancelled else "Nothing to cancel."}


@router.get("/tiktok/streamer/giveaway/health")
async def tiktok_giveaway_health(request: Request):
    if denial := require_role_response(request, "admin"):
        return denial

    from ..tiktok_giveaway import check_session_health
    return await check_session_health()
