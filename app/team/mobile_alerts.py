"""Transactional notification outbox. No messaging without explicit server flags."""

from __future__ import annotations

import asyncio
import logging
from datetime import UTC, timedelta
from urllib.parse import urlsplit

from sqlalchemy import update
from sqlalchemy.exc import IntegrityError
from sqlmodel import select

from ..auth import has_permission
from ..config import get_settings
from ..db import managed_session
from ..models import EmployeeProfile, User, utcnow
from .clockify import ClockifyClient, clockify_is_configured, parse_clockify_datetime
from .mobile import (
    PILOT_ALERTS,
    Delivery,
    Device,
    Push,
    PushProblem,
    Recipient,
    Reminder,
    active_device,
    digest,
    eligible,
    shifts,
)

log = logging.getLogger(__name__)


def screen(path):
    return {
        "/team/schedule": "schedule",
        "/team/hours": "hours",
        "/team/requests": "requests",
        "/team/mobile/v1/shipments": "shipments",
    }.get(urlsplit(path).path, "inbox")


def enqueue(session, uid, kind, link, *, guard="", expires=None):
    if not get_settings().mobile_allowed_for(uid):
        return
    now = utcnow()
    for device in session.exec(
        select(Device).where(Device.user_id == uid, Device.enabled == True, Device.expires > now)
    ).all():
        session.add(
            Push(
                device_id=device.id,
                user_id=uid,
                kind=kind,
                guard=guard,
                due=now,
                screen=screen(link),
                expires=expires.astimezone(UTC) if expires else now + timedelta(hours=4),
            )
        )


def schedule_change(session, uid, actor_id=None):
    if not get_settings().mobile_allowed_for(uid):
        return
    from .team_notifications import notify_employee

    notify_employee(
        session,
        user_id=uid,
        actor_user_id=actor_id,
        kind="schedule_change",
        title="Your schedule changed",
        body="Check your updated shifts.",
        link_path="/team/schedule",
        send_text=False,
    )


def confirmed_running(session, uid, shift, now):
    from ..routers.team_admin_clockify import _clockify_entry_is_break

    profile = session.get(EmployeeProfile, uid)
    if not profile or not profile.clockify_user_id or not clockify_is_configured(get_settings()):
        return False
    start = shift["at"].astimezone(UTC) - timedelta(hours=1)
    rows = ClockifyClient.from_settings().get_user_time_entries(
        profile.clockify_user_id, start_utc=start, end_utc=now.astimezone(UTC)
    )
    running = []
    for row in rows:
        interval = row.get("timeInterval") or {}
        at = parse_clockify_datetime(interval.get("start"))
        if at and "end" in interval and interval["end"] is None:
            running.append((at, row))
    return (
        len(running) == 1
        and start <= running[0][0] < shift["until"]
        and not _clockify_entry_is_break(running[0][1])
    )


def valid_shift(session, uid, kind, key, now, roster=None):
    cfg = get_settings()
    if not cfg.team_mobile_reminders:
        return False
    if roster is None:
        roster = shifts(session, uid, now, days=2)
    shift = next((s for s in roster if s["key"] == key), None)
    if not shift:
        return False
    instant = now.timestamp()
    if kind == "upcoming":
        return 0 < shift["at"].timestamp() - instant <= cfg.team_mobile_shift_minutes * 60
    if kind != "clock_check":
        return False
    lag = instant - shift["until"].timestamp() - cfg.team_mobile_clock_grace * 60
    if not 0 <= lag < 1800:
        return False
    if any(s["key"] != key and s["at"] <= now and s["until"] > shift["until"] for s in roster):
        return False
    return confirmed_running(session, uid, shift, now)


def once(session, key, uid, kind, title, body, path, expires, guard):
    from .team_notifications import notify_employee

    try:
        with session.begin_nested():
            session.add(Reminder(key=key))
            session.flush()
    except IntegrityError:
        if session.get(Reminder, key):
            return
        raise
    notify_employee(
        session,
        user_id=uid,
        actor_user_id=None,
        kind=kind,
        title=title,
        body=body,
        link_path=path,
        send_text=False,
        push_guard=guard,
        push_expires=expires,
    )


def plan_for(session, user, now):
    if not eligible(session, user):
        return
    uid = user.id
    if 8 <= now.hour < 11:
        for delivery in session.exec(
            select(Delivery)
            .join(Recipient)
            .where(
                Recipient.user_id == uid,
                Delivery.day == now.date(),
                Delivery.status == "expected",
            )
        ).all():
            ref = f"{delivery.id}:{delivery.day}"
            once(
                session,
                digest(f"arrival:{uid}:{ref}"),
                uid,
                "arrival",
                "Delivery due today",
                delivery.title,
                "/team/mobile/v1/shipments",
                now + timedelta(hours=1),
                ref,
            )
    if not has_permission(session, user, "page.schedule"):
        return
    roster = shifts(session, uid, now, days=2)
    for row in roster:
        for kind in ("upcoming", "clock_check"):
            key = digest(kind + row["key"])
            if kind == "clock_check" and not has_permission(session, user, "page.hours"):
                continue
            if session.get(Reminder, key) or not valid_shift(session, uid, kind, row["key"], now, roster):
                continue
            if kind == "upcoming":
                title, body = (
                    "Upcoming shift",
                    f"{row['area']} starts at {row['start']} on {row['day']}.",
                )
                path, expiry = "/team/schedule", row["at"]
            else:
                title, body = (
                    "Still clocked in?",
                    "Your scheduled shift ended. Check Clockify on the shop iPad.",
                )
                path, expiry = "/team/hours", now + timedelta(minutes=10)
            once(session, key, uid, kind, title, body, path, expiry, row["key"])


def relevant(session, user, job, now):
    if not eligible(session, user):
        return False
    if job.kind in PILOT_ALERTS and get_settings().team_mobile_pilot_user_id != user.id:
        return False
    if job.kind == "pilot_message" and not get_settings().team_mobile_messages:
        return False
    if job.kind == "pilot_swap" and not get_settings().team_mobile_swaps:
        return False
    if job.screen == "schedule" and not has_permission(session, user, "page.schedule"):
        return False
    if job.screen == "hours" and not has_permission(session, user, "page.hours"):
        return False
    if (
        job.kind.startswith(("supply_", "timeoff_"))
        and job.kind.endswith(("_submitted", "_edited", "_cancelled"))
        and (
            user.role not in ("admin", "manager")
            or not has_permission(session, user, f"admin.{job.kind.split('_')[0]}.view")
        )
    ):
        return False
    if job.kind == "team_message":
        from .messaging import relevant as message_relevant
        return message_relevant(session, user, job.guard)
    if job.kind == "shift_swap":
        from .shift_swaps import relevant as swap_relevant
        return swap_relevant(session, user, job.guard)
    if job.kind == "arrival":
        delivery = session.get(Delivery, int(job.guard.split(":")[0]))
        return (
            delivery
            and delivery.status == "expected"
            and delivery.day == now.date()
            and session.get(Recipient, (delivery.id, user.id)) is not None
        )
    if job.kind in ("upcoming", "clock_check"):
        return valid_shift(session, user.id, job.kind, job.guard, now)
    return True


PROVIDER_ERRORS = {
    "apple_auth": "Apple rejected the server credentials. Contact an admin.",
    "apple_token": "Apple rejected this phone registration. Enable alerts again.",
    "apple_request": "Apple rejected this notification. Contact an admin.",
    "apple_busy": "Apple temporarily limited delivery. Try again later.",
    "apple_outage": "Apple delivery is unavailable. Try again in 15 minutes.",
    "retry": "Could not reach the notification service.",
}


def delivery_failure(session, row, now, code):
    pilot = row.kind in PILOT_ALERTS
    if pilot or code == "apple_token":
        session.merge(PushProblem(push_id=row.id, reason=PROVIDER_ERRORS[code]))
    delay = 30 * 2 ** min(row.attempts, 4)
    if pilot:
        delay = 30 if row.attempts == 1 else 60
    if code == "apple_outage":
        delay = max(900, delay)
    if code == "apple_busy":
        delay = max(60, delay)
    retry_at = now + timedelta(seconds=delay)
    if (
        code in ("apple_request", "apple_auth", "apple_token")
        or row.attempts >= (3 if pilot else 4)
        or retry_at + timedelta(seconds=45) >= row.expires.replace(tzinfo=UTC)
    ):
        row.state = "failed"
    else:
        row.due = retry_at


def dispatch(session, job_id, now, sender):
    cfg = get_settings()
    if not cfg.team_mobile_enabled or not cfg.team_mobile_push:
        return
    local_now = now
    now = now.astimezone(UTC)
    # Atomically lease a row. After a crash it becomes eligible again at the lease deadline.
    leased = session.exec(
        update(Push)
        .execution_options(synchronize_session=False)
        .where(Push.id == job_id, Push.state == "pending", Push.due <= now)
        .values(due=now + timedelta(minutes=2), attempts=Push.attempts + 1)
    )
    session.commit()
    if leased.rowcount != 1:
        return
    row = session.get(Push, job_id)
    actor = session.get(User, row.user_id)
    try:
        device = active_device(session, actor, row.device_id, now) if actor and actor.is_active else None
        if row.expires.replace(tzinfo=UTC) <= now:
            row.state = "skipped"
            if row.kind in PILOT_ALERTS:
                row.state = "failed" if session.get(PushProblem, row.id) else "expired"
        elif not device or not relevant(session, actor, row, local_now):
            row.state = "skipped"
        else:
            outcome = sender(device, row)
            if outcome == "retire":
                device.enabled, device.encrypted = False, b""
                session.add(device)
                row.state = "retired"
            elif outcome == "accepted":
                row.state = "accepted"
            else:
                code = outcome if outcome in PROVIDER_ERRORS else "retry"
                if code == "apple_token":
                    device.enabled, device.encrypted = False, b""
                    session.add(device)
                log.warning("Team push job %d attempt %d failed (%s)", job_id, row.attempts, code)
                delivery_failure(session, row, now, code)
    except Exception as exc:  # noqa: BLE001 - isolate delivery failures and redact provider details
        # Provider exceptions may include device URLs. Never log them.
        log.warning(
            "Team push job %d attempt %d failed (%s)",
            job_id,
            row.attempts,
            type(exc).__name__,
        )
        delivery_failure(session, row, now, "retry")
    session.add(row)
    session.commit()


def tick(messages_only=False):
    from ..routers.team import _portal_now
    from .mobile_transport import send

    cfg = get_settings()
    if not (cfg.employee_portal_enabled and cfg.team_mobile_enabled):
        return
    if cfg.team_mobile_reminders and not messages_only:
        with managed_session() as session:
            ids = session.exec(select(User.id).where(User.is_active == True)).all()
        for uid in ids:
            if not cfg.mobile_allowed_for(uid):
                continue
            try:
                with managed_session() as session:
                    plan_for(session, session.get(User, uid), _portal_now())
                    session.commit()
            except Exception as exc:  # noqa: BLE001 - isolate delivery failures and redact provider details
                log.warning(
                    "Team reminder check failed for user %d (%s)",
                    uid,
                    type(exc).__name__,
                )
    if cfg.team_mobile_push:
        with managed_session() as session:
            ids = session.exec(
                select(Push.id)
                .where(Push.state == "pending", Push.due <= utcnow(), Push.kind.in_(("team_message", "pilot_message", "pilot_swap")) if messages_only else True)
                .order_by(Push.due)
                .limit(100)
            ).all()
        for job_id in ids:
            with managed_session() as session:
                dispatch(session, job_id, _portal_now(), send)


async def mobile_loop(stop):
    loop = asyncio.get_running_loop()
    full_check = 0
    while not stop.is_set():
        settings = get_settings()
        quick = settings.team_mobile_messages and settings.team_mobile_push
        messages_only = quick and loop.time() < full_check
        try:
            if not messages_only:
                full_check = loop.time() + 45
            await asyncio.to_thread(tick, messages_only)
        except Exception as exc:  # noqa: BLE001 - isolate delivery failures and redact provider details
            log.error("Mobile alert worker failed (%s)", type(exc).__name__)
        try:
            await asyncio.wait_for(stop.wait(), timeout=3 if quick else 45)
        except TimeoutError:
            pass
