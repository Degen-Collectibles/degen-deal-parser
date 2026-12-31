"""Mobile-only tables and queries. Imported when the Team mobile feature is enabled."""

from __future__ import annotations

import hashlib
import secrets
from datetime import UTC, date, datetime, time, timedelta

from sqlmodel import Field, Session, SQLModel, select

from ..auth import has_permission
from ..config import get_settings
from ..models import (
    ShiftEntry,
    StoreClosure,
    Streamer,
    StreamSchedule,
    TimeOffRequest,
    utcnow,
)
from .shift_labels import parse_shift_ranges


class Delivery(SQLModel, table=True):
    __tablename__ = "team_delivery"
    id: int | None = Field(default=None, primary_key=True)
    title: str
    day: date = Field(index=True)
    detail: str = ""
    status: str = "expected"
    version: int = 1
    created_by: int = Field(index=True)


class Recipient(SQLModel, table=True):
    __tablename__ = "team_delivery_recipient"
    delivery_id: int = Field(primary_key=True, foreign_key="team_delivery.id")
    user_id: int = Field(primary_key=True, index=True)


class Device(SQLModel, table=True):
    __tablename__ = "team_mobile_device"
    id: str = Field(default_factory=lambda: secrets.token_hex(16), primary_key=True)
    user_id: int = Field(index=True)
    platform: str
    token_hash: str = Field(unique=True)
    encrypted: bytes
    epoch: str
    expires: datetime
    enabled: bool = True


class Reminder(SQLModel, table=True):
    __tablename__ = "team_mobile_reminder"
    key: str = Field(primary_key=True)
    created_at: datetime = Field(default_factory=utcnow, index=True)


PILOT_ALERTS = {
    "pilot_upcoming": ("Upcoming shift", "schedule"),
    "pilot_change": ("Shift changed", "schedule"),
    "pilot_clock": ("Clock-out reminder", "hours"),
    "pilot_shipment": ("Incoming shipment", "shipments"),
}


class Push(SQLModel, table=True):
    __tablename__ = "team_mobile_push"
    id: int | None = Field(default=None, primary_key=True)
    device_id: str = Field(index=True)
    user_id: int
    kind: str
    screen: str
    state: str = Field(default="pending", index=True)
    attempts: int = 0
    queued: datetime = Field(default_factory=utcnow)
    due: datetime = Field(default_factory=utcnow, index=True)
    expires: datetime
    guard: str = ""


def digest(text):
    return hashlib.sha256(text.encode()).hexdigest()


def account_epoch(user):
    return digest(f"{user.id}|{user.role}|{user.session_invalidated_at}|{user.password_changed_at}")


def eligible(session, user):
    if not user or not user.is_active or not get_settings().mobile_allowed_for(user.id):
        return False
    return has_permission(session, user, "page.dashboard") and has_permission(
        session, user, "page.announcements"
    )


def receiving_lead(session, user):
    return (
        user.role in ("admin", "manager")
        and eligible(session, user)
        and has_permission(session, user, "admin.supply.approve")
    )


def active_device(session, user, key, now):
    if not key:
        return None
    row = session.get(Device, key)
    if (
        row
        and row.enabled
        and row.user_id == user.id
        and row.epoch == account_epoch(user)
        and row.expires.replace(tzinfo=UTC) > now
    ):
        return row
    return None


def local_instant(day, minute, tz):
    # Decline ambiguous / nonexistent times rather than firing at an arbitrary offset.
    local = datetime.combine(day, time.min, tzinfo=tz) + timedelta(minutes=minute)
    if local.replace(fold=0).utcoffset() != local.replace(fold=1).utcoffset():
        return None
    return local


def shifts(session: Session, uid: int, now: datetime, days=21):
    today = now.date()
    first = today - timedelta(days=max(1, today.weekday()))
    last = today + timedelta(days=days)
    closed = set(
        session.exec(
            select(StoreClosure.day_date).where(StoreClosure.day_date >= first, StoreClosure.day_date <= last)
        )
    )
    leave = session.exec(
        select(TimeOffRequest).where(
            TimeOffRequest.submitted_by_user_id == uid,
            TimeOffRequest.status == "approved",
            TimeOffRequest.start_date <= last,
            TimeOffRequest.end_date >= first,
        )
    ).all()
    result = {}

    def add(day, start, end, area):
        at = local_instant(day, start, now.tzinfo)
        until = local_instant(day, end, now.tzinfo)
        if not at or not until or until <= at or end - start > 1440:
            return
        if any(r.start_date <= (until - timedelta(seconds=1)).date() and r.end_date >= day for r in leave):
            return
        key = f"{uid}-{at.isoformat()}-{until.isoformat()}-{area}"
        result[key] = {
            "day": day.isoformat(),
            "start": at.strftime("%H:%M"),
            "end": until.strftime("%H:%M"),
            "at": at,
            "until": until,
            "area": area,
            "key": digest(key),
        }

    rows = session.exec(
        select(ShiftEntry).where(
            ShiftEntry.user_id == uid,
            ShiftEntry.shift_date >= first,
            ShiftEntry.shift_date <= last,
            ShiftEntry.kind.in_(("work", "show", "stream")),
        )
    )
    for row in rows:
        if row.calendar_kind == "storefront" and row.shift_date in closed:
            continue
        for start, end in parse_shift_ranges(row.label):
            add(row.shift_date, start, end, row.calendar_kind.capitalize())

    streams = session.exec(
        select(StreamSchedule)
        .join(Streamer, StreamSchedule.streamer_id == Streamer.id)
        .where(
            Streamer.user_id == uid,
            Streamer.is_active == True,
            StreamSchedule.date >= first.isoformat(),
            StreamSchedule.date <= last.isoformat(),
        )
    )
    for row in streams:
        try:
            day = date.fromisoformat(row.date)
            st, et = (
                time.fromisoformat(row.start_time),
                time.fromisoformat(row.end_time),
            )
        except ValueError:
            continue
        if et == st:
            continue
        add(
            day,
            st.hour * 60 + st.minute,
            et.hour * 60 + et.minute + (1440 if et < st else 0),
            "Stream",
        )
    return sorted(result.values(), key=lambda row: row["at"])
