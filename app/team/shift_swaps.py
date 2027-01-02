"""Exchanges of published Team shifts. The schedule stays authoritative throughout."""

from __future__ import annotations

from collections import defaultdict
from datetime import date, datetime, time, timedelta
from typing import Literal

from fastapi import HTTPException
from pydantic import BaseModel
from pydantic import Field as Input
from sqlalchemy import or_, update
from sqlmodel import Field, SQLModel, select

from ..auth import has_permission
from ..config import get_settings
from ..models import (
    SCHEDULE_CALENDARS,
    ShiftEntry,
    StoreClosure,
    Streamer,
    StreamSchedule,
    TimeOffRequest,
    User,
    utcnow,
)
from .mobile import digest, local_instant
from .shift_labels import parse_shift_ranges
from .team_notifications import notify_employee

OPEN = ("offered", "accepted")
DAY = timedelta(days=1)


class ShiftSwap(SQLModel, table=True):
    # Shift IDs are snapshots, not foreign keys. A manager can replace a cell.
    __tablename__ = "team_shift_swap"
    id: int | None = Field(default=None, primary_key=True)
    sender: int = Field(index=True)
    recipient: int = Field(index=True)
    offered: int = Field(index=True)
    wanted: int = Field(index=True)
    offered_version: str
    wanted_version: str
    offered_day: date
    wanted_day: date
    offered_time: str
    wanted_time: str
    department: str
    state: str = Field(default="offered", index=True)
    created_at: datetime = Field(default_factory=utcnow)
    accepted_at: datetime | None = None
    resolved_at: datetime | None = None
    resolved_by: int | None = None


class Proposal(BaseModel):
    offered: int = Input(gt=0)
    wanted: int = Input(gt=0)
    offered_version: str = Input(pattern="^[0-9a-f]{64}$")
    wanted_version: str = Input(pattern="^[0-9a-f]{64}$")


class Decision(BaseModel):
    action: Literal["accept", "decline", "cancel", "approve", "reject"]


def can_see(session, user, cache=None):
    return (
        user
        and user.is_active
        and get_settings().mobile_allowed_for(user.id)
        and has_permission(session, user, "page.dashboard", cache=cache)
        and has_permission(session, user, "page.schedule", cache=cache)
    )


def can_review(session, user, cache=None):
    return (
        user.role in ("manager", "admin")
        and can_see(session, user, cache)
        and has_permission(session, user, "admin.schedule.view", cache=cache)
        and has_permission(session, user, "admin.schedule.edit", cache=cache)
    )


def version(row):
    return digest(
        repr(
            (
                row.id,
                row.user_id,
                row.shift_date,
                row.calendar_kind,
                row.label,
                row.kind,
                row.notes,
                row.created_at,
                row.updated_at,
                row.sort_order,
            )
        )
    )


def interval(day, minutes, zone):
    start, end = (local_instant(day, n, zone) for n in minutes)
    if start and end and start < end <= start + DAY:
        return start, end


def slot(start, end):
    suffix = " (+1)" if end.date() != start.date() else ""
    return f"{start:%H:%M}–{end:%H:%M}{suffix}"


class Roster:
    """One bounded read including one day on either side for overnight conflicts."""

    def __init__(self, session, actor, now):
        self.session, self.now, self.actor = session, now, actor
        self.first = now.date() - now.weekday() * DAY
        self.last = self.first + 27 * DAY
        first, last = self.first - DAY, self.last + DAY
        self.people = {
            u.id: u for u in session.exec(select(User).where(User.is_active == True))
        }
        cache = {}
        self.leads = {
            u.id for u in self.people.values() if can_review(session, u, cache)
        }
        self.participants = {
            u.id
            for u in self.people.values()
            if u.is_schedulable
            and u.staff_kind != "stream"
            and can_see(session, u, cache)
        }
        self.contacts = set()
        if get_settings().team_mobile_messages:
            from .messaging import allowed
            if allowed(session, actor, cache):
                self.contacts = {u.id for u in self.people.values() if u.id != actor.id and allowed(session, u, cache)}
        self.closed = set(
            session.exec(
                select(StoreClosure.day_date).where(
                    StoreClosure.day_date.between(first, last)
                )
            )
        )
        self.leave = defaultdict(set)
        self.blocked = defaultdict(set)
        self.busy = defaultdict(list)
        self.visible = []
        self.entries = {}
        self.times = {}
        self.reserved = set()
        for leave in session.exec(
            select(TimeOffRequest).where(
                TimeOffRequest.status.in_(("approved", "submitted")),
                TimeOffRequest.start_date <= last,
                TimeOffRequest.end_date >= first,
            )
        ):
            user = leave.submitted_by_user_id
            day = max(first, leave.start_date)
            while day <= min(last, leave.end_date):
                self.blocked[user].add(day)
                if leave.status == "approved":
                    self.leave[user].add(day)
                day += DAY
        for row in session.exec(
            select(ShiftEntry).where(ShiftEntry.shift_date.between(first, last))
        ):
            uid, d, area = row.user_id, row.shift_date, row.calendar_kind
            if uid not in self.people or row.kind == "blank":
                continue
            if row.kind in ("off", "request", "if_needed", "all_day"):
                self.blocked[uid].add(d)
                continue
            if area == "storefront" and d in self.closed:
                continue
            spans = parse_shift_ranges(row.label)
            if not spans or any(c in row.label for c in "/,&") and len(spans) < 2:
                self.blocked[uid].update([d, d + DAY])
                spans = []
            if (
                row.kind not in ("work", "show", "stream")
                or area not in SCHEDULE_CALENDARS
            ):
                self.blocked[uid].add(d)
                continue
            single = row.kind == "work" and len(spans) == 1 and uid in self.participants
            label = "Stream" if row.kind == "stream" else area.title()
            for span in spans or [None]:
                self.add(uid, d, label, span, row if single else None)
        streams = session.exec(
            select(Streamer.user_id, StreamSchedule)
            .join(Streamer, Streamer.id == StreamSchedule.streamer_id)
            .where(
                Streamer.is_active == True,
                StreamSchedule.date.between(first.isoformat(), last.isoformat()),
            )
        )
        for uid, stream in streams:
            if uid not in self.people:
                continue
            try:
                d = date.fromisoformat(stream.date)
            except ValueError:
                continue
            try:
                start, end = (
                    time.fromisoformat(t) for t in (stream.start_time, stream.end_time)
                )
                a, b = (t.hour * 60 + t.minute for t in (start, end))
                span = (a, b + 1440 if b < a else b)
            except (ValueError, TypeError):
                span = None
            self.add(uid, d, "Stream", span)
        self.pending = session.exec(
            select(ShiftSwap)
            .where(
                ShiftSwap.state.in_(OPEN),
                ShiftSwap.offered_day >= first,
                ShiftSwap.wanted_day >= first,
            )
            .order_by(ShiftSwap.id)
        ).all()
        for swap in self.pending:
            if self.current(swap):
                self.reserved.update([swap.offered, swap.wanted])

    def name(self, uid):
        user = self.people.get(uid)
        return (user.display_name or user.username) if user else "Former teammate"

    def add(self, uid, d, area, span, row=None):
        bounds = interval(d, span, self.now.tzinfo) if span else None
        dates = {d}
        if bounds:
            dates.add((bounds[1] - timedelta(seconds=1)).date())
            self.busy[uid].append((*bounds, row.id if row else None))
        else:
            self.blocked[uid].update([d, d + DAY])
        if not self.first <= d <= self.last or self.leave[uid] & dates:
            return
        item = {
            "day": d,
            "name": self.name(uid),
            "mine": uid == self.actor.id,
            "area": area,
            "time": slot(*bounds) if bounds else "Confirm time",
        }
        if uid in self.contacts:
            item["contact"] = uid
        if row and bounds and bounds[0] > self.now:
            self.entries[row.id] = row
            self.times[row.id] = bounds
            item.update(id=row.id, version=version(row))
        self.visible.append(item)

    def fits(self, owner, incoming, outgoing):
        start, end = self.times[incoming]
        dates = {start.date(), (end - timedelta(seconds=1)).date()}
        if self.blocked[owner] & dates:
            return False
        return not any(
            other != outgoing and start < finish and begin < end
            for begin, finish, other in self.busy[owner]
        )

    def possible(self, a, b):
        x, y = self.entries.get(a), self.entries.get(b)
        return bool(
            x
            and y
            and x.user_id != y.user_id
            and x.calendar_kind == y.calendar_kind
            and self.leads - {x.user_id, y.user_id}
            and self.fits(x.user_id, b, a)
            and self.fits(y.user_id, a, b)
            and self.fits(x.user_id, a, a)
            and self.fits(y.user_id, b, b)
        )

    def current(self, request):
        x, y = self.entries.get(request.offered), self.entries.get(request.wanted)
        return bool(
            x
            and y
            and version(x) == request.offered_version
            and version(y) == request.wanted_version
            and self.possible(x.id, y.id)
        )

    def view(self):
        mine = [
            key
            for key, row in self.entries.items()
            if row.user_id == self.actor.id and key not in self.reserved
        ]
        for item in self.visible:
            key = item.get("id")
            if key in self.reserved:
                item.pop("id")
                item.pop("version")
                if item["mine"]:
                    item["pending"] = True
            elif key and not item["mine"]:
                item["offers"] = [k for k in mine if self.possible(k, key)]
        uid = self.actor.id
        history = self.session.exec(
            select(ShiftSwap)
            .where(
                ~ShiftSwap.state.in_(OPEN),
                or_(
                    ShiftSwap.sender == uid,
                    ShiftSwap.recipient == uid,
                    ShiftSwap.resolved_by == uid,
                ),
            )
            .order_by(ShiftSwap.resolved_at.desc())
            .limit(20)
        ).all()
        requests = []
        for swap in [*reversed(self.pending), *history]:
            participant = uid in (swap.sender, swap.recipient)
            if not participant and not (
                uid in self.leads
                and (swap.state == "accepted" or swap.resolved_by == uid)
            ):
                continue
            status = swap.state
            if status in OPEN and not self.current(swap):
                status = "expired"
            requests.append(
                {
                    "id": swap.id,
                    "state": status,
                    "area": swap.department.title(),
                    "sender": self.name(swap.sender),
                    "recipient": self.name(swap.recipient),
                    "offeredDay": swap.offered_day,
                    "wantedDay": swap.wanted_day,
                    "offeredTime": swap.offered_time,
                    "wantedTime": swap.wanted_time,
                    "actions": actions(swap, uid, self.leads) if status in OPEN else [],
                }
            )
        return {
            "ok": True,
            "first": self.first,
            "last": self.last,
            "requests": requests,
            "rows": sorted(
                self.visible, key=lambda x: (x["day"], x["time"], x["name"])
            ),
        }


def actions(swap, uid, leads):
    if swap.state in OPEN:
        if swap.sender == uid:
            return ["cancel"]
        if swap.recipient == uid:
            return ["accept", "decline"] if swap.state == "offered" else ["decline"]
        if uid in leads and swap.state == "accepted":
            return ["approve", "reject"]
    return []


def lock_calendar(session):
    # Serialize the short check-and-write window with calendar editors.
    # SQLite needs a write before the first roster read. PostgreSQL also
    # protects against new overlapping rows inserted during final approval.
    if session.get_bind().dialect.name == "postgresql":
        from sqlalchemy import text

        tables = [
            cls.__tablename__
            for cls in (
                ShiftEntry,
                TimeOffRequest,
                StreamSchedule,
                StoreClosure,
                ShiftSwap,
            )
        ]
        session.execute(
            text("LOCK TABLE " + ", ".join(tables) + " IN SHARE ROW EXCLUSIVE MODE")
        )
    else:
        session.exec(
            update(ShiftSwap).where(ShiftSwap.id == -1).values(state="expired")
        )


def inform(session, swap, actor, targets, message):
    for uid in set(targets) - {actor.id}:
        notify_employee(
            session,
            user_id=uid,
            actor_user_id=actor.id,
            kind="shift_swap",
            title="Shift swap",
            body=message,
            link_path="/team/schedule",
            send_text=False,
            push_guard=f"{swap.id}:{swap.state}",
        )


def relevant(session, user, guard):
    if not get_settings().team_mobile_swaps:
        return False
    key, _, state = guard.partition(":")
    swap = session.get(ShiftSwap, int(key)) if key.isdigit() else None
    if not swap or swap.state != state:
        return False
    if user.id in (swap.sender, swap.recipient):
        return True
    return state == "accepted" and can_review(session, user)


def propose(session, actor, now, proposal):
    lock_calendar(session)
    board = Roster(session, actor, now)
    x, y = board.entries.get(proposal.offered), board.entries.get(proposal.wanted)
    if not (
        x
        and y
        and x.user_id == actor.id
        and version(x) == proposal.offered_version
        and version(y) == proposal.wanted_version
        and not board.reserved & {x.id, y.id}
        and board.possible(x.id, y.id)
    ):
        raise HTTPException(
            409, "These shifts are no longer available together. Refresh the schedule."
        )
    swap = ShiftSwap(
        sender=actor.id,
        recipient=y.user_id,
        **proposal.model_dump(),
        department=x.calendar_kind,
        offered_day=x.shift_date,
        wanted_day=y.shift_date,
        offered_time=slot(*board.times[x.id]),
        wanted_time=slot(*board.times[y.id]),
    )
    session.add(swap)
    session.flush()
    inform(
        session,
        swap,
        actor,
        [y.user_id],
        "You have a shift offer. Open Schedule → Swaps to review it.",
    )
    result = {"ok": True, "id": swap.id, "state": swap.state}
    session.commit()
    return result


def decide(session, actor, now, key, action):
    lock_calendar(session)
    swap = session.get(ShiftSwap, key)
    if not swap:
        raise HTTPException(404)
    board = Roster(session, actor, now)
    if action not in actions(swap, actor.id, board.leads):
        raise HTTPException(403, "This action is unavailable.")
    participants = {swap.sender, swap.recipient}
    targets = participants
    if not board.current(swap):
        state = "expired"
        message = "A shift swap is no longer available. Check your schedule."
    elif action == "accept":
        state = "accepted"
        swap.accepted_at = utcnow()
        targets = (board.leads - participants) | {swap.sender}
        message = "Both teammates agreed. The swap needs manager approval."
    elif action == "approve":
        state = "approved"
        left, right = board.entries[swap.offered], board.entries[swap.wanted]
        left.user_id, right.user_id = right.user_id, left.user_id
        left.updated_at = right.updated_at = utcnow()
        session.add_all([left, right])
        message = "Shift swap approved. Check your updated schedule."
    else:
        state = {"decline": "declined", "cancel": "cancelled", "reject": "rejected"}[
            action
        ]
        message = f"Shift swap {state}. Your schedule hasn’t changed."
    if state != "accepted":
        swap.resolved_by = actor.id
        swap.resolved_at = utcnow()
    swap.state = state
    session.add(swap)
    inform(session, swap, actor, targets, message)
    session.commit()
    if state == "expired":
        raise HTTPException(
            409,
            "The schedule changed or a shift is unavailable. Refresh and try again.",
        )
    return {"ok": True, "state": state}
