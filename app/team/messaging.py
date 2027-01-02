"""Participant-only Team conversations, separate from announcements and Agent history."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from secrets import token_hex
from uuid import UUID

from fastapi import HTTPException
from pydantic import BaseModel, ConfigDict
from pydantic import Field as Input
from sqlalchemy import UniqueConstraint, func, update
from sqlalchemy.exc import IntegrityError
from sqlmodel import Field, SQLModel, select

from ..auth import has_permission
from ..config import get_settings
from ..models import User, utcnow
from .pii import decrypt_pii, encrypt_pii

ROLES = ("employee", "manager", "admin")
PAGE = 50


class Conversation(SQLModel, table=True):
    __tablename__ = "team_mobile_conversation"
    id: str = Field(default_factory=lambda: token_hex(16), primary_key=True)
    # Zero is the real team. Each test team belongs to its own pilot owner.
    space: int = Field(index=True)
    pair: str | None = Field(default=None, unique=True)
    title: bytes | None = None
    latest: int = Field(default=0, index=True)


class Participant(SQLModel, table=True):
    __tablename__ = "team_mobile_participant"
    room: str = Field(primary_key=True, foreign_key="team_mobile_conversation.id")
    uid: int = Field(primary_key=True, index=True)
    seen: int = 0


class Message(SQLModel, table=True):
    __tablename__ = "team_mobile_message"
    __table_args__ = (UniqueConstraint("space", "sender", "nonce"),)
    id: int | None = Field(default=None, primary_key=True)
    space: int = Field(index=True)
    room: str = Field(index=True, foreign_key="team_mobile_conversation.id")
    sender: int
    nonce: str
    text: bytes
    sent: datetime = Field(default_factory=utcnow)


class Send(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    nonce: UUID
    room: str | None = Input(default=None, pattern="^[a-f0-9]{32}$")
    people: list[int] = Input(default_factory=list, max_length=49)
    title: str = Input(default="", max_length=80)
    text: str = Input(min_length=1, max_length=4000)


class Seen(BaseModel):
    through: int = Input(gt=0)


def allowed(session, user, cache=None):
    return bool(
        get_settings().team_mobile_messages
        and user
        and user.is_active
        and user.role in ROLES
        and get_settings().mobile_allowed_for(user.id)
        and has_permission(session, user, "page.dashboard", cache=cache)
        and has_permission(session, user, "page.announcements", cache=cache)
    )


def unread(session, space, uid):
    return session.exec(
        select(func.count(Message.id))
        .select_from(Message)
        .join(Participant, Participant.room == Message.room)
        .where(
            Message.space == space,
            Participant.uid == uid,
            Message.sender != uid,
            Message.id > Participant.seen,
        )
    ).one()


def enabled(session, user):
    if not get_settings().team_mobile_messages:
        raise HTTPException(404)
    if not allowed(session, user):
        raise HTTPException(403)
    return Chat(session, user.id)


class Chat:
    def __init__(self, session, uid, space=0, pilot=None):
        self.s, self.uid, self.space = session, uid, space
        self.pilot = pilot

    @classmethod
    def sandbox(cls, account):
        if not get_settings().team_mobile_messages:
            raise HTTPException(404)
        if not account.allowed("page.announcements"):
            raise HTTPException(403)
        return cls(
            account.session,
            account.actor.id,
            account.accounts[account.role].owner_id,
            account,
        )

    def directory(self):
        if self.pilot:
            from .mobile_pilot import IDS

            return {
                uid: self.pilot.accounts[role].username
                for role, uid in IDS.items()
                if has_permission(
                    self.s, User(id=uid, role=role, is_active=True), "page.dashboard"
                )
                and has_permission(
                    self.s,
                    User(id=uid, role=role, is_active=True),
                    "page.announcements",
                )
            }
        cache = {}
        return {
            u.id: u.display_name or u.username
            for u in self.s.exec(
                select(User).where(User.is_active == True, User.role.in_(ROLES))
            ).all()
            if allowed(self.s, u, cache)
        }

    def access(self, key, *, lock=False):
        stmt = (
            select(Conversation)
            .join(Participant, Participant.room == Conversation.id)
            .where(
                Conversation.id == key,
                Conversation.space == self.space,
                Participant.uid == self.uid,
            )
        )
        if lock:
            stmt = stmt.with_for_update()
        room = self.s.exec(stmt).first()
        if not room:
            raise HTTPException(404, "Conversation unavailable.")
        return room

    def members(self, key):
        return set(self.s.exec(select(Participant.uid).where(Participant.room == key)))

    def summary(self, room, names, people):
        other = next(iter(people - {self.uid}), None)
        title = (
            decrypt_pii(room.title)
            if room.title
            else names.get(other, "Former teammate")
        )
        return {
            "room": room.id,
            "title": title,
            "group": room.pair is None,
            "latest": room.latest,
            "people": sorted(people),
            "writable": bool((people - {self.uid}) & names.keys()),
        }

    def index(self):
        names = self.directory()
        rooms = self.s.exec(
            select(Conversation)
            .join(Participant, Participant.room == Conversation.id)
            .where(Participant.uid == self.uid, Conversation.space == self.space)
            .order_by(Conversation.latest.desc())
        ).all()
        rows = []
        if rooms:
            from collections import defaultdict

            people = defaultdict(set)
            keys = [r.id for r in rooms]
            for key, uid in self.s.exec(
                select(Participant.room, Participant.uid).where(
                    Participant.room.in_(keys)
                )
            ):
                people[key].add(uid)
            counts = dict(
                self.s.exec(
                    select(Message.room, func.count(Message.id))
                    .join(Participant, Participant.room == Message.room)
                    .where(
                        Message.space == self.space,
                        Participant.uid == self.uid,
                        Message.sender != self.uid,
                        Message.id > Participant.seen,
                    )
                    .group_by(Message.room)
                ).all()
            )
            latest = {
                m.id: m
                for m in self.s.exec(
                    select(Message).where(
                        Message.id.in_([r.latest for r in rooms]),
                        Message.space == self.space,
                    )
                )
            }
            for r in rooms:
                last = latest.get(r.latest)
                if not last or last.room != r.id:
                    continue
                rows.append(
                    {
                        **self.summary(r, names, people[r.id]),
                        "unread": counts.get(r.id, 0),
                        "preview": (decrypt_pii(last.text) or "")[:110],
                        "sent": last.sent.replace(tzinfo=UTC),
                    }
                )
        return {
            "ok": True,
            "rows": rows,
            "people": [
                {"id": uid, "name": name}
                for uid, name in sorted(names.items(), key=lambda kv: kv[1].casefold())
                if uid != self.uid
            ],
            "unread": sum(row["unread"] for row in rows),
        }

    def history(self, key, before=None):
        room = self.access(key)
        names = self.directory()
        people = self.members(key)
        query = select(Message).where(Message.room == key, Message.space == self.space)
        if before:
            query = query.where(Message.id < before)
        found = self.s.exec(query.order_by(Message.id.desc()).limit(PAGE + 1)).all()
        return {
            "ok": True,
            **self.summary(room, names, people),
            "members": sorted(names.get(p, "Former teammate") for p in people),
            "older": len(found) > PAGE,
            "items": [
                {
                    "id": m.id,
                    "name": names.get(m.sender, "Former teammate"),
                    "mine": m.sender == self.uid,
                    "text": decrypt_pii(m.text),
                    "sent": m.sent.replace(tzinfo=UTC),
                }
                for m in reversed(found[:PAGE])
            ],
        }

    def seen(self, key, through):
        self.access(key)
        item = self.s.get(Message, through)
        if not item or item.room != key or item.space != self.space:
            raise HTTPException(404)
        self.s.exec(
            update(Participant)
            .where(
                Participant.room == key,
                Participant.uid == self.uid,
                Participant.seen < through,
            )
            .values(seen=through)
        )
        count = unread(self.s, self.space, self.uid)
        self.s.commit()
        return {"ok": True, "unread": count}

    def leave(self, key):
        room = self.access(key, lock=True)
        if room.pair:
            raise HTTPException(409, "Only group chats can be left.")
        self.s.delete(self.s.get(Participant, (key, self.uid)))
        self.s.commit()
        return {"ok": True}

    def target(self, form, names):
        if form.room:
            if form.people or form.title:
                raise HTTPException(422, "Choose an existing chat or start a new one.")
            room = self.access(form.room, lock=True)
            return room, self.members(room.id)
        people = set(form.people)
        if (
            not people
            or len(form.people) != len(people)
            or self.uid in people
            or not people <= names.keys()
        ):
            raise HTTPException(422, "Choose active teammates.")
        group = len(people) > 1
        if bool(form.title) != group:
            raise HTTPException(
                422, "Give the group a name and choose at least two teammates."
            )
        people.add(self.uid)
        pair = None
        if not group:
            pair = f"{self.space}:{min(people)}:{max(people)}"
            prior = self.s.exec(
                select(Conversation).where(Conversation.pair == pair).with_for_update()
            ).first()
            if prior:
                return self.access(prior.id), self.members(prior.id)
        room = Conversation(
            space=self.space,
            pair=pair,
            title=encrypt_pii(form.title) if group else None,
        )
        self.s.add(room)
        self.s.flush()
        self.s.add_all([Participant(room=room.id, uid=uid) for uid in people])
        return room, people

    def send(self, form):
        for attempt in range(2):
            try:
                return self._send(form)
            except IntegrityError:
                self.s.rollback()
                if attempt:
                    raise HTTPException(
                        409, "The conversation changed. Refresh and try again."
                    )

    def _send(self, form):
        nonce = str(form.nonce)
        prior = self.s.exec(
            select(Message).where(
                Message.space == self.space,
                Message.sender == self.uid,
                Message.nonce == nonce,
            )
        ).first()
        if prior:
            room = self.access(prior.room)
            if (
                form.room
                and form.room != room.id
                or not form.room
                and (
                    set(form.people) != (self.members(room.id) - {self.uid})
                    or form.title != (decrypt_pii(room.title) or "")
                )
                or decrypt_pii(prior.text) != form.text
            ):
                raise HTTPException(
                    409, "This send was already used. Reopen the conversation."
                )
            return {"ok": True, "room": room.id, "id": prior.id}
        recent = self.s.exec(
            select(func.count(Message.id)).where(
                Message.space == self.space,
                Message.sender == self.uid,
                Message.sent >= utcnow() - timedelta(minutes=1),
            )
        ).one()
        if recent >= 60:
            raise HTTPException(429, "Wait a minute before sending more messages.")
        names = self.directory()
        room, people = self.target(form, names)
        targets = (people - {self.uid}) & names.keys()
        if not targets:
            raise HTTPException(409, "No active recipients.")
        msg = Message(
            room=room.id,
            space=self.space,
            sender=self.uid,
            nonce=nonce,
            text=encrypt_pii(form.text),
        )
        self.s.add(msg)
        self.s.flush()
        room.latest = msg.id
        self.s.add(room)
        if not self.space and get_settings().team_mobile_push:
            from .mobile_alerts import enqueue

            for uid in targets:
                enqueue(
                    self.s,
                    uid,
                    "team_message",
                    "/team/inbox",
                    guard=f"{room.id}:{msg.id}",
                )
        result = {"ok": True, "room": room.id, "id": msg.id}
        self.s.commit()
        return result


def relevant(session, user, guard):
    if not allowed(session, user):
        return False
    key, _, raw = guard.partition(":")
    if not raw.isdigit():
        return False
    member = session.get(Participant, (key, user.id))
    message = session.get(Message, int(raw))
    return bool(
        member
        and message
        and message.room == key
        and message.space == 0
        and message.sender != user.id
        and member.seen < message.id
    )
