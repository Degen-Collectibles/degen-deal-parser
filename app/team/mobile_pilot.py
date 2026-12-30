"""Owner's three isolated phone test accounts. No Ops login, shared inbox or business records.

Each owner has a private test team. Only the website's role matrix and navigation are read
from Ops. Test changes stay in this table and never reach provider or notification hooks.
"""

from __future__ import annotations

import json
from datetime import timedelta
from typing import Literal

from fastapi import HTTPException
from sqlalchemy.exc import IntegrityError
from sqlmodel import Field, SQLModel, select

from ..auth import has_permission
from ..models import User
from .mobile_tools import directory

Role = Literal["employee", "manager", "admin"]
IDS = {"employee": -1, "manager": -2, "admin": -3}


class PilotAccount(SQLModel, table=True):
    __tablename__ = "team_mobile_pilot_account"
    owner_id: int = Field(primary_key=True)
    role: str = Field(primary_key=True)
    username: str
    state: str


def create_team(session, owner_id):
    if not session.get(PilotAccount, (owner_id, "employee")):
        for role in IDS:
            state = {"requests": [], "shipments": [], "inbox": []}
            session.add(
                PilotAccount(
                    owner_id=owner_id, role=role, username="ops-test-" + role, state=json.dumps(state)
                )
            )
        try:
            session.commit()
        except IntegrityError:
            session.rollback()
            if not session.get(PilotAccount, (owner_id, "employee")):
                raise
    return [{"role": role, "username": "ops-test-" + role} for role in IDS]


class TestTeam:
    def __init__(self, session, owner_id, role, now):
        self.session = session
        self.now = now
        self.accounts = {
            a.role: a
            for a in session.exec(
                select(PilotAccount)
                .where(PilotAccount.owner_id == owner_id)
                .order_by(PilotAccount.role)
                .with_for_update()
            ).all()
        }
        if set(self.accounts) != set(IDS):
            raise HTTPException(409, "Open Test accounts first.")
        self.states = {r: json.loads(a.state) for r, a in self.accounts.items()}
        self.role = role
        self.own = self.states[role]
        # Transient object solely for the existing matrix-based authorization functions.
        self.actor = User(id=IDS[role], username=self.accounts[role].username, is_active=True, role=role)
        self.cache = {}
        if not self.allowed("page.dashboard"):
            raise HTTPException(403)
        self.lead = role in {"manager", "admin"}
        self.receiving = (
            self.lead and self.allowed("admin.supply.approve") and self.allowed("page.announcements")
        )
        self.people = [{"id": i, "name": self.accounts[r].username} for r, i in IDS.items()]

    def allowed(self, key):
        return has_permission(self.session, self.actor, key, cache=self.cache)

    def save(self):
        for role, account in self.accounts.items():
            state = self.states[role]
            if len(state["requests"]) > 100 or len(state["shipments"]) > 100:
                raise HTTPException(409, "Test team is full. Contact the pilot administrator.")
            account.state = json.dumps(state)
            self.session.add(account)
        self.session.commit()
        return {"ok": True}

    def note(self, role, title, text, page):
        notes = self.states[role]["inbox"]
        notes.insert(
            0,
            {
                "key": str(int(notes[0]["key"]) + 1 if notes else 1),
                "kind": "test",
                "title": title,
                "snippet": text,
                "when_label": "Test team",
                "page": page,
                "unread": True,
            },
        )
        del notes[100:]

    def read(self, key=None):
        for note in self.own["inbox"]:
            if key is None or note["key"] == key:
                note["unread"] = False
        return self.save()

    def submitted(self, kind):
        return [
            (r, row)
            for r, s in self.states.items()
            for row in s["requests"]
            if row["kind"] == kind and row["status"] == "submitted"
        ]

    def dashboard(self, nav):
        names = {r["name"] for r in nav["nav_items"]}
        pages = ["home", "more"] + [p for p in ("schedule", "hours", "inbox") if p in names]
        actions = []
        queue = []
        requests = []
        if self.allowed("page.announcements"):
            pages.append("shipments")
        if self.receiving:
            actions.append("shipments")
        for name, kind, title, action in (
            ("time-off", "timeoff", "Time off", "action.timeoff.submit"),
            ("supply", "supply", "Supplies", "action.supply_request.submit"),
        ):
            if name in names:
                if "requests" not in pages:
                    pages.append("requests")
                if self.allowed(action):
                    actions.append(kind)
                requests.extend(x for x in self.own["requests"] if x["kind"] == kind)
            if self.lead and self.allowed("admin." + kind + ".view"):
                count = len(self.submitted(kind))
                if count:
                    queue.append({"kind": kind, "title": title, "detail": f"{count} pending"})
        deliveries = [
            d
            for s in self.states.values()
            for d in s["shipments"]
            if self.receiving or self.actor.id in d["people"]
        ]
        shifts = []
        for days in (1, 3, 4):
            at = (self.now + timedelta(days=days)).replace(hour=10, minute=0, second=0, microsecond=0)
            shifts.append(
                {
                    "day": at.date(),
                    "start": "10:00",
                    "end": "18:00",
                    "area": "Test store",
                    "at": at,
                    "until": at + timedelta(hours=8),
                }
            )
        tools = directory(self.session, self.actor, nav, self.cache)
        return {
            "ok": True,
            "data": {
                "user": self.actor.id,
                "name": self.actor.username,
                "role": self.role.capitalize(),
                "testRole": self.role,
                "today": self.now.date(),
                "now": self.now,
                "pages": pages,
                "actions": actions,
                "shifts": shifts if "schedule" in pages else [],
                "clock": "Off the clock",
                "hours": [],
                "people": self.people if self.receiving else [],
                "inbox": self.own["inbox"] if "inbox" in pages else [],
                "requests": sorted(requests, key=lambda x: -x["id"]),
                "queue": queue,
                "shipments": sorted(deliveries, key=lambda x: -x["id"]) if "shipments" in pages else [],
                "tools": [{key: t[key] for key in ("group", "label", "icon")} for t in tools],
            },
        }

    def request(self, kind, values=None, item_id=None):
        page, action = {
            "supply": ("page.supply_requests", "action.supply_request.submit"),
            "timeoff": ("page.timeoff", "action.timeoff.submit"),
        }[kind]
        if not (self.allowed(page) and self.allowed(action)):
            raise HTTPException(403)
        if item_id is None:
            row = {
                "id": 1 + sum(len(s["requests"]) for s in self.states.values()),
                "status": "submitted",
                "version": 0,
                "kind": kind,
            }
            self.own["requests"].insert(0, row)
        else:
            row = next((r for r in self.own["requests"] if r["id"] == item_id and r["kind"] == kind), None)
            if not row or row["status"] != "submitted":
                raise HTTPException(409, "Reopen your test requests.")
        if values is None:
            row["status"] = "cancelled"
        else:
            if kind == "timeoff" and values["end_date"] < values["start_date"]:
                raise HTTPException(422, "Check the test dates.")
            row.update(
                values=values,
                title=values.get("title", "Time off"),
                detail=values["description"]
                if kind == "supply"
                else values["start_date"] + " – " + values["end_date"],
            )
        row["version"] += 1
        return self.save()

    def pending(self, kind):
        return {
            "ok": True,
            "decide": self.allowed("admin." + kind + ".approve"),
            "rows": [
                {
                    "id": row["id"],
                    "version": str(row["version"]),
                    "name": self.accounts[r].username,
                    "title": row["title"] if kind == "supply" else row["detail"],
                    "detail": row["detail"] if kind == "supply" else row["values"]["reason"],
                    "urgency": row["values"].get("urgency", ""),
                }
                for r, row in self.submitted(kind)
            ],
        }

    def decide(self, kind, item_id, form):
        for role, row in self.submitted(kind):
            if row["id"] == item_id and str(row["version"]) == form.version:
                row.update(status="approved" if form.decision == "approve" else "denied", notes=form.notes)
                self.note(role, row["title"] + " " + row["status"], form.notes or "Test decision", "requests")
                return self.save()
        raise HTTPException(409, "Test request changed. Reopen it.")

    def shipment(self, form):
        if not self.receiving:
            raise HTTPException(403)
        if form.id:
            row = next((d for s in self.states.values() for d in s["shipments"] if d["id"] == form.id), None)
            if not row or row["version"] != form.version:
                raise HTTPException(409, "Refresh your test shipment.")
            row.update(form.model_dump(mode="json", exclude={"people", "version"}))
            row["version"] += 1
        else:
            if not form.people or set(form.people) - set(IDS.values()):
                raise HTTPException(422, "Select test accounts only.")
            row = form.model_dump(mode="json")
            row.update(id=1 + sum(len(s["shipments"]) for s in self.states.values()), version=1)
            self.own["shipments"].insert(0, row)
        for role, ident in IDS.items():
            if ident in row["people"]:
                self.note(role, "Delivery " + row["status"], row["title"], "shipments")
        return self.save()
