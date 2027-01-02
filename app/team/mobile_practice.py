"""Owner-only swap practice. TestTeam locks the three private account rows together.
No live roster reads, shift mutations or employee notifications.
"""

from __future__ import annotations

from datetime import timedelta
from types import SimpleNamespace

from fastapi import HTTPException

from ..config import get_settings
from .mobile import digest
from .mobile_pilot import IDS
from .shift_swaps import OPEN, actions


class Practice:
    def __init__(self, account):
        if not get_settings().team_mobile_swaps:
            raise HTTPException(404)
        if not account.allowed("page.schedule"):
            raise HTTPException(403)
        self.account = account
        self.role = account.role
        self.shared = account.states["admin"]
        self.first = account.now.date() - timedelta(days=account.now.weekday())
        self.last = self.first + timedelta(days=27)
        self.leads = set()
        if (
            account.lead
            and account.allowed("admin.schedule.view")
            and account.allowed("admin.schedule.edit")
        ):
            self.leads.add(account.actor.id)
        self.slots = {}
        self.mine = []
        self.versions = self.shared.get("practiceHours", {})
        for offset in range(1, 8):
            day = account.now.date() + timedelta(days=offset)
            for role, uid in IDS.items():
                key = day.toordinal() * 10 - uid
                hour, version = self.versions.get(str(key), (6 - 4 * uid, 0))
                at = (account.now + timedelta(days=offset)).replace(
                    hour=hour, minute=0, second=0, microsecond=0
                )
                finish = at + timedelta(hours=4)
                self.slots[key] = {
                    "id": key,
                    "day": day,
                    "area": "Test store",
                    "role": role,
                    "name": account.accounts[role].username,
                    "mine": self.role == role,
                    "time": f"{at:%H:%M}–{finish:%H:%M}",
                    "version": digest(f"{key}/{hour}/{version}"),
                }
                if role == self.role:
                    self.mine.append(
                        {
                            "day": day,
                            "area": "Test store",
                            "at": at,
                            "until": finish,
                            "start": at.strftime("%H:%M"),
                            "end": finish.strftime("%H:%M"),
                        }
                    )
        self.items = self.shared.get("practiceSwaps", [])
        self.held = set()
        for item in self.items:
            if item["state"] not in OPEN:
                continue
            left, right = item["offered"], item["wanted"]
            if left not in self.slots or right not in self.slots:
                item["state"] = "expired"
            else:
                self.held.update((left, right))
        self.visible = list(self.slots.values())

    def choices(self, item):
        return actions(
            SimpleNamespace(
                sender=IDS[item["from"]], recipient=IDS[item["to"]], state=item["state"]
            ),
            self.account.actor.id,
            self.leads,
        )

    def view(self):
        rows = []
        for item in self.visible:
            r = {k: v for k, v in item.items() if k != "role"}
            if (
                not r["mine"]
                and get_settings().team_mobile_messages
                and self.account.allowed("page.announcements")
            ):
                r["contact"] = IDS[item["role"]]
            if item["id"] in self.held:
                r["pending"] = True
            elif not item["mine"] and "employee" in (self.role, item["role"]):
                r["offers"] = [s["id"] for s in self.mine_on(item["day"])]
            rows.append(r)
        requests = []
        for item in self.items:
            if self.role not in (item["from"], item["to"]) and not (
                self.leads and item["state"] in ("accepted", "approved", "rejected")
            ):
                continue
            requests.append(
                {
                    k: v
                    for k, v in item.items()
                    if k not in {"from", "to", "offered", "wanted"}
                }
                | {"actions": self.choices(item)}
            )
        return {
            "ok": True,
            "first": self.first,
            "last": self.last,
            "rows": rows,
            "requests": requests,
        }

    def mine_on(self, day):
        return (
            s
            for s in self.visible
            if s["mine"] and s["day"] == day and s["id"] not in self.held
        )

    def propose(self, form):
        a, b = self.slots.get(form.offered), self.slots.get(form.wanted)
        if (
            not a
            or not b
            or b["mine"]
            or b["id"] in self.held
            or a not in self.mine_on(b["day"])
            or "employee" not in (self.role, b["role"])
            or form.offered_version != a["version"]
            or form.wanted_version != b["version"]
        ):
            raise HTTPException(
                409, "Choose two available test shifts on the same day."
            )
        key = 1 + max((r["id"] for r in self.items), default=0)
        pair = {
            "id": key,
            "state": "offered",
            "from": self.role,
            "to": b["role"],
            "area": "Test store",
            "offered": a["id"],
            "wanted": b["id"],
            "offeredDay": a["day"].isoformat(),
            "wantedDay": b["day"].isoformat(),
            "offeredTime": a["time"],
            "wantedTime": b["time"],
            "sender": a["name"],
            "recipient": b["name"],
        }
        self.shared["practiceSwaps"] = [
            pair,
            *[i for i in self.items if i["state"] in OPEN],
            *[i for i in self.items if i["state"] not in OPEN][:20],
        ]
        self.account.note(
            b["role"],
            "Shift swap",
            "Review the offer under Schedule → Swaps.",
            "schedule",
        )
        return self.account.save()

    def decide(self, key, action):
        item = next((i for i in self.items if i["id"] == key), None)
        if not item or action not in self.choices(item):
            raise HTTPException(
                409, "Switch to the next test account or refresh the swap."
            )
        item["state"] = {
            "accept": "accepted",
            "approve": "approved",
            "cancel": "cancelled",
            "reject": "rejected",
            "decline": "declined",
        }[action]
        if action == "approve":
            left, right = item["offered"], item["wanted"]
            for current, other in ((left, right), (right, left)):
                self.versions[str(current)] = [int(self.slots[other]["time"][:2]), key]
            self.shared["practiceHours"] = {
                k: v for k, v in self.versions.items() if int(k) in self.slots
            }
        recipients = {item["from"], item["to"]} - {self.role}
        if action == "accept":
            recipients.add(next(r for r in IDS if r not in (item["from"], item["to"])))
        for role in recipients:
            self.account.note(
                role,
                "Shift swap",
                f"Test swap {item['state']}. Open Schedule → Swaps.",
                "schedule",
            )
        return self.account.save()
