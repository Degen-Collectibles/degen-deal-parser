"""Synthetic multi-account tests. No customer data or provider calls."""

from datetime import timedelta

import pytest
from fastapi.testclient import TestClient
from sqlmodel import select

from app.config import get_settings
from app.models import (
    ShiftEntry,
    StoreClosure,
    Streamer,
    StreamSchedule,
    TimeOffRequest,
    User,
)
from app.team.mobile import Push
from app.team.shift_swaps import ShiftSwap
from tests.test_team_mobile import BASE, client, team
from tests.test_team_mobile import env as mobile_env

env = mobile_env


def shift(uid, day, text, area="storefront", kind="work"):
    return ShiftEntry(
        user_id=uid,
        shift_date=day,
        calendar_kind=area,
        label=text,
        kind=kind,
        created_by_user_id=2,
        notes="Not visible",
    )


def test_private_test_team_swaps_do_not_touch_live_shifts_or_send_alerts(
    env, monkeypatch
):
    settings = get_settings()
    session, _ = env
    for key in ("team_mobile_swaps", "team_mobile_messages", "team_mobile_agent"):
        monkeypatch.setattr(settings, key, True)
    owner = client(env, 3)
    stranger = client(env, 1)
    monkeypatch.setattr(settings, "team_mobile_pilot_user_id", 3)
    assert owner.post("pilot/accounts", json={}).is_success
    employee, manager, admin = [
        "pilot/roles/" + r + "/" for r in ("employee", "manager", "admin")
    ]
    assert stranger.get(employee + "swaps").status_code == 403
    slots = owner.get(employee + "swaps").json()["rows"]
    a, _, b = slots[:3]
    payload = {
        "offered": a["id"],
        "wanted": b["id"],
        "offered_version": a["version"],
        "wanted_version": b["version"],
    }
    assert (
        owner.post(employee + "swaps", json={**payload, "wanted": 1}).status_code == 409
    )
    assert owner.post(employee + "swaps", json=payload).is_success
    assert owner.post(employee + "swaps", json=payload).status_code == 409
    assert not owner.get(manager + "swaps").json()["requests"]
    assert (
        owner.post(employee + "swaps/1", json={"action": "accept"}).status_code == 409
    )
    assert (
        owner.post(manager + "swaps/1", json={"action": "approve"}).status_code == 409
    )
    assert owner.post(admin + "swaps/1", json={"action": "accept"}).is_success
    assert owner.post(admin + "swaps/1", json={"action": "approve"}).status_code == 409
    assert (
        owner.get(employee + "dashboard").json()["data"]["shifts"][0]["start"]
        == "10:00"
    )
    assert owner.post(manager + "swaps/1", json={"action": "approve"}).is_success
    assert (
        owner.get(employee + "dashboard").json()["data"]["shifts"][0]["start"]
        == "18:00"
    )
    assert (
        owner.get(admin + "dashboard").json()["data"]["shifts"][0]["start"] == "10:00"
    )
    assert owner.post(employee + "swaps", json=payload).status_code == 409
    assert (
        "6:00 PM"
        in owner.post(
            employee + "agent/help", json={"question": "When do I work tomorrow?"}
        ).json()["answer"]
    )
    assert (
        "ops-test-admin"
        in owner.post(
            employee + "agent/help",
            json={"question": "Who works tomorrow? Who’s working?"},
        ).json()["answer"]
    )
    for model in (ShiftEntry, ShiftSwap, Push):
        assert not session.exec(select(model)).all()
    monkeypatch.setattr(settings, "team_mobile_swaps", False)
    assert owner.get(employee + "swaps").status_code == 404


def proposal(phone):
    view = phone.get("swaps")
    assert view.status_code == 200, view.text
    assert "Not visible" not in view.text
    x, y = view.json()["rows"][:2]
    return {
        "offered": x["id"],
        "wanted": y["id"],
        "offered_version": x["version"],
        "wanted_version": y["version"],
    }


@pytest.fixture
def setup(env, monkeypatch):
    session, _app = env
    monkeypatch.setattr(get_settings(), "team_mobile_swaps", True)
    day = team._portal_today() + timedelta(days=2)
    for i in (1, 4):
        session.get(User, i).is_schedulable = True
    session.add_all(
        [shift(1, day, "9am-2pm"), shift(4, day + timedelta(days=1), "11am-6pm")]
    )
    session.commit()
    a, b, lead, admin = [client(env, i) for i in (1, 4, 2, 3)]
    return session, day, a, b, lead, admin


def test_swap_visibility_and_order_of_consent(setup, env, monkeypatch):
    s, _day, a, b, lead, admin = setup
    assert TestClient(env[1]).get(BASE + "/swaps").status_code == 401
    assert "swaps" in a.get("dashboard").json()["data"]["actions"]
    assert a.post("swaps", json={}, headers={"X-CSRF-Token": ""}).status_code == 403
    for token, phone in enumerate([a, b, lead, admin], 1):
        r = phone.post(
            "device", json={"enable": True, "platform": "ios", "token": str(token) * 64}
        )
        assert r.status_code == 200, r.text
    form = proposal(a)
    assert b.post("swaps", json=form).status_code == 409
    r = a.post("swaps", json=form)
    assert r.status_code == 200, r.text
    url = f"swaps/{r.json()['id']}"
    assert a.post("swaps", json=form).status_code == 409
    assert not lead.get("swaps").json()["requests"]
    assert a.post(url, json={"action": "accept"}).status_code == 403
    assert admin.post(url, json={"action": "approve"}).status_code == 403
    assert b.get("swaps").json()["requests"][0]["actions"] == ["accept", "decline"]
    assert b.post(url, json={"action": "accept"}).json()["state"] == "accepted"
    assert lead.get("swaps").json()["requests"][0]["actions"] == ["approve", "reject"]
    assert b.post(url, json={"action": "approve"}).status_code == 403
    s.expire_all()
    assert s.get(ShiftEntry, form["offered"]).user_id == 1
    assert s.get(ShiftEntry, form["wanted"]).user_id == 4
    assert lead.post(url, json={"action": "approve"}).json()["state"] == "approved"
    assert admin.post(url, json={"action": "approve"}).status_code == 403
    s.expire_all()
    assert s.get(ShiftEntry, form["offered"]).user_id == 4
    assert s.get(ShiftEntry, form["wanted"]).user_id == 1
    assert a.get("dashboard").json()["data"]["shifts"][0]["start"] == "11:00"
    pushes = s.exec(select(Push).where(Push.kind == "shift_swap")).all()
    assert sorted(p.user_id for p in pushes) == [1, 1, 2, 3, 4, 4]
    from app.team.mobile_transport import BODY, content

    assert all(
        content(p) == (BODY, {"screen": "schedule", "view": "swaps"}) for p in pushes
    )
    from app.team.mobile_alerts import relevant

    assert sorted(
        p.user_id
        for p in pushes
        if relevant(s, s.get(User, p.user_id), p, team._portal_now())
    ) == [1, 4]
    from app.team.mobile_alerts import dispatch

    deliveries = []

    def record(device, job):
        deliveries.append((device.user_id, job.screen))
        return "accepted"

    for push in pushes:
        dispatch(s, push.id, team._portal_now() + timedelta(seconds=10), record)
    assert sorted(deliveries) == [(1, "schedule"), (4, "schedule")]
    monkeypatch.setattr(get_settings(), "team_mobile_swaps", False)
    assert a.get("swaps").status_code == 404
    assert "swaps" not in a.get("dashboard").json()["data"]["actions"]


@pytest.mark.parametrize(
    "conflict",
    [
        "closure",
        "time_off",
        "extra",
        "stream",
        "wrong_area",
        "edited",
        "off",
        "old",
        "access",
    ],
)
def test_approval_rechecks_both_assignments(setup, conflict, monkeypatch):
    s, day, a, b, _lead, admin = setup
    form = proposal(a)
    key = a.post("swaps", json=form).json()["id"]
    url = f"swaps/{key}"
    assert b.post(url, json={"action": "accept"}).status_code == 200
    if conflict == "closure":
        s.add(StoreClosure(day_date=day, created_by_user_id=2))
    elif conflict == "time_off":
        s.add(
            TimeOffRequest(
                submitted_by_user_id=4,
                start_date=day,
                end_date=day,
                status="approved",
                reason="Not visible",
            )
        )
    elif conflict == "extra":
        s.add(shift(4, day - timedelta(days=1), "11pm-10am", area="packing"))
    elif conflict == "off":
        s.add(shift(4, day, "OFF", kind="off"))
    elif conflict == "stream":
        s.add(Streamer(id=32, user_id=4, name="Not visible"))
        s.add(
            StreamSchedule(
                streamer_id=32,
                date=str(day),
                start_time="10:00",
                end_time="11:30",
                title="Not visible",
            )
        )
    elif conflict == "wrong_area":
        s.get(ShiftEntry, form["offered"]).calendar_kind = "packing"
    elif conflict == "edited":
        s.get(ShiftEntry, form["wanted"]).label = "12PM - 9PM"
    elif conflict == "old":
        now = team._portal_now() + timedelta(days=3)
        monkeypatch.setattr(team, "_portal_now", lambda: now)
    else:
        s.get(User, 4).is_active = False
    s.commit()
    roster = a.get("swaps")
    assert "Not visible" not in roster.text
    if conflict == "stream":
        stream = next(r for r in roster.json()["rows"] if r["area"] == "Stream")
        assert "offers" not in stream and "id" not in stream
    assert admin.post(url, json={"action": "approve"}).status_code == 409
    s.expire_all()
    assert s.get(ShiftSwap, key).state == "expired"
    assert s.get(ShiftEntry, form["offered"]).user_id == 1
    assert s.get(ShiftEntry, form["wanted"]).user_id == 4


def test_packing_decline_cancel_reject_and_admin(setup):
    s, _day, a, b, _lead, admin = setup
    for row in s.exec(select(ShiftEntry)):
        row.calendar_kind = "packing"
    s.commit()
    form = proposal(a)
    for who, action in [
        (a, "cancel"),
        (b, "decline"),
        (admin, "reject"),
        (admin, "approve"),
    ]:
        key = a.post("swaps", json=form).json()["id"]
        url = f"swaps/{key}"
        if who is admin:
            assert b.post(url, json={"action": "accept"}).status_code == 200
        assert who.post(url, json={"action": action}).status_code == 200
        s.expire_all()
        assert s.get(ShiftEntry, form["offered"]).user_id == (
            4 if action == "approve" else 1
        )


def test_reassigned_after_browsing(setup):
    s, _day, a, _b, _lead, _admin = setup
    form = proposal(a)
    s.get(ShiftEntry, form["wanted"]).label = "6am-12pm"
    s.commit()
    assert a.post("swaps", json=form).status_code == 409
    s.get(ShiftEntry, form["wanted"]).calendar_kind = "packing"
    s.commit()
    assert a.post("swaps", json=proposal(a)).status_code == 409


def test_swap_role_permission_revoked_and_no_self_approval(setup):
    from app.models import RolePermission

    s, _day, a, b, lead, admin = setup
    s.get(User, 2).is_schedulable = True
    s.exec(select(ShiftEntry).where(ShiftEntry.user_id == 4)).one().user_id = 2
    s.commit()
    key = a.post("swaps", json=proposal(a)).json()["id"]
    url = f"swaps/{key}"
    assert lead.post(url, json={"action": "accept"}).status_code == 200
    assert lead.post(url, json={"action": "approve"}).status_code == 403
    assert b.get("swaps").json()["requests"] == []
    s.exec(
        select(RolePermission).where(
            RolePermission.role == "admin",
            RolePermission.resource_key == "admin.schedule.edit",
        )
    ).one().is_allowed = False
    s.commit()
    assert admin.get("swaps").json()["requests"] == []
    assert admin.post(url, json={"action": "approve"}).status_code == 403
    s.exec(
        select(RolePermission).where(
            RolePermission.role == "employee",
            RolePermission.resource_key == "page.schedule",
        )
    ).one().is_allowed = False
    s.commit()
    assert a.get("swaps").status_code == 403
    assert a.post(url, json={"action": "cancel"}).status_code == 403


def test_approval_notification_failure_rolls_back_both_changes(setup, monkeypatch):
    from sqlmodel import Session

    from app.team import shift_swaps

    s, _day, a, b, _lead, _admin = setup
    form = proposal(a)
    key = a.post("swaps", json=form).json()["id"]
    assert b.post(f"swaps/{key}", json={"action": "accept"}).status_code == 200

    def fail(session, **kwargs):
        session.flush()
        raise RuntimeError("mock outbox failure")

    monkeypatch.setattr(shift_swaps, "notify_employee", fail)
    with (
        Session(s.get_bind()) as transaction,
        pytest.raises(RuntimeError, match="mock outbox"),
    ):
        shift_swaps.decide(
            transaction, transaction.get(User, 2), team._portal_now(), key, "approve"
        )
    s.expire_all()
    assert s.get(ShiftSwap, key).state == "accepted"
    assert s.get(ShiftEntry, form["offered"]).user_id == 1
    assert s.get(ShiftEntry, form["wanted"]).user_id == 4


def test_future_range_boundary_competing_offers_and_stream_only(setup):
    s, day, a, b, _lead, _admin = setup
    extra = shift(1, day, "2pm-4pm")
    s.add(extra)
    s.add(shift(4, day + timedelta(days=2), "9am-12pm / 1pm-4pm"))
    s.add(shift(4, day + timedelta(days=3), "Not visible"))
    s.add(shift(1, day + timedelta(days=4), "6pm-1am"))
    s.add(shift(1, day + timedelta(days=5), "1am-3am", area="packing"))
    s.commit()
    response = a.get("swaps")
    assert "Not visible" not in response.text
    rows = response.json()["rows"]
    assert all(
        "id" not in r
        for r in rows
        if r["day"] in (str(day + timedelta(days=2)), str(day + timedelta(days=3)))
    )
    x, alt, y = rows[:3]
    assert alt["id"] in y["offers"]
    body = {
        "offered": x["id"],
        "offered_version": x["version"],
        "wanted": y["id"],
        "wanted_version": y["version"],
    }
    assert a.post("swaps", json=body).status_code == 200
    body.update(offered=alt["id"], offered_version=alt["version"])
    assert a.post("swaps", json=body).status_code == 409
    s.get(User, 4).staff_kind = "stream"
    s.commit()
    assert b.post("swaps/1", json={"action": "accept"}).status_code == 409
    assert "expired" in a.get("swaps").text
