"""Synthetic local Team mobile tests. Never call external providers."""

import os
from datetime import UTC, timedelta
from unittest.mock import patch

import pytest
from cryptography.fernet import Fernet
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy.pool import StaticPool
from sqlmodel import Session, SQLModel, create_engine, select
from starlette.middleware.sessions import SessionMiddleware

os.environ.setdefault("EMPLOYEE_PORTAL_ENABLED", "true")
os.environ.setdefault("EMPLOYEE_PII_KEY", Fernet.generate_key().decode())

from app import db, shared
from app.auth import hash_password
from app.config import get_settings
from app.models import (
    ClockifyTimeEntry,
    EmployeeProfile,
    ShiftEntry,
    StoreClosure,
    Streamer,
    StreamSchedule,
    TimeOffRequest,
    User,
)
from app.routers import team, team_mobile
from app.team import mobile_alerts as alerts
from app.team import pii
from app.team.mobile import Delivery, Device, Push, Recipient, Reminder, shifts

BASE = "/team/mobile/v1"
PASS = "local-only-employee-test"


@pytest.fixture
def env(monkeypatch):
    from app import rate_limit

    settings = get_settings()
    for name in (
        "team_mobile_enabled",
        "team_mobile_all_staff",
        "employee_portal_enabled",
        "team_mobile_push",
        "team_mobile_reminders",
    ):
        monkeypatch.setattr(settings, name, True)
    monkeypatch.setattr(settings, "team_mobile_pilot_user_id", 0)
    monkeypatch.setattr(settings, "clockify_api_key", "")
    monkeypatch.setattr(pii, "_multi_fernet", pii._validate_and_build(Fernet.generate_key().decode()))
    engine = create_engine("sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool)
    SQLModel.metadata.create_all(engine)
    monkeypatch.setattr(db, "engine", engine)
    monkeypatch.setattr(rate_limit, "_TABLE_READY", True)
    rate_limit.reset()
    app = FastAPI()
    app.include_router(team_mobile.router)

    @app.middleware("http")
    async def attach(request, call_next):
        from app.team.mobile_access import phone_page_blocked

        request.state.current_user = shared.get_request_user(request)
        if phone_page_blocked(request):
            from fastapi.responses import Response

            return Response(status_code=403)
        return await call_next(request)

    app.add_middleware(SessionMiddleware, secret_key="unit-test-only")
    password, salt = hash_password(PASS)
    with Session(engine) as session:
        db.seed_employee_portal_defaults(session)
        for i, role in enumerate(("employee", "manager", "admin", "employee"), 1):
            session.add(
                User(
                    id=i,
                    username=f"user{i}",
                    role=role,
                    password_hash=password,
                    password_salt=salt,
                    is_active=True,
                )
            )
        session.commit()
        yield session, app
    rate_limit.reset()
    engine.dispose()


def client(env, uid=1):
    phone = TestClient(env[1], base_url="http://testserver" + BASE + "/")
    csrf = phone.get("session").json()["csrf"]
    result = phone.post(
        "login",
        json={"username": f"user{uid}", "password": PASS},
        headers={"X-CSRF-Token": csrf},
    )
    assert result.status_code == 200, result.text
    phone.headers.update({"X-CSRF-Token": result.json()["csrf"]})
    return phone


def add_shift(session, label, day, kind="work"):
    row = ShiftEntry(user_id=1, label=label, shift_date=day, kind=kind, created_by_user_id=2)
    session.add(row)
    session.commit()
    return row


def register(phone):
    r = phone.post("device", json={"enable": True, "platform": "ios", "token": "b" * 64})
    assert r.status_code == 200, r.text


def test_access_csrf_revocation_and_switch(env, monkeypatch):
    session, app = env
    assert TestClient(app).get(BASE + "/dashboard").status_code == 401
    assert (
        TestClient(app).post(BASE + "/login", json={"username": "user1", "password": PASS}).status_code == 403
    )
    phone = client(env)
    r = phone.get("dashboard")
    assert r.status_code == 200 and r.headers["Cache-Control"] == "no-store"
    assert not r.json()["data"]["people"]
    assert phone.post("shipment", json={"title": "Box", "day": "2027-01-07"}).status_code == 403
    u = session.get(User, 1)
    u.is_active = False
    session.add(u)
    session.commit()
    assert phone.get("dashboard").status_code == 401
    monkeypatch.setattr(get_settings(), "team_mobile_enabled", False)
    assert phone.get("session").status_code == 404


def test_shipments_scope_read_and_stale_version(env):
    session, _ = env
    emp, manager, other = client(env), client(env, 2), client(env, 4)
    assert "shipments" in manager.get("dashboard").json()["data"]["actions"]
    body = {"day": "2027-01-06", "title": "Test shipment", "people": [1, 1]}
    r = manager.post("shipment", json=body)
    assert r.status_code == 200, r.text
    assert session.exec(select(Recipient)).one().user_id == 1
    assert "Test shipment" in emp.get("shipments").text
    assert "Test shipment" not in other.get("shipments").text
    assert not other.get("dashboard").json()["data"]["shipments"]
    dash = emp.get("dashboard").json()["data"]
    assert dash["shipments"][0]["title"] == "Test shipment"
    note = dash["inbox"][0]
    assert note["page"] == "shipments" and note["unread"]
    req = {"kind": note["kind"], "key": note["key"]}
    assert other.post("read", json=req).status_code == 404
    assert emp.post("read", json=req).is_success
    body.update(id=r.json()["id"], version=1, status="arrived")
    assert manager.post("shipment", json=body).is_success
    assert manager.post("shipment", json=body).status_code == 409
    assert session.exec(select(Delivery)).one().status == "arrived"


def test_request_paths(env):
    emp = client(env)
    day = (team._portal_now().date() + timedelta(days=1)).isoformat()
    body = {"start_date": day, "end_date": day}
    assert emp.post("timeoff", json=body).is_success
    assert emp.post("timeoff", json=body).status_code == 422
    assert emp.post("supply", json={"title": "Sleeves"}).is_success
    assert len(emp.get("dashboard").json()["data"]["requests"]) == 2


def test_overnight_and_stream(env):
    session, _ = env
    now = team._portal_now().replace(hour=0, minute=30, second=0, microsecond=0)
    add_shift(session, "10 PM - 2 AM", now.date() - timedelta(days=1))
    add_shift(session, "2-4", now.date(), "off")
    session.add(Streamer(id=6, name="Test", user_id=1))
    session.add(
        StreamSchedule(
            streamer_id=6,
            date=now.date().isoformat(),
            start_time="14:00",
            end_time="19:00",
        )
    )
    session.commit()
    slots = shifts(session, 1, now)
    assert len(slots) == 2 and slots[0]["until"].date() == now.date()
    assert slots[1]["area"] == "Stream"


def test_reminders_once_and_recheck_cancelled(env):
    session, _ = env
    now = team._portal_now().replace(hour=9, minute=15, second=0, microsecond=0)
    register(client(env))
    shift = add_shift(session, "10-6", now.date())
    for _ in range(2):
        alerts.plan_for(session, session.get(User, 1), now)
        session.commit()
    assert session.exec(select(Reminder)).one()
    job = session.exec(select(Push)).one()
    job.due = now.astimezone(UTC)
    session.add(job)
    session.delete(shift)
    session.commit()
    alerts.dispatch(session, job.id, now, lambda *_: pytest.fail("cancelled reminder"))
    assert session.get(Push, job.id).state == "skipped"


def test_clock_confirmation_and_adjacent_shift(env):
    session, _ = env
    now = team._portal_now().replace(hour=18, minute=16, second=0, microsecond=0)
    add_shift(session, "10-6", now.date())
    user = session.get(User, 1)
    alerts.plan_for(session, user, now)
    assert not session.exec(select(Reminder)).all()
    with patch.object(alerts, "confirmed_running", return_value=True):
        extra = add_shift(session, "6 PM - 9 PM", now.date())
        alerts.plan_for(session, user, now)
        assert not session.exec(select(Reminder)).all()
        session.delete(extra)
        session.commit()
        alerts.plan_for(session, user, now)
        session.commit()
    assert session.exec(select(Reminder)).one()
    assert not session.exec(select(ClockifyTimeEntry)).all()


@pytest.mark.parametrize("revoke", ["none", "logout", "terminate", "disable", "role", "reassign"])
def test_outbox_eligibility(env, revoke, monkeypatch):
    session, _ = env
    phone = client(env)
    register(phone)
    assert b"b" * 64 not in session.exec(select(Device)).one().encrypted
    alerts.schedule_change(session, 1, 2)
    session.commit()
    job = session.exec(select(Push)).one()
    sent = []
    if revoke == "logout":
        assert phone.post("logout", json={}).is_success
    if revoke in ("terminate", "role"):
        user = session.get(User, 1)
        if revoke == "terminate":
            user.is_active = False
        else:
            user.role = "viewer"
        session.add(user)
        session.commit()
    if revoke == "reassign":
        register(client(env, 4))
    if revoke == "disable":
        monkeypatch.setattr(get_settings(), "team_mobile_push", False)

    def fake(device, item):
        sent.append(item.screen)
        return "accepted"

    for _ in range(2):
        alerts.dispatch(session, job.id, team._portal_now(), fake)
    assert sent == (["schedule"] if revoke == "none" else [])


def test_expired_schedule_change_skips_sender(env):
    session, _ = env
    register(client(env))
    alerts.schedule_change(session, 1, 2)
    session.commit()
    job = session.exec(select(Push)).one()
    now = team._portal_now()
    job.due = now.astimezone(UTC) - timedelta(minutes=1)
    job.expires = now.astimezone(UTC)
    session.add(job)
    session.commit()
    alerts.dispatch(session, job.id, now, lambda *_: pytest.fail("expired schedule change"))
    assert session.get(Push, job.id).state == "skipped"


@pytest.mark.parametrize("uid", (1, 2, 3))
def test_phone_directory_and_embedded_navigation(env, uid):
    session, app = env
    from app.routers import team_admin

    app.include_router(team.router)
    app.include_router(team_admin.router)

    @app.get("/inventory/scan")
    @app.get("/team/admin/buylist/submissions")
    @app.get("/degen_eye/v2/training")
    @app.post("/inventory/sealed/receive")
    @app.get("/tiktok/products/assistant")
    @app.get("/team/admin/payroll/export.csv")
    @app.get("/team/admin/schedule")
    def sentinel():
        return {"ok": True}

    phone = client(env, uid)
    data = phone.get("dashboard").json()["data"]
    assert_mobile_tools(data)
    assert ("shipments" in data["actions"]) == (uid != 1)
    assert bool(data["people"]) == (uid != 1)
    phone.base_url = "http://testserver/"
    assert phone.get("/team/admin/schedule").status_code == (403 if uid == 1 else 200)
    assert phone.get("/team/admin/payroll/export.csv").status_code == (200 if uid == 3 else 403)
    for target in ("/inventory/scan", "/team/admin/buylist/submissions",
                   "/degen_eye/v2/training?team_shell=1", "/tiktok/products/assistant"):
        assert phone.get(target).status_code == 403
    assert phone.post("/inventory/sealed/receive").status_code == 403

    more = phone.get("/team/more")
    assert more.status_code == 200
    assert 'href="/hits"' in more.text
    for href in ("/inventory", "/team/buylist", "/team/admin/buylist", "/degen_eye", "/tiktok/products"):
        assert 'href="' + href not in more.text

    # The ordinary Team menu and role matrix must still offer web-only tools.
    user = session.get(User, uid)
    site_menu = team._nav_context(session, user)
    assert {"inventory", "add-stock", "buylist", "degen-eye"} <= {
        t["name"] for t in site_menu["tools_nav_items"]
    }
    assert not any(t["href"].startswith(("/inventory", "/degen_eye", "/team/buylist",
                                        "/team/admin/buylist", "/tiktok/products"))
                   for t in data["tools"])


def assert_mobile_tools(data):
    labels = {tool["label"] for tool in data["tools"]}
    assert {"Live Stream", "Live Hits", "Profile", "Help"} <= labels
    assert not any(word in label.lower() for label in labels for word in (
        "inventory", "stock", "buylist", "degen eye", "scan", "barcode", "shopify sync", "batch review"
    ))
    assert ("Team schedule" in labels) == (data["role"] != "Employee")
    assert ("Employees" in labels) == (data["role"] != "Employee")
    for label in ("Permissions", "Payroll Export", "Ledger", "Finance", "User management"):
        assert (label in labels) == (data["role"] == "Admin")


def test_phone_guard_keeps_browser_sessions_separate(env):
    from starlette.requests import Request
    from app.team.mobile_access import mobile_tool_allowed, phone_page_blocked

    user = env[0].get(User, 3)
    scope = {"type": "http", "path": "/inventory", "headers": [],
             "session": {"user_id": user.id}, "state": {"current_user": user}}
    assert not phone_page_blocked(Request(scope))
    scope["headers"] = [(b"user-agent", b"WebKit DegenOpsMobile/3")]
    assert phone_page_blocked(Request(scope))
    assert not mobile_tool_allowed("admin", "/team/tools/inventory")
    assert not mobile_tool_allowed("admin", "/team/tools/degen-eye")
    assert not mobile_tool_allowed("admin", "/team/admin/%62uylist?from=inbox")
    assert not mobile_tool_allowed("admin", "/team/../inventory/new")
    assert not mobile_tool_allowed("admin", "//example.invalid")
    assert mobile_tool_allowed("employee", "/team/requests?tab=supply")


def test_permissions_follow_website(env):
    emp = client(env).get("dashboard").json()["data"]
    manager = client(env, 2).get("dashboard").json()["data"]
    admin = client(env, 3).get("dashboard").json()["data"]
    hrefs = lambda dash: {t["href"] for t in dash["tools"]}
    assert "/team/admin/permissions" in hrefs(admin) - hrefs(manager)
    assert "/team/admin/schedule" in hrefs(manager) - hrefs(emp)
    assert "/ledger" in hrefs(admin) - hrefs(emp)
    assert not any(t.startswith("/team/admin") for t in hrefs(emp))


def test_provider_retries_and_invalid_registration(env):
    session, _ = env
    register(client(env))
    alerts.schedule_change(session, 1)
    session.commit()
    job = session.exec(select(Push)).one()
    now = team._portal_now()
    alerts.dispatch(session, job.id, now, lambda *_: "retry")
    assert job.state == "pending" and job.attempts == 1
    alerts.dispatch(session, job.id, now, lambda *_: pytest.fail("early retry"))
    alerts.dispatch(session, job.id, now + timedelta(minutes=2), lambda *_: "retire")
    assert job.state == "retired"
    assert not session.exec(select(Device)).one().encrypted


def test_clock_check_uses_live_response_and_skips_breaks(env, monkeypatch):
    session, _ = env
    now = team._portal_now().replace(hour=18, minute=16)
    user = session.get(User, 1)
    session.add(EmployeeProfile(user_id=1, clockify_user_id="local_staff"))
    session.commit()
    add_shift(session, "10-6", now.date())
    monkeypatch.setattr(alerts, "clockify_is_configured", lambda *_: True)
    interval = {"start": now.replace(hour=10, minute=0).isoformat(), "end": None}
    row = {"timeInterval": interval, "type": "BREAK"}
    with patch.object(alerts.ClockifyClient, "get_user_time_entries", return_value=[row]):
        alerts.plan_for(session, user, now)
        assert not session.exec(select(Reminder)).all()
        row["type"] = "REGULAR"
        interval["end"] = now.isoformat()
        alerts.plan_for(session, user, now)
        assert not session.exec(select(Reminder)).all()
        interval["end"] = None
        alerts.plan_for(session, user, now)
        assert session.exec(select(Reminder)).one()
    assert not session.exec(select(ClockifyTimeEntry)).all()


def test_closed_and_approved_leave(env):
    session, _ = env
    now = team._portal_now()
    add_shift(session, "10-6", now.date())
    add_shift(session, "10-6", now.date() + timedelta(days=1))
    session.add(StoreClosure(day_date=now.date(), label="Closed"))
    session.add(
        TimeOffRequest(
            submitted_by_user_id=1,
            start_date=now.date() + timedelta(days=1),
            end_date=now.date() + timedelta(days=1),
            status="approved",
        )
    )
    session.commit()
    assert not shifts(session, 1, now)


def test_delivery_due_reminder_suppressed_after_arrival(env):
    session, _ = env
    now = team._portal_now().replace(hour=9, minute=0)
    register(client(env))
    manager = client(env, 2)
    form = {"day": now.date().isoformat(), "title": "Box", "people": [1]}
    item = manager.post("shipment", json=form).json()
    for _ in range(2):
        alerts.plan_for(session, session.get(User, 1), now)
        session.commit()
    job = session.exec(select(Push).where(Push.kind == "arrival")).one()
    assert alerts.relevant(session, session.get(User, 1), job, now)
    form.update(id=item["id"], version=1, status="arrived")
    assert manager.post("shipment", json=form).is_success
    session.expire_all()
    assert not alerts.relevant(session, session.get(User, 1), job, now)


def test_downloads_are_opt_in_and_use_store_links(monkeypatch):
    cfg = get_settings()
    monkeypatch.setattr(cfg, "team_mobile_enabled", True)
    monkeypatch.setattr(cfg, "team_mobile_all_staff", True)
    monkeypatch.setattr(cfg, "team_mobile_pilot_user_id", 0)
    monkeypatch.setattr(cfg, "team_mobile_android_url", "https://play.google.com/apps/testing/test")
    monkeypatch.setattr(cfg, "team_mobile_ios_url", "https://testflight.apple.com/join/test")
    assert [v[0] for v in team._staff_downloads(cfg)] == ["iPhone", "Android"]
    monkeypatch.setattr(cfg, "team_mobile_ios_url", "https://testflight.apple.com.invalid/join/test")
    monkeypatch.setattr(cfg, "team_mobile_android_url", "http://play.google.com/apps/testing/test")
    assert team._staff_downloads(cfg) == []


def test_device_opt_out_stops_queued_alert(env):
    session, _ = env
    phone = client(env)
    register(phone)
    alerts.schedule_change(session, 1)
    session.commit()
    job = session.exec(select(Push)).one()
    assert phone.post("device", json={"enable": False}).is_success
    alerts.dispatch(session, job.id, team._portal_now(), lambda *_: pytest.fail("device opted out"))
    assert job.state == "skipped"


def test_provider_payloads_do_not_include_private_data(env):
    from app.team import mobile_transport

    session, _ = env
    register(client(env))
    alerts.schedule_change(session, 1)
    session.commit()
    job = session.exec(select(Push)).one()
    device = session.exec(select(Device)).one()
    with patch.object(mobile_transport, "_apple", return_value="accepted") as apple:
        assert mobile_transport.send(device, job) == "accepted"
        assert apple.call_args.args[0] == "b" * 64
    with (
        patch.object(mobile_transport, "_google") as creds,
        patch.object(mobile_transport.httpx, "post") as post,
    ):
        creds.return_value.project_id = "test-project"
        creds.return_value.valid = True
        post.return_value.status_code = 200
        post.return_value.is_success = True
        assert mobile_transport._android("token", job, 30) == "accepted"
        payload = post.call_args.kwargs["json"]["message"]
        assert payload["data"] == {"screen": "schedule"}
        assert "user1" not in str(payload)
        assert payload["android"]["ttl"] == "30s"


@pytest.mark.parametrize("kind", ["supply", "timeoff"])
def test_mobile_edit_cancel_ownership_and_status(env, kind):
    owner = client(env)
    other = client(env, 4)
    day = (team._portal_now().date() + timedelta(days=3)).isoformat()
    initial = (
        {"title": "Pens", "urgency": "high"} if kind == "supply" else {"start_date": day, "end_date": day}
    )
    updated = {
        **initial,
        **({"description": "Black ink"} if kind == "supply" else {"reason": "Travel"}),
    }
    assert owner.post(kind, json=initial).is_success
    row = owner.get("dashboard").json()["data"]["requests"][0]
    assert row["kind"] == kind and row["status"] == "submitted"
    route = f"{kind}/{row['id']}/"
    for method, body in [("edit", updated), ("cancel", {})]:
        assert other.post(route + method, json=body).status_code == 404
    assert owner.post(route + "edit", json=updated).is_success
    fields = owner.get("dashboard").json()["data"]["requests"][0]["values"]
    assert all(fields[k] == v for k, v in updated.items())
    assert owner.post(route + "cancel", json={}).is_success
    assert owner.post(route + "edit", json=initial).status_code == 422
    assert owner.get("dashboard").json()["data"]["requests"][0]["status"] == "cancelled"


@pytest.mark.parametrize("path", ["/team/logout", "/logout"])
def test_mobile_web_logout_revokes_alerts(env, path):
    from app.routers import deals

    session, api = env
    api.include_router(team.router)
    api.include_router(deals.router)
    phone = client(env)
    register(phone)
    assert phone.post("http://testserver" + path, follow_redirects=False).status_code == 303
    assert not phone.get("session").json()["signed"]
    row = session.exec(select(Device)).one()
    assert not row.enabled and not row.encrypted


def test_directory_rechecks_permission_changes(env):
    from app.models import RolePermission

    session, _ = env
    employee = client(env)
    hrefs = lambda: {item["href"] for item in employee.get("dashboard").json()["data"]["tools"]}
    assert "/hits/new" in hrefs() and "/hits" in hrefs()
    permission = session.exec(
        select(RolePermission).where(
            RolePermission.role == "employee", RolePermission.resource_key == "ops.live_hits.view"
        )
    ).one()
    permission.is_allowed = False
    session.add(permission)
    session.commit()
    remaining = hrefs()
    assert "/tiktok/streamer?team_shell=1" in remaining
    assert not any(p.startswith("/hits") for p in remaining)


@pytest.mark.parametrize("kind", ["supply", "timeoff"])
@pytest.mark.parametrize("decision", ["approve", "deny"])
def test_mobile_queue_decisions_match_site(env, kind, decision):
    employee, manager = client(env), client(env, 2)
    route = "queue/" + kind
    assert employee.get(route).status_code == 403
    future = (team._portal_now().date() + timedelta(days=5)).isoformat()
    fields = {"start_date": future, "end_date": future} if kind == "timeoff" else {"title": "Pens"}
    assert employee.post(kind, json=fields).is_success
    queue = manager.get(route).json()
    assert queue["decide"]
    row = queue["rows"][0]
    endpoint = route + "/" + str(row["id"])
    body = {"version": row["version"], "decision": decision, "notes": "Checked"}
    assert employee.post(endpoint, json=body).status_code == 403
    fields.update({"reason": "Updated"} if kind == "timeoff" else {"description": "Updated"})
    assert employee.post(f"{kind}/{row['id']}/edit", json=fields).is_success
    assert manager.post(endpoint, json=body).status_code == 409
    body["version"] = manager.get(route).json()["rows"][0]["version"]
    assert manager.post(endpoint, json=body).is_success
    assert manager.post(endpoint, json=body).status_code == 409
    assert manager.get(route).json()["rows"] == []
    item = employee.get("dashboard").json()["data"]["requests"][0]
    assert item["status"] == ("approved" if decision == "approve" else "denied")
    assert employee.post(f"{kind}/{row['id']}/cancel", json={}).status_code == 422


def test_pilot_denies_other_users_and_rechecks_existing_sessions(env, monkeypatch):
    session, app = env
    cfg = get_settings()
    emp = client(env)
    register(emp)
    monkeypatch.setattr(cfg, "team_mobile_pilot_user_id", 3)
    assert emp.get("dashboard").status_code == 403
    assert emp.post("pilot/test", json={"kind": "pilot_clock"}).status_code == 403
    alerts.schedule_change(session, 1)
    session.commit()
    assert not session.exec(select(Push)).all()
    signed_out = TestClient(app, base_url="http://testserver" + BASE + "/")
    csrf = signed_out.get("session").json()["csrf"]
    response = signed_out.post(
        "login", json={"username": "user2", "password": PASS}, headers={"X-CSRF-Token": csrf}
    )
    assert response.status_code == 403
    assert not signed_out.get("session").json()["signed"]
    owner = client(env, 3)
    payload = owner.get("dashboard").json()["data"]
    assert payload["ownerPilot"]
    assert [item["id"] for item in payload["people"]] == [3]
    assert (
        owner.post("shipment", json={"title": "Box", "day": "2027-02-01", "people": [1]}).status_code == 422
    )
    assert owner.post("pilot/test", json={"kind": "pilot_upcoming"}).status_code == 409
    monkeypatch.setattr(cfg, "team_mobile_pilot_user_id", 0)
    assert not owner.get("dashboard").json()["data"]["ownerPilot"]
    register(owner)
    assert owner.post("pilot/test", json={"kind": "pilot_clock"}).status_code == 403
    monkeypatch.setattr(cfg, "team_mobile_all_staff", False)
    assert owner.get("dashboard").status_code == 403


def test_pilot_on_one_phone_receipts_and_payloads(env, monkeypatch):
    import json

    from app.team import mobile_transport
    from app.team.mobile import PILOT_ALERTS

    monkeypatch.setattr(get_settings(), "team_mobile_messages", True)
    monkeypatch.setattr(get_settings(), "team_mobile_swaps", True)

    session, _ = env
    monkeypatch.setattr(get_settings(), "team_mobile_pilot_user_id", 3)
    monkeypatch.setenv("OPS_APNS_ENV", "production")
    owner, other = client(env, 3), client(env, 3)
    register(owner)
    assert other.post("device", json={"enable": True, "platform": "ios", "token": "a" * 64}).is_success
    assert owner.post("pilot/test", json={"kind": "pilot_clock", "user_id": 1}).status_code == 422
    assert owner.post("pilot/test", json={"kind": "clock_check"}).status_code == 422
    before = owner.get("dashboard").json()["data"]["inbox"]
    for kind, (label, screen) in PILOT_ALERTS.items():
        response = owner.post("pilot/test", json={"kind": kind})
        assert response.status_code == 200, response.text
        row = session.exec(select(Push).where(Push.kind == kind)).one()
        receipt = {"receipt": row.guard}
        assert owner.post("pilot/opened", json=receipt).status_code == 409
        assert other.post("pilot/opened", json=receipt).status_code == 404
        assert row.user_id == 3 and row.screen == screen
        now = team._portal_now()
        alerts.dispatch(session, row.id, now, lambda *_: pytest.fail("delivered before delay"))
        with (
            patch.object(mobile_transport, "_apple_jwt", return_value="unit-test"),
            patch("httpcore.ConnectionPool") as pool,
        ):
            req = pool.return_value.__enter__.return_value.request
            req.return_value.status = 200
            alerts.dispatch(session, row.id, now + timedelta(seconds=15), mobile_transport.send)
            assert row.state == "accepted"
            assert req.call_args.args[1] == "https://api.push.apple.com/3/device/" + "b" * 64
            assert req.call_args.kwargs["headers"]["apns-topic"] == "com.degencollectibles.ops"
            body = json.loads(req.call_args.kwargs["content"])
            assert body["aps"]["alert"]["body"] == "Test · " + label
            assert body["screen"] == screen and body["pilotReceipt"] == row.guard
            if kind in {"pilot_message", "pilot_swap"}:
                assert body["view"] == ("messages" if kind == "pilot_message" else "swaps")
        assert owner.get("pilot/status").json()["tests"][0]["state"] == "accepted"
        assert owner.post("pilot/opened", json=receipt).is_success
        assert owner.post("pilot/opened", json=receipt).is_success
        assert owner.get("pilot/status").json()["tests"][0]["state"] == "opened"
    assert not other.get("pilot/status").json()["tests"]
    assert owner.get("dashboard").json()["data"]["inbox"] == before
    for model in (Delivery, ShiftEntry, ClockifyTimeEntry):
        assert not session.exec(select(model)).all()
    assert len(session.exec(select(Push)).all()) == len(PILOT_ALERTS)


def test_pilot_limit_and_stop(env, monkeypatch):
    session, _ = env
    cfg = get_settings()
    monkeypatch.setattr(cfg, "team_mobile_pilot_user_id", 3)
    owner = client(env, 3)
    register(owner)
    for _ in range(10):
        assert owner.post("pilot/test", json={"kind": "pilot_change"}).is_success
    assert owner.post("pilot/test", json={"kind": "pilot_change"}).status_code == 429
    row = session.exec(select(Push)).first()
    monkeypatch.setattr(cfg, "team_mobile_pilot_user_id", 0)
    alerts.dispatch(
        session, row.id, team._portal_now() + timedelta(seconds=25), lambda *_: pytest.fail("pilot ended")
    )
    assert row.state == "skipped"


def test_private_accounts_and_test_team_workflow(env, monkeypatch):
    from app.models import SupplyRequest
    from app.team.mobile_pilot import PilotAccount

    session, _ = env
    admin = client(env, 3)
    assert admin.post("pilot/accounts", json={}).status_code == 403
    assert admin.get("pilot/roles/admin/dashboard").status_code == 403
    monkeypatch.setattr(get_settings(), "team_mobile_pilot_user_id", 3)
    assert admin.get("pilot/roles/admin/dashboard").status_code == 409
    for _ in range(2):
        response = admin.post("pilot/accounts", json={})
        assert [a["role"] for a in response.json()["accounts"]] == ["employee", "manager", "admin"]
    assert len(session.exec(select(PilotAccount)).all()) == 3
    prefixes = [f"pilot/roles/{role}/" for role in ("employee", "manager", "admin")]
    emp, mgr, lead = prefixes
    for prefix, role in zip(prefixes, ("employee", "manager", "admin"), strict=True):
        user = admin.get(prefix + "dashboard").json()["data"]
        assert user["testRole"] == role and user["name"] == "ops-test-" + role
        assert_mobile_tools(user)
        assert all("href" not in tool for tool in user["tools"])
        assert all(p["id"] < 0 for p in user["people"])
    assert admin.get(emp + "queue/supply").status_code == 403
    delivery = {"title": "Demo cartons", "day": "2027-01-05", "people": [-1]}
    assert admin.post(emp + "shipment", json=delivery).status_code == 403
    assert admin.post(mgr + "shipment", json={**delivery, "people": [1]}).status_code == 422
    assert admin.post(mgr + "shipment", json=delivery).is_success
    assert admin.post(emp + "supply", json={"title": "Test bags"}).is_success
    row = admin.get(mgr + "queue/supply").json()["rows"][0]
    assert admin.post(mgr + "supply/1/cancel", json={}).status_code == 409
    assert admin.post(emp + "supply/1/edit", json={"title": "Test labels"}).is_success
    decision = {"decision": "approve", "version": row["version"]}
    assert admin.post(mgr + "queue/supply/1", json=decision).status_code == 409
    decision["version"] = admin.get(lead + "queue/supply").json()["rows"][0]["version"]
    assert admin.post(lead + "queue/supply/1", json=decision).is_success
    payload = admin.get(emp + "dashboard").json()["data"]
    assert payload["requests"][0]["status"] == "approved"
    assert payload["shipments"][0]["title"] == "Demo cartons"
    assert len(payload["inbox"]) == 2
    assert admin.post(emp + "read-all", json={}).is_success
    assert not any(n["unread"] for n in admin.get(emp + "dashboard").json()["data"]["inbox"])
    assert admin.get("dashboard").json()["data"]["user"] == 3
    for model in (SupplyRequest, Delivery, Recipient, Push):
        assert not session.exec(select(model)).all()
    assert len(session.exec(select(User)).all()) == 4
    monkeypatch.setattr(get_settings(), "team_mobile_pilot_user_id", 0)
    assert admin.get(lead + "dashboard").status_code == 403


def test_read_only_pilot_check(env, monkeypatch, tmp_path):
    from mobile.ops.check_pilot import check

    session, _ = env
    cfg = get_settings()
    for key in ("OPS_APNS_ENV", "OPS_APNS_KEY_PATH", "OPS_APNS_KEY_ID", "OPS_APNS_TEAM_ID"):
        monkeypatch.delenv(key, raising=False)
    required, _ = check(session, "user3")
    assert not all(required.values())
    monkeypatch.setattr(cfg, "team_mobile_all_staff", False)
    monkeypatch.setattr(cfg, "team_mobile_pilot_user_id", 3)
    monkeypatch.setattr(cfg, "team_mobile_ios_url", "")
    monkeypatch.setattr(cfg, "team_mobile_android_url", "")
    temp = tmp_path / "test-file"
    temp.write_text("non-secret file presence check")
    monkeypatch.setenv("OPS_APNS_KEY_PATH", str(temp))
    monkeypatch.setenv("OPS_APNS_KEY_ID", "test")
    monkeypatch.setenv("OPS_APNS_TEAM_ID", "7689QG2HXQ")
    monkeypatch.setenv("OPS_APNS_ENV", "production")
    required, optional = check(session, "user3")
    assert all(required.values()) and not optional["Live clock-out check linked"]
    assert not all(check(session, "user2")[0].values())
    assert not session.exec(select(Push)).all()
    assert not session.exec(select(Device)).all()


def test_pilot_worker_from_schedule_editor_to_device(env, monkeypatch):
    from app.routers import team_admin_schedule
    from app.team import mobile_transport

    session, api = env
    api.include_router(team_admin_schedule.router)
    owner = client(env, 1)
    register(owner)
    editor = client(env, 3)
    monkeypatch.setattr(get_settings(), "team_mobile_pilot_user_id", 1)
    now = team._portal_now().replace(hour=9, minute=30, second=0, microsecond=0)
    monkeypatch.setattr(team, "_portal_now", lambda: now)
    monkeypatch.setattr(alerts, "utcnow", lambda: now.astimezone(UTC))
    add_shift(session, "10-6", now.date() - timedelta(days=7))
    add_shift(session, "10-6", now.date() + timedelta(days=1))
    # A normal admin continues to manage the website without mobile access.
    assert editor.get("dashboard").status_code == 403
    result = editor.post(
        "http://testserver/team/admin/schedule/generate-person-from-previous",
        data={"week": now.date().isoformat(), "user_id": "1", "staff_kind": "storefront"},
        follow_redirects=False,
    )
    assert result.status_code == 303
    assert session.exec(select(Push)).one().kind == "schedule_change", result.headers["location"]
    session.add(EmployeeProfile(user_id=1, clockify_user_id="local"))
    delivery = Delivery(title="Test incoming", day=now.date(), created_by=3)
    session.add(delivery)
    session.flush()
    session.add(Recipient(delivery_id=delivery.id, user_id=1))
    session.commit()
    sent = []

    def send(device, job):
        sent.append((device.user_id, job.kind, job.screen))
        return "accepted"

    monkeypatch.setattr(mobile_transport, "send", send)
    alerts.tick()
    alerts.tick()
    assert sorted(sent) == [
        (1, "arrival", "shipments"),
        (1, "schedule_change", "schedule"),
        (1, "upcoming", "schedule"),
    ]
    now = now.replace(hour=18, minute=16)
    monkeypatch.setattr(alerts, "clockify_is_configured", lambda *_: True)
    interval = {
        "timeInterval": {"start": now.replace(hour=10, minute=0).isoformat(), "end": None},
        "type": "REGULAR",
    }
    with patch.object(alerts.ClockifyClient, "get_user_time_entries", return_value=[interval]):
        alerts.tick()
        alerts.tick()
    assert len(sent) == 4 and sent[-1] == (1, "clock_check", "hours")
    assert not session.exec(select(ClockifyTimeEntry)).all()


def test_share_existing_accounts_only(env, monkeypatch):
    session, api = env
    api.include_router(team.router)
    cfg = get_settings()
    apple = "https://apps.apple.com/us/app/id1234567890"
    google = "https://play.google.com/apps/testing/com.degencollectibles.ops"
    monkeypatch.setattr(cfg, "team_mobile_ios_url", apple)
    monkeypatch.setattr(cfg, "team_mobile_android_url", google)
    viewer = TestClient(api)
    link = "/team/app"
    login = viewer.get(link, follow_redirects=False)
    assert login.status_code == 303 and login.headers["location"] == "/team/login?next=/team/app"
    assert apple not in viewer.get(link).text
    csrf = viewer.get(BASE + "/session").json()["csrf"]
    owner = client(env, 3)
    emp = client(env, 1)
    assert not emp.get("dashboard").json()["data"]["canShareApp"]
    assert owner.get("dashboard").json()["data"]["canShareApp"]
    assert emp.post("supply", json={"title": "Existing request"}).is_success
    result = viewer.post(
        "/team/login", data={"username": "user1", "password": PASS, "csrf_token": csrf, "next": link}
    )
    assert result.status_code == 200 and result.url.path == link
    assert "no-store" in result.headers["Cache-Control"]
    assert apple in result.text and google in result.text
    assert "invite/accept" not in result.text
    profile = viewer.get(BASE + "/dashboard").json()["data"]
    assert profile["user"] == 1 and profile["role"] == "Employee"
    assert profile["requests"][0]["title"] == "Existing request"
    assert len(session.exec(select(User)).all()) == 4
    monkeypatch.setattr(cfg, "team_mobile_pilot_user_id", 3)
    assert not owner.get("dashboard").json()["data"]["canShareApp"]
    for browser in (owner, viewer):
        page = browser.get("http://testserver/team/app")
        assert apple not in page.text and google not in page.text
    monkeypatch.setattr(cfg, "team_mobile_enabled", False)
    assert viewer.get(link).status_code == 404


def test_wifi_successes_do_not_charge_or_reset_failed_attempts(env):
    s, api = env
    first = s.get(User, 1)
    for uid in (5, 6):
        s.add(User(id=uid, username=f"user{uid}", role="employee", is_active=True,
                   password_hash=first.password_hash, password_salt=first.password_salt))
    s.commit()

    def wrong():
        with TestClient(api, base_url="http://testserver" + BASE + "/") as phone:
            csrf = phone.get("session").json()["csrf"]
            return phone.post("login", json={"username": "user1", "password": "wrong"},
                              headers={"X-CSRF-Token": csrf}).status_code

    assert wrong() == 401
    for uid in range(1, 7):
        assert client(env, uid).get("dashboard").is_success
    assert [wrong() for _ in range(5)] == [401, 401, 401, 401, 429]


def test_lost_session_release_and_installation_rebinding(env):
    from app.team.mobile import Installation
    s, api = env
    first, other = client(env), client(env, 2)
    install = "c" * 64

    def bind(phone, token):
        return phone.post("device", json=dict(enable=True, platform="ios", token=token * 64,
                                               installation=install))
    assert bind(first, "a").is_success
    assert bind(first, "b").is_success
    assert bind(other, "e").is_success
    assert s.exec(select(Device.user_id).where(Device.enabled == True)).all() == [2]
    anonymous = TestClient(api, base_url="http://testserver" + BASE + "/")
    assert anonymous.post("device/release", json={"installation": install}).status_code == 403
    anonymous.headers.update({"X-CSRF-Token": anonymous.get("session").json()["csrf"]})
    for key, count in (("d" * 64, 1), (install, 0), (install, 0)):
        assert anonymous.post("device/release", json={"installation": key}).json() == {"ok": True}
        s.expire_all()
        assert len(s.exec(select(Installation)).all()) == count
        assert len(s.exec(select(Device).where(Device.enabled == True)).all()) == count
    assert all(not d.encrypted for d in s.exec(select(Device)).all())


def test_fresh_login_retires_previous_registration_and_signals_renewal(env):
    s, api = env
    phone = client(env)
    installation = "c" * 64
    assert phone.post("device", json=dict(enable=True, platform="ios", token="a" * 64,
                                          installation=installation)).is_success
    uid = s.get(User, 1)
    uid.role = "manager"
    s.commit()
    dash = phone.get("dashboard").json()["data"]
    assert dash["renewPush"] and not dash["push"]
    other = TestClient(api, base_url="http://testserver" + BASE + "/")
    assert other.post("login", json={"username": "user2", "password": PASS, "installation": installation},
                      headers={"X-CSRF-Token": other.get("session").json()["csrf"]}).is_success
    s.expire_all()
    assert not s.exec(select(Device)).one().enabled


def test_pilot_failures_finish_before_expiry_with_safe_reason(env, monkeypatch):
    from app.team.mobile_transport import apple_result
    s, _ = env
    monkeypatch.setattr(get_settings(), "team_mobile_pilot_user_id", 3)
    phone = client(env, 3)
    register(phone)
    assert apple_result(410, b"") == "retire"
    assert apple_result(200, b"") == "accepted"
    for status, body, explanation in [
        (400, b'{"reason":"BadDeviceToken"}', "registration"),
        (403, b'{"reason":"secret-test-string"}', "credentials"),
        (503, b"", "15 minutes"),
        (429, b"", "limited"),
        (413, b"", "rejected")
    ]:
        if not phone.get("dashboard").json()["data"]["push"]:
            register(phone)
        assert phone.post("pilot/test", json={"kind": "pilot_clock"}).is_success
        job = s.exec(select(Push).order_by(Push.id.desc())).first()
        for _ in range(3):
            assert job.due.replace(tzinfo=UTC) < job.expires.replace(tzinfo=UTC)
            alerts.dispatch(s, job.id, job.due.replace(tzinfo=UTC) + timedelta(seconds=42),
                            lambda *_: apple_result(status, body))
            if job.state != "pending":
                break
        s.refresh(job)
        if status == 400:
            dashboard = phone.get("dashboard").json()["data"]
            assert not dashboard["push"] and explanation in dashboard["pushIssue"]
            register(phone)
        latest = phone.get("pilot/status").json()["tests"][0]
        assert latest["state"] == "failed" and explanation in latest["reason"]
        assert "secret-test-string" not in str(latest)
        assert latest["attempts"] == (3 if status == 429 else 1)


def test_uncertain_times_visible_but_never_scheduled(env):
    from datetime import datetime
    from zoneinfo import ZoneInfo

    s, _ = env
    for month, day, label in [(3, 14, "2:30 AM - 8 AM"), (11, 7, "1:30 AM - 8 AM"), (5, 9, "Opening team")]:
        now = datetime(2027, month, day, tzinfo=ZoneInfo("America/Los_Angeles"))
        add_shift(s, label, now.date())
        uncertain = []
        assert not shifts(s, 1, now, uncertain=uncertain)
        assert uncertain[0]["label"] == label
        assert not shifts(s, 1, now)


def test_logout_drops_install_even_if_phone_cookie_was_lost(env):
    s, _ = env
    first = client(env)
    install = "a" * 64
    assert first.post("device", json={"platform": "ios", "token": "c" * 64,
                                      "installation": install, "enable": True}).is_success
    fresh = client(env)
    assert fresh.post("logout", json={"installation": install}).is_success
    assert not fresh.get("session").json()["signed"]
    s.expire_all()
    assert not s.exec(select(Device)).one().enabled


def test_token_rejection_requires_renewal(env):
    s, _ = env
    phone = client(env)
    register(phone)
    alerts.schedule_change(s, 1)
    s.commit()
    job = s.exec(select(Push)).one()
    alerts.dispatch(s, job.id, team._portal_now() + timedelta(seconds=2), lambda *_: "apple_token")
    dash = phone.get("dashboard").json()["data"]
    assert not dash["push"] and dash["renewPush"] and "registration" in dash["pushIssue"]
    assert not s.exec(select(Device)).one().encrypted


def test_role_renewal_does_not_show_an_old_provider_outage(env, monkeypatch):
    s, _ = env
    monkeypatch.setattr(get_settings(), "team_mobile_pilot_user_id", 3)
    phone = client(env, 3)
    register(phone)
    assert phone.post("pilot/test", json={"kind": "pilot_clock"}).is_success
    job = s.exec(select(Push)).one()
    alerts.dispatch(s, job.id, team._portal_now() + timedelta(seconds=25), lambda *_: "apple_outage")
    user = s.get(User, 3)
    user.role = "manager"
    s.commit()
    dash = phone.get("dashboard").json()["data"]
    assert dash["renewPush"] and not dash["pushIssue"]
