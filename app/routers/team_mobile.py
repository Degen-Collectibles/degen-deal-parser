"""First-party phone API. Existing Team sessions, permissions and mutations stay authoritative."""

from __future__ import annotations

from datetime import date, timedelta
from secrets import token_hex
from typing import Annotated, Literal
from urllib.parse import parse_qs, urlsplit
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Request, Response
from pydantic import BaseModel, Field, SecretStr
from sqlalchemy import update
from sqlmodel import Session, select

from ..auth import has_permission
from ..config import get_settings
from ..csrf import issue_token, require_csrf
from ..db import get_session
from ..models import AuditLog, SupplyRequest, TimeOffRequest, User, utcnow
from ..team import messaging, mobile_agent, mobile_pilot, shift_swaps
from ..team.mobile import (
    PILOT_ALERTS,
    Delivery,
    Device,
    Installation,
    Push,
    PushProblem,
    Recipient,
    account_epoch,
    active_device,
    digest,
    eligible,
    receiving_lead,
    shifts,
)
from ..team.mobile_access import mobile_tool_allowed
from ..team.mobile_alerts import PROVIDER_ERRORS, screen
from ..team.mobile_tools import directory
from ..team.pii import encrypt_pii
from ..team.team_notifications import notify_employee
from . import team, team_admin_supply, team_admin_timeoff, team_inbox, team_timeoff


def guard(response: Response):
    response.headers["Cache-Control"] = "no-store"
    if not get_settings().team_mobile_enabled:
        raise HTTPException(404)
    team._portal_or_404()


router = APIRouter(prefix="/team/mobile/v1", dependencies=[Depends(guard)])
protected = [Depends(require_csrf)]
Database = Annotated[Session, Depends(get_session)]


def staff(request: Request, session: Database):
    actor = getattr(request.state, "current_user", None)
    user = session.get(User, actor.id) if actor else None
    if not user or not user.is_active:
        raise HTTPException(401)
    if not get_settings().mobile_allowed_for(user.id) or not has_permission(session, user, "page.dashboard"):
        raise HTTPException(403)
    return user


CurrentStaff = Annotated[User, Depends(staff)]


def swap_access(user: CurrentStaff, session: Database):
    if not get_settings().team_mobile_swaps:
        raise HTTPException(404)
    if not shift_swaps.can_see(session, user):
        raise HTTPException(403)
    return user


SwapStaff = Annotated[User, Depends(swap_access)]


@router.get("/swaps")
def swap_board(user: SwapStaff, session: Database):
    return shift_swaps.Roster(session, user, team._portal_now()).view()


@router.post("/swaps", dependencies=protected)
def propose_swap(form: shift_swaps.Proposal, user: SwapStaff, session: Database):
    return shift_swaps.propose(session, user, team._portal_now(), form)


@router.post("/swaps/{key}", dependencies=protected)
def respond_to_swap(key: int, form: shift_swaps.Decision, user: SwapStaff, session: Database):
    return shift_swaps.decide(session, user, team._portal_now(), key, form.action)


@router.get("/session")
def mobile_session(request: Request):
    return {
        "ok": True,
        "signed": bool(getattr(request.state, "current_user", None)),
        "csrf": issue_token(request),
    }


class InstallInfo(BaseModel):
    installation: str | None = Field(default=None, pattern="^[0-9a-f]{64}$")


def detach_installation(session, installation, keep=None):
    if not installation:
        return
    link = session.get(Installation, digest(installation), with_for_update=True)
    if link and link.device_id != keep:
        phone = session.get(Device, link.device_id)
        if phone:
            phone.enabled, phone.encrypted = False, b""
        session.delete(link)
        session.flush()


@router.post("/device/release", dependencies=protected)
def release_installation(form: InstallInfo, session: Database):
    # Also usable after the signed session expires. Never reveal device
    # existence or permit reads, enrollment, or delivery with this capability.
    detach_installation(session, form.installation)
    session.commit()
    return {"ok": True}


class Login(InstallInfo):
    username: str = Field(min_length=1, max_length=250)
    password: SecretStr = Field(max_length=1024)


@router.post("/login", dependencies=protected)
async def mobile_login(request: Request, form: Login, session: Database):
    if getattr(request.state, "current_user", None):
        raise HTTPException(409, "Sign out before changing accounts.")
    result = await team.team_login_post(
        request,
        form.username,
        form.password.get_secret_value(),
        issue_token(request),
        None,
        session,
    )
    if result.status_code == 429:
        raise HTTPException(429)
    if not request.session.get("user_id"):
        raise HTTPException(401)
    if not get_settings().mobile_allowed_for(request.session["user_id"]):
        request.session.clear()
        raise HTTPException(403, "Phone access is limited to the pilot.")
    detach_installation(session, form.installation)
    session.commit()
    request.session.pop("ops_phone", None)
    request.session["ops_app_user"] = request.session["user_id"]
    return {"ok": True, "csrf": issue_token(request)}


def disconnect(request, session):
    key = request.session.pop("ops_phone", None)
    phone = session.get(Device, key) if key else None
    if phone and phone.user_id == request.session.get("user_id"):
        phone.enabled = False
        phone.encrypted = b""
        session.add(phone)


def disconnect_on_web_logout(request):
    from ..db import managed_session

    with managed_session() as session:
        disconnect(request, session)
        session.commit()


@router.post("/logout", dependencies=protected)
def mobile_logout(request: Request, session: Database, form: InstallInfo | None = None):
    if form:
        detach_installation(session, form.installation)
    disconnect(request, session)
    session.commit()
    request.session.clear()
    return {"ok": True}


class Registration(InstallInfo):
    enable: bool
    platform: Literal["android", "ios"] | None = None
    token: SecretStr | None = None


@router.post("/device", dependencies=protected)
def device(
    request: Request,
    form: Registration,
    user: CurrentStaff,
    session: Database,
):
    if not form.enable:
        detach_installation(session, form.installation)
        disconnect(request, session)
        session.commit()
        return {"ok": True}
    if not eligible(session, user) or not get_settings().team_mobile_push:
        raise HTTPException(409, "Phone alerts are not enabled yet.")
    token = form.token.get_secret_value() if form.token else ""
    if not form.platform or not 32 <= len(token) <= 4096 or not token.isascii() or not token.isprintable():
        raise HTTPException(422, "Invalid device registration.")
    if form.platform == "ios" and not all(c in "abcdef0123456789ABCDEF" for c in token):
        raise HTTPException(422, "Invalid device registration.")
    hashed = digest(form.platform + ":" + token)
    row = session.exec(select(Device).where(Device.token_hash == hashed)).first()
    if row and row.user_id != user.id:
        # Never carry over previously queued messages when a phone changes accounts.
        row.enabled, row.encrypted, row.token_hash = False, b"", "retired:" + row.id
        session.add(row)
        session.flush()
        row = None
    if not row or request.session.get("ops_phone") != row.id:
        disconnect(request, session)
    if not row:
        row = Device(user_id=user.id, platform=form.platform, token_hash=hashed)
    row.encrypted = encrypt_pii(token)
    row.enabled = True
    row.epoch = account_epoch(user)
    # A credential-bound push lease must not outlive an idle login.
    row.expires = utcnow() + timedelta(seconds=get_settings().session_max_age_seconds)
    session.add(row)
    if form.installation:
        session.flush()
        detach_installation(session, form.installation, keep=row.id)
        previous = session.exec(select(Installation).where(Installation.device_id == row.id)).first()
        key = digest(form.installation)
        if previous and previous.key != key:
            session.delete(previous)
            session.flush()
        if not session.get(Installation, key):
            session.add(Installation(key=key, device_id=row.id))
    session.commit()
    request.session["ops_phone"] = row.id
    return {"ok": True}


def screen_for(path):
    value = screen(path)
    return value if value != "inbox" else ""


def list_shipments(session, user, lead):
    stmt = select(Delivery)
    if not lead:
        stmt = stmt.join(Recipient).where(Recipient.user_id == user.id)
    rows = session.exec(stmt.order_by(Delivery.day.desc(), Delivery.id.desc()).limit(100))
    return [
        {
            "id": r.id,
            "title": r.title,
            "day": r.day,
            "detail": r.detail,
            "version": r.version,
            "status": r.status,
        }
        for r in rows
    ]


@router.get("/dashboard")
def dashboard(request: Request, user: CurrentStaff, session: Database):
    now = team._portal_now()
    today = now.date()
    nav = team._nav_context(session, user)
    names = {row["name"] for row in nav["nav_items"]}
    pages = ["home", "more"] + [p for p in ("schedule", "hours", "inbox") if p in names]
    actions, requests, inbox, queue, people = [], [], [], [], []
    cache = {}
    lead = receiving_lead(session, user)
    if get_settings().team_mobile_agent and user.role in messaging.ROLES:
        actions.append("agent")
        if manager_agent_enabled(user):
            actions.append("managerAgent")
    if "inbox" in pages and messaging.allowed(session, user):
        actions.append("messages")
    if get_settings().team_mobile_swaps and "schedule" in pages and shift_swaps.can_see(session, user):
        actions.append("swaps")
    if eligible(session, user):
        pages.append("shipments")
    if lead:
        actions.append("shipments")
        people = [
            {"id": u.id, "name": u.display_name or u.username}
            for u in session.exec(select(User).where(User.is_active == True).order_by(User.display_name))
            if get_settings().mobile_allowed_for(u.id)
            and has_permission(session, u, "page.dashboard", cache=cache)
            and has_permission(session, u, "page.announcements", cache=cache)
        ]
    if "inbox" in pages:
        box = team_inbox._inbox_view_model(session, user, nav["inbox_kinds"])
        for row in box["rows"]:
            note = {k: row.get(k) for k in ("key", "kind", "title", "snippet", "when_label", "unread")}
            href = row.get("href") or "/team/inbox"
            note["href"] = href if mobile_tool_allowed(user.role, href) else "/team/inbox"
            note["page"] = screen_for(note["href"])
            inbox.append(note)
    hours, clock = None, "Unavailable"
    if "hours" in pages:
        week = team.employee_week_hours(session, user, today=today)
        if week["linked"] and not week["error"]:
            state = team._clock_status_from_week(week, today=today)
            clock = "On break" if state["on_break"] else "Clocked in" if state["running"] else "Off the clock"
            hours = [
                {"day": r["day"], "seconds": r["work_seconds"]} for r in week["days"] if r["day"] <= today
            ]

    if names.intersection({"time-off", "supply"}):
        pages.append("requests")
    for title, name, model, key in (
        ("time-off", "timeoff", TimeOffRequest, "action.timeoff.submit"),
        ("supply", "supply", SupplyRequest, "action.supply_request.submit"),
    ):
        if title in names:
            if has_permission(session, user, key):
                actions.append(name)
            rows = session.exec(
                select(model)
                .where(model.submitted_by_user_id == user.id)
                .order_by(model.created_at.desc())
                .limit(25)
            )
            for row in rows:
                requests.append(
                    {
                        "id": row.id,
                        "kind": name,
                        "values": (
                            {
                                "start_date": row.start_date,
                                "end_date": row.end_date,
                                "reason": row.reason,
                            }
                            if name == "timeoff"
                            else {
                                "title": row.title,
                                "description": row.description,
                                "urgency": row.urgency,
                            }
                        ),
                        "notes": row.decision_notes if name == "timeoff" else row.notes,
                        "title": "Time off" if name == "timeoff" else row.title,
                        "detail": f"{row.start_date} – {row.end_date}"
                        if name == "timeoff"
                        else row.description[:90],
                        "status": row.status,
                    }
                )
        if user.role in ("manager", "admin", "reviewer") and has_permission(
            session, user, f"admin.{name}.view"
        ):
            count = session.exec(select(model.id).where(model.status == "submitted")).all()
            if count:
                queue.append(
                    {
                        "title": "Time off" if name == "timeoff" else "Supplies",
                        "detail": f"{len(count)} pending",
                        "kind": name,
                        "href": f"/team/admin/{name}",
                    }
                )
    tools = directory(session, user, nav, cache)
    device = active_device(session, user, request.session.get("ops_phone"), utcnow())
    push_issue = ""
    if not device and request.session.get("ops_phone"):
        prior = session.get(Device, request.session["ops_phone"])
        if prior and not prior.enabled and prior.user_id == user.id and prior.epoch == account_epoch(user):
            last = session.exec(
                select(Push)
                .where(Push.device_id == prior.id, Push.user_id == user.id,
                       Push.state.in_(("failed", "retired", "accepted", "opened")))
                .order_by(Push.id.desc())
            ).first()
            if last and last.state == "retired":
                push_issue = "This phone registration expired. Enable alerts again."
            elif last and last.state == "failed":
                problem = session.get(PushProblem, last.id)
                if problem and problem.reason == PROVIDER_ERRORS["apple_token"]:
                    push_issue = problem.reason
    uncertain = []
    roster = shifts(session, user.id, now, uncertain=uncertain) if "schedule" in pages else []
    return {
        "ok": True,
        "data": {
            "name": user.display_name or user.username,
            "user": user.id,
            "role": user.role.capitalize(),
            "pages": pages,
            "actions": actions,
            "today": today,
            "now": now,
            "hours": hours,
            "clock": clock,
            "people": people,
            "inbox": inbox,
            "queue": queue,
            "requests": requests,
            "tools": tools,
            "messageUnread": messaging.unread(session, 0, user.id) if "messages" in actions else 0,
            "shifts": roster,
            "unconfirmedShifts": sorted(uncertain, key=lambda row: row["day"]),
            "pushIssue": push_issue,
            "renewPush": bool(request.session.get("ops_phone") and not device),
            "shipments": list_shipments(session, user, lead) if "shipments" in pages else [],
            "ownerPilot": get_settings().team_mobile_pilot_user_id == user.id,
            "canShareApp": bool(
                user.role == "admin"
                and has_permission(session, user, "admin.invites.issue")
                and team._staff_downloads(get_settings())
            ),
            "pushReady": bool(get_settings().team_mobile_push and eligible(session, user)),
            "push": bool(device and get_settings().team_mobile_push and eligible(session, user)),
        },
    }


class Read(BaseModel):
    key: str = Field(max_length=200)
    kind: str = Field(max_length=30)


@router.post("/read", dependencies=protected)
def mark_read(
    request: Request,
    form: Read,
    user: CurrentStaff,
    session: Database,
):
    return team_inbox.team_inbox_read(request, form.kind, form.key, session)


@router.post("/read-all", dependencies=protected)
def read_all(request: Request, user: CurrentStaff, session: Database):
    result = team_inbox.team_inbox_read_all(request, "", session)
    if result.status_code != 303 or not result.headers.get("location", "").startswith("/team/inbox"):
        raise HTTPException(403)
    return {"ok": True}


class Supply(BaseModel):
    title: str = Field(min_length=1, max_length=200)
    description: str = Field(default="", max_length=4000)
    urgency: Literal["low", "normal", "high"] = "normal"


class Leave(BaseModel):
    start_date: date
    end_date: date
    reason: str = Field(default="", max_length=2000)


def submitted(result):
    if result.status_code != 303:
        raise HTTPException(
            result.status_code if result.status_code >= 400 else 409,
            "Request was not saved.",
        )
    target = urlsplit(result.headers["location"])
    params = parse_qs(target.query)
    if target.path != "/team/requests" or "error" in params or "flash" not in params:
        raise HTTPException(422, params.get("error", ["Check the request details."])[0])
    return {"ok": True}


@router.post("/timeoff", dependencies=protected)
async def timeoff(
    request: Request,
    form: Leave,
    user: CurrentStaff,
    session: Database,
):
    if not has_permission(session, user, "page.timeoff"):
        raise HTTPException(403)
    return submitted(
        await team_timeoff.team_timeoff_post(
            request,
            form.start_date.isoformat(),
            form.end_date.isoformat(),
            form.reason,
            session,
        )
    )


@router.post("/supply", dependencies=protected)
async def supply(
    request: Request,
    form: Supply,
    user: CurrentStaff,
    session: Database,
):
    if not has_permission(session, user, "page.supply_requests"):
        raise HTTPException(403)
    return submitted(
        await team.team_supply_post(request, form.title, form.description, form.urgency, session)
    )


@router.post("/timeoff/{item_id}/edit", dependencies=protected)
async def edit_leave(
    request: Request,
    item_id: int,
    form: Leave,
    user: CurrentStaff,
    session: Database,
):
    if not has_permission(session, user, "page.timeoff"):
        raise HTTPException(403)
    return submitted(
        await team_timeoff.team_timeoff_edit(
            request,
            item_id,
            form.start_date.isoformat(),
            form.end_date.isoformat(),
            form.reason,
            session,
        )
    )


@router.post("/supply/{item_id}/edit", dependencies=protected)
async def edit_supply(
    request: Request,
    item_id: int,
    form: Supply,
    user: CurrentStaff,
    session: Database,
):
    if not has_permission(session, user, "page.supply_requests"):
        raise HTTPException(403)
    return submitted(
        await team_timeoff.team_supply_edit(
            request, item_id, form.title, form.description, form.urgency, session
        )
    )


@router.post("/{kind}/{item_id}/cancel", dependencies=protected)
async def cancel_request(
    request: Request,
    kind: Literal["timeoff", "supply"],
    item_id: int,
    user: CurrentStaff,
    session: Database,
):
    if not has_permission(session, user, team_timeoff.PAGE_KEYS[kind]):
        raise HTTPException(403)
    cancel = team_timeoff.team_timeoff_cancel if kind == "timeoff" else team_timeoff.team_supply_cancel
    return submitted(await cancel(request, item_id, session))


class Shipment(BaseModel):
    id: int = Field(default=0, ge=0)
    version: int = Field(default=0, ge=0)
    title: str = Field(min_length=1, max_length=100)
    day: date
    detail: str = Field(default="", max_length=300)
    people: list[int] = Field(default_factory=list, max_length=200)
    status: Literal["expected", "arrived", "cancelled"] = "expected"


@router.post("/shipment", dependencies=protected)
def shipment(form: Shipment, user: CurrentStaff, session: Database):
    if not receiving_lead(session, user):
        raise HTTPException(403)
    if not form.title.strip():
        raise HTTPException(422, "Enter a shipment name.")
    values = {"title": form.title.strip(), "day": form.day, "detail": form.detail, "status": form.status}
    if not form.id:
        ids = set(form.people)
        if (
            form.status != "expected"
            or not ids
            or any(not eligible(session, session.get(User, uid)) for uid in ids)
        ):
            raise HTTPException(422, "Choose active staff to notify.")
        row = Delivery(created_by=user.id, **values)
        session.add(row)
        session.flush()
        delivery_id = row.id
        for uid in ids:
            session.add(Recipient(delivery_id=delivery_id, user_id=uid))
    else:
        delivery_id = form.id
        changed = session.exec(
            update(Delivery)
            .where(
                Delivery.id == delivery_id,
                Delivery.version == form.version,
                Delivery.status == "expected",
            )
            .values(**values, version=form.version + 1)
        )
        if changed.rowcount != 1:
            raise HTTPException(409, "This delivery changed. Refresh to see the latest status.")
        ids = set(session.exec(select(Recipient.user_id).where(Recipient.delivery_id == delivery_id)))
    session.add(
        AuditLog(
            actor_user_id=user.id,
            action="team.delivery.update",
            resource_key=f"delivery.{delivery_id}",
            details_json=form.model_dump_json(exclude={"detail", "people", "title"}),
        )
    )
    for uid in ids:
        if eligible(session, session.get(User, uid)):
            notify_employee(
                session,
                user_id=uid,
                actor_user_id=user.id,
                kind="shipment",
                title=f"Delivery {form.status}",
                body=f"{form.title} · {form.day}",
                link_path="/team/mobile/v1/shipments",
                send_text=False,
            )
    session.commit()
    return {"ok": True, "id": delivery_id}


@router.get("/shipments")
def shipment_web(request: Request, session: Database):
    """Shared notification links should work from the Team website as well."""
    denial, user = team._require_employee(request, session, resource_key="page.dashboard")
    if denial:
        return denial
    if not eligible(session, user):
        raise HTTPException(403)
    return team.templates.TemplateResponse(
        request,
        "team/shipments.html",
        {
            "request": request,
            "title": "Incoming shipments",
            "active": "inbox",
            "current_user": user,
            "csrf_token": issue_token(request),
            "shipments": list_shipments(session, user, receiving_lead(session, user)),
            **team._nav_context(session, user),
        },
    )


RequestKind = Literal["supply", "timeoff"]


def queue_access(session, user, kind, *, decide=False):
    if (
        user.role not in ("manager", "admin", "reviewer")
        or not has_permission(session, user, f"admin.{kind}.view")
        or (decide and not has_permission(session, user, f"admin.{kind}.approve"))
    ):
        raise HTTPException(403)
    return SupplyRequest if kind == "supply" else TimeOffRequest


@router.get("/queue/{kind}")
def pending_requests(kind: RequestKind, user: CurrentStaff, session: Database):
    model = queue_access(session, user, kind)
    rows = session.exec(
        select(model, User)
        .join(User, User.id == model.submitted_by_user_id)
        .where(model.status == "submitted")
        .order_by(model.created_at, model.id)
        .limit(50)
    ).all()
    return {
        "ok": True,
        "decide": has_permission(session, user, f"admin.{kind}.approve"),
        "rows": [
            {
                "id": row.id,
                "version": row.updated_at.isoformat(),
                "name": person.display_name or person.username,
                "title": row.title if kind == "supply" else f"{row.start_date} – {row.end_date}",
                "detail": row.description if kind == "supply" else row.reason,
                "urgency": row.urgency if kind == "supply" else "",
            }
            for row, person in rows
        ],
    }


class Decision(BaseModel):
    version: str = Field(min_length=1, max_length=50)
    decision: Literal["approve", "deny"]
    notes: str = Field(default="", max_length=2000)


@router.post("/queue/{kind}/{item_id}", dependencies=protected)
async def decide_request(
    request: Request, kind: RequestKind, item_id: int, form: Decision, user: CurrentStaff, session: Database
):
    model = queue_access(session, user, kind, decide=True)
    row = session.exec(select(model).where(model.id == item_id).with_for_update()).first()
    if not row or row.status != "submitted" or row.updated_at.isoformat() != form.version:
        raise HTTPException(409, "Request changed. Reopen the queue to review the latest version.")
    if kind == "timeoff":
        handler = (
            team_admin_timeoff.admin_timeoff_approve
            if form.decision == "approve"
            else team_admin_timeoff.admin_timeoff_deny
        )
        result = await handler(request, item_id, form.notes, issue_token(request), session)
    elif form.decision == "approve":
        result = await team_admin_supply.admin_supply_approve(request, item_id, session)
    else:
        result = await team_admin_supply.admin_supply_deny(request, item_id, form.notes, session)
    target = urlsplit(result.headers.get("location", ""))
    params = parse_qs(target.query)
    if (
        result.status_code != 303
        or target.path != f"/team/admin/{kind}"
        or "error" in params
        or not params.get("flash")
    ):
        raise HTTPException(409, "Could not confirm the decision. Refresh the queue.")
    return {"ok": True}


class TestAlert(BaseModel):
    model_config = {"extra": "forbid"}
    kind: Literal["pilot_upcoming", "pilot_change", "pilot_clock", "pilot_shipment", "pilot_message", "pilot_swap"]


class Receipt(BaseModel):
    receipt: str = Field(pattern=r"^[a-f0-9]{32}$")


def pilot_phone(request: Request, session: Database, user: CurrentStaff):
    cfg = get_settings()
    if not cfg.team_mobile_push or cfg.team_mobile_pilot_user_id != user.id or not eligible(session, user):
        raise HTTPException(403)
    current = active_device(session, user, request.session.get("ops_phone"), utcnow())
    if not current:
        raise HTTPException(409, "Enable notifications on this phone first.")
    return current


PilotPhone = Annotated[Device, Depends(pilot_phone)]


@router.post("/pilot/test", dependencies=protected)
def send_test(form: TestAlert, phone: PilotPhone, session: Database, user: CurrentStaff):
    from ..rate_limit import check

    label, target = PILOT_ALERTS[form.kind]
    if form.kind == "pilot_message" and not messaging.allowed(session, user):
        raise HTTPException(403)
    if form.kind == "pilot_swap" and not get_settings().team_mobile_swaps:
        raise HTTPException(403)
    if target in ("schedule", "hours") and not has_permission(session, user, "page." + target):
        raise HTTPException(403)
    if not check("ops-phone-test:" + str(user.id), max_requests=10, window_seconds=600):
        raise HTTPException(429)
    now = utcnow()
    # A single explicit, delayed push. Do not write to a real roster, inbox, shipment or timecard.
    job = Push(
        device_id=phone.id,
        user_id=user.id,
        kind=form.kind,
        screen=target,
        guard=token_hex(16),
        due=now + timedelta(seconds=10),
        expires=now + timedelta(minutes=5),
    )
    session.add(job)
    session.commit()
    return {"ok": True, "label": label, "state": job.state}


@router.get("/pilot/status")
def test_status(phone: PilotPhone, session: Database):
    jobs = session.exec(
        select(Push)
        .where(Push.device_id == phone.id, Push.user_id == phone.user_id, Push.kind.in_(tuple(PILOT_ALERTS)))
        .order_by(Push.id.desc())
        .limit(8)
    ).all()
    problems = {
        row.push_id: row.reason
        for row in session.exec(
            select(PushProblem).where(PushProblem.push_id.in_([job.id for job in jobs]))
        )
    }
    now = utcnow()
    return {
        "ok": True,
        "platform": phone.platform,
        "tests": [
            {
                "label": PILOT_ALERTS[job.kind][0],
                "state": "expired"
                if job.state == "pending" and job.expires.replace(tzinfo=now.tzinfo) <= now
                else job.state,
                "queued": job.queued.replace(tzinfo=now.tzinfo).isoformat(),
                "attempts": job.attempts,
                "reason": problems.get(job.id, "") if job.state in {"pending", "failed"} else "",
            }
            for job in jobs
        ],
    }


@router.post("/pilot/opened", dependencies=protected)
def opened_test(form: Receipt, phone: PilotPhone, session: Database):
    row = session.exec(
        select(Push).where(
            Push.device_id == phone.id,
            Push.user_id == phone.user_id,
            Push.kind.in_(tuple(PILOT_ALERTS)),
            Push.guard == form.receipt,
        )
    ).first()
    if not row:
        raise HTTPException(404)
    if row.state not in {"accepted", "opened"}:
        raise HTTPException(409, "Provider confirmation pending.")
    row.state = "opened"
    session.add(row)
    session.commit()
    return {"ok": True}


# Only authenticated owners can enter the private test team. This router has no
# route for external services, native device changes or live portal mutations.
def pilot_owner(user: CurrentStaff):
    if get_settings().team_mobile_pilot_user_id != user.id:
        raise HTTPException(403)
    return user.id


OwnerID = Annotated[int, Depends(pilot_owner)]


@router.post("/pilot/accounts", dependencies=protected)
def test_accounts(session: Database, owner: OwnerID):
    return {"ok": True, "accounts": mobile_pilot.create_team(session, owner)}


def test_team(role: mobile_pilot.Role, session: Database, owner: OwnerID):
    return mobile_pilot.TestTeam(session, owner, role, team._portal_now())


TestAccount = Annotated[mobile_pilot.TestTeam, Depends(test_team)]
sandbox = APIRouter(prefix="/pilot/roles/{role}")


def practice(account: TestAccount):
    from ..team.mobile_practice import Practice

    return Practice(account)


@sandbox.get("/swaps")
def preview_swaps(account: TestAccount):
    return practice(account).view()


@sandbox.post("/swaps", dependencies=protected)
def preview_offer(form: shift_swaps.Proposal, account: TestAccount):
    return practice(account).propose(form)


@sandbox.post("/swaps/{key}", dependencies=protected)
def preview_decide(key: int, form: shift_swaps.Decision, account: TestAccount):
    return practice(account).decide(key, form.action)


@sandbox.get("/dashboard")
def test_dashboard(account: TestAccount):
    result = account.dashboard(team._nav_context(account.session, account.actor))
    data = result["data"]
    if get_settings().team_mobile_swaps and "schedule" in data["pages"] and account.allowed("page.schedule"):
        data["actions"].append("swaps")
        data["shifts"] = practice(account).mine
    if get_settings().team_mobile_agent:
        data["actions"].append("agent")
    if get_settings().team_mobile_messages and "inbox" in data["pages"] and account.allowed("page.announcements"):
        data["actions"].append("messages")
        data["messageUnread"] = messaging.unread(account.session, account.accounts[account.role].owner_id, account.actor.id)
    return result


@sandbox.get("/queue/{kind}")
def test_pending(kind: RequestKind, account: TestAccount):
    queue_access(account.session, account.actor, kind)
    return account.pending(kind)


@sandbox.post("/queue/{kind}/{item_id}", dependencies=protected)
def test_decision(kind: RequestKind, item_id: int, form: Decision, account: TestAccount):
    queue_access(account.session, account.actor, kind, decide=True)
    return account.decide(kind, item_id, form)


@sandbox.post("/read", dependencies=protected)
def test_read(form: Read, account: TestAccount):
    return account.read(form.key)


@sandbox.post("/read-all", dependencies=protected)
def test_read_all(account: TestAccount):
    return account.read()


@sandbox.post("/shipment", dependencies=protected)
def test_shipment(form: Shipment, account: TestAccount):
    return account.shipment(form)


@sandbox.post("/timeoff", dependencies=protected)
@sandbox.post("/timeoff/{item_id}/edit", dependencies=protected)
def test_leave(form: Leave, account: TestAccount, item_id: int | None = None):
    return account.request("timeoff", form.model_dump(mode="json"), item_id)


@sandbox.post("/supply", dependencies=protected)
@sandbox.post("/supply/{item_id}/edit", dependencies=protected)
def test_supply(form: Supply, account: TestAccount, item_id: int | None = None):
    return account.request("supply", form.model_dump(mode="json"), item_id)


@sandbox.post("/{kind}/{item_id}/cancel", dependencies=protected)
def test_cancel(kind: RequestKind, item_id: int, account: TestAccount):
    return account.request(kind, item_id=item_id)


def manager_agent_enabled(user):
    if not get_settings().team_mobile_agent:
        return False
    from .tiktok_listing_assistant import manager_chat_enabled

    return manager_chat_enabled(user)


def agent_manager(user: CurrentStaff):
    if not manager_agent_enabled(user):
        raise HTTPException(403)
    return user


ManagerAgent = Annotated[User, Depends(agent_manager)]


@router.post("/agent/help", dependencies=protected)
def team_answers(form: mobile_agent.Question, user: CurrentStaff, session: Database):
    return mobile_agent.help_answer(session, user, form, team._portal_now())


@sandbox.post("/agent/help", dependencies=protected)
def preview_answers(form: mobile_agent.Question, account: TestAccount):
    sample = account.dashboard(team._nav_context(account.session, account.actor))[
        "data"
    ]
    if get_settings().team_mobile_swaps and "schedule" in sample["pages"] and account.allowed("page.schedule"):
        sample["board"] = practice(account)
        sample["shifts"] = sample["board"].mine
    return mobile_agent.help_answer(
        account.session, account.actor, form, account.now, sample=sample
    )


@router.get("/agent")
def agent_history(user: ManagerAgent, session: Database):
    from ..tiktok import shop_chat

    return {"ok": True, "rows": shop_chat.conversations(session, user.id, user)}


def agent_result(state):
    return {
        "ok": True,
        "version": state["version"],
        "turns": [
            {"question": turn["question"], "answer": turn["answer"]}
            for turn in state["turns"]
        ],
    }


@router.get("/agent/{key}")
def open_agent(key: UUID, user: ManagerAgent, session: Database):
    from ..tiktok import shop_chat

    state = shop_chat.transcript(session, user.id, key)
    shop_chat.check_access(state, user)
    if not state["turns"]:
        raise HTTPException(404, "Conversation unavailable.")
    return agent_result(state)


class AgentTurn(BaseModel):
    conversation: UUID
    request_id: UUID
    version: int = Field(ge=0)
    message: str = Field(min_length=1, max_length=3500)


@router.post("/agent/ask", dependencies=protected)
def ask_agent(form: AgentTurn, user: ManagerAgent, session: Database):
    from ..tiktok import shop_chat

    # Restrict phone turns to existing read-only tools. Never accept client-selected tools.
    tools = shop_chat.MANAGER_TOOLS - {"inventory", "products", "prepare_draft"}
    turn = shop_chat.Turn(**form.model_dump())
    return agent_result(
        shop_chat.respond(session, user.id, turn, user=user, narrow_to=tools)
    )


def chat_session(user: CurrentStaff, session: Database):
    return messaging.enabled(session, user)


def test_chat(account: TestAccount):
    return messaging.Chat.sandbox(account)


def install_messages(target, context):
    dependency = Depends(context)

    @target.get("/messages")
    def chat_index(chat=dependency):
        return chat.index()

    @target.get("/messages/status")
    def message_status(chat=dependency):
        return {"ok": True, "unread": messaging.unread(chat.s, chat.space, chat.uid)}

    @target.get("/messages/{room}")
    def history(room: str, before: int | None = None, chat=dependency):
        return chat.history(room, before)

    @target.post("/messages/send", dependencies=protected)
    def send_message(form: messaging.Send, chat=dependency):
        return chat.send(form)

    @target.post("/messages/{room}/read", dependencies=protected)
    def seen(room: str, form: messaging.Seen, chat=dependency):
        return chat.seen(room, form.through)

    @target.post("/messages/{room}/leave", dependencies=protected)
    def leave(room: str, chat=dependency):
        return chat.leave(room)


install_messages(router, chat_session)
install_messages(sandbox, test_chat)

router.include_router(sandbox)
