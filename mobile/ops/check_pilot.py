"""Read-only owner pilot diagnostics. Use from the app root in the same environment as the web service.

python -m mobile.ops.check_pilot
No credentials, phone registrations or staff details are emitted. Never sends a message.
"""

from __future__ import annotations

import os
from importlib.util import find_spec
from pathlib import Path

from sqlalchemy import inspect
from sqlmodel import Session

from app.auth import has_permission
from app.config import get_settings
from app.models import EmployeeProfile, User
from app.team.clockify import clockify_is_configured
from app.team.mobile import Delivery, Device, Push, Recipient, Reminder
from app.team.mobile_pilot import PilotAccount


def check(session, expected_username):
    cfg = get_settings()
    uid = cfg.team_mobile_pilot_user_id
    owner = session.get(User, uid) if uid else None
    matches = bool(expected_username and owner and owner.is_active and owner.username == expected_username)
    profile = session.get(EmployeeProfile, uid) if matches else None
    tables = inspect(session.get_bind())
    key_path = Path(os.getenv("OPS_APNS_KEY_PATH", ""))
    required = {
        "Mobile portal enabled": cfg.employee_portal_enabled and cfg.team_mobile_enabled,
        "Exact active owner": matches and cfg.mobile_allowed_for(uid),
        "Staff rollout and download links disabled": not cfg.team_mobile_all_staff
        and not cfg.team_mobile_ios_url
        and not cfg.team_mobile_android_url,
        "Owner may view schedule, hours and inbox": matches
        and all(
            has_permission(session, owner, "page." + resource)
            for resource in ("dashboard", "schedule", "hours", "announcements")
        ),
        "Mobile tables installed": all(
            tables.has_table(m.__tablename__)
            for m in (Device, Push, Delivery, Recipient, Reminder, PilotAccount)
        ),
        "Phone delivery enabled": cfg.team_mobile_push,
        "Apple production environment": os.getenv("OPS_APNS_ENV") == "production",
        "Apple team matches build": os.getenv("OPS_APNS_TEAM_ID") == "7689QG2HXQ",
        "Apple key configured": bool(os.getenv("OPS_APNS_KEY_ID"))
        and key_path.is_file()
        and os.access(key_path, os.R_OK),
        "Apple HTTP/2 dependencies": all(find_spec(pkg) is not None for pkg in ("h2", "httpcore", "jwt")),
    }
    optional = {
        "Automatic reminders enabled": cfg.team_mobile_reminders,
        "Live clock-out check linked": bool(
            profile and profile.clockify_user_id and clockify_is_configured(cfg)
        ),
    }
    return required, optional


def main():
    from app.db import engine

    username = input("Exact existing Ops username (no password) > ").strip()
    if not username:
        raise SystemExit("Specify the owner account to verify.")
    with Session(engine, autoflush=False) as session:
        required, optional = check(session, username)
    for name, passed in required.items():
        print("PASS" if passed else "BLOCKED", name)
    for name, passed in optional.items():
        print("PASS" if passed else "INACTIVE", name)
    print("Configuration checks only. Verify Apple acceptance and tap each test on the owner's phone.")
    return 0 if all(required.values()) else 1


if __name__ == "__main__":
    raise SystemExit(main())
