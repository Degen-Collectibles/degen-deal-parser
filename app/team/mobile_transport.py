"""Optional staff push adapters. Never include the inbox text or recipient in a payload."""

from __future__ import annotations

import os
import time
from datetime import UTC
from functools import lru_cache
from pathlib import Path

import httpx
import jwt

from .mobile import PILOT_ALERTS
from .pii import decrypt_pii

TITLE = "Degen Ops"
BODY = "You have a team update. Open the app for details."


def content(job):
    if job.kind in PILOT_ALERTS:
        label, target = PILOT_ALERTS[job.kind]
        route = {"screen": target, "pilotReceipt": job.guard}
        if job.kind == "pilot_message":
            route["view"] = "messages"
        if job.kind == "pilot_swap":
            route["view"] = "swaps"
        return f"Test · {label}", route
    if job.kind == "team_message":
        return "New message in Degen Ops", {"screen": "inbox", "view": "messages", "room": job.guard.partition(":")[0]}
    if job.kind == "shift_swap":
        return BODY, {"screen": "schedule", "view": "swaps"}
    return BODY, {"screen": job.screen}


@lru_cache(maxsize=2)
def _apple_jwt(window):
    return jwt.encode(
        {"iss": os.environ["OPS_APNS_TEAM_ID"], "iat": int(time.time())},
        Path(os.environ["OPS_APNS_KEY_PATH"]).read_bytes(),
        algorithm="ES256",
        headers={"kid": os.environ["OPS_APNS_KEY_ID"]},
    )


def _apple(token, job, ttl):
    host = {
        "sandbox": "api.sandbox.push.apple.com",
        "production": "api.push.apple.com",
    }[os.environ["OPS_APNS_ENV"]]
    # Never log APNs request URLs. They include the device registration.
    import json
    import ssl

    import h2  # noqa: F401
    import httpcore

    headers = {
        "authorization": "bearer " + _apple_jwt(int(time.time()) // 2400),
        "apns-topic": "com.degencollectibles.ops",
        "apns-push-type": "alert",
        "apns-collapse-id": str(job.id),
        "apns-expiration": str(int(time.time()) + ttl),
    }
    message, data = content(job)
    body = {
        "aps": {"alert": {"title": TITLE, "body": message}, "sound": "default"},
        **data,
    }
    with httpcore.ConnectionPool(ssl_context=ssl.create_default_context(), http1=False, http2=True) as pool:
        r = pool.request(
            "POST",
            f"https://{host}/3/device/{token}",
            headers=headers,
            content=json.dumps(body).encode(),
            extensions={"timeout": {"connect": 5, "read": 8, "write": 5, "pool": 5}},
        )
    return apple_result(r.status, r.content)


def apple_result(status, body):
    """Map provider responses to safe codes. Never persist the raw body."""
    import json

    if status == 200:
        return "accepted"
    if status == 410:
        return "retire"
    if status == 429:
        return "apple_busy"
    if status >= 500:
        return "apple_outage"
    try:
        reason = json.loads(body).get("reason")
    except (ValueError, AttributeError, TypeError):
        reason = None
    if reason in ("BadDeviceToken", "DeviceTokenNotForTopic"):
        return "apple_token"
    if status in (401, 403):
        return "apple_auth"
    return "apple_request"


@lru_cache(maxsize=1)
def _google():
    from google.oauth2 import service_account

    return service_account.Credentials.from_service_account_file(
        os.environ["OPS_FCM_SERVICE_ACCOUNT_FILE"],
        scopes=["https://www.googleapis.com/auth/firebase.messaging"],
    )


def _android(token, job, ttl):
    message, data = content(job)
    credentials = _google()
    if not credentials.valid:
        from google.auth.transport.requests import Request

        credentials.refresh(Request())
    response = httpx.post(
        f"https://fcm.googleapis.com/v1/projects/{credentials.project_id}/messages:send",
        headers={"Authorization": "Bearer " + credentials.token},
        timeout=8,
        json={
            "message": {
                "token": token,
                "data": data,
                "notification": {"title": TITLE, "body": message},
                "android": {"ttl": f"{ttl}s", "notification": {"tag": str(job.id)}},
            }
        },
    )
    if response.status_code == 404 and any(
        d.get("errorCode") == "UNREGISTERED" for d in response.json().get("error", {}).get("details", [])
    ):
        return "retire"
    return "accepted" if response.is_success else "retry"


def send(device, job):

    from ..config import get_settings

    cfg = get_settings()
    if not (cfg.employee_portal_enabled and cfg.team_mobile_enabled and cfg.team_mobile_push):
        raise RuntimeError("Phone delivery is disabled")
    if device.user_id != job.user_id or device.id != job.device_id or not cfg.mobile_allowed_for(job.user_id):
        raise RuntimeError("Phone delivery is disabled for this account")
    if job.kind in PILOT_ALERTS and cfg.team_mobile_pilot_user_id != job.user_id:
        raise RuntimeError("Pilot delivery is disabled")
    token = decrypt_pii(device.encrypted)
    ttl = max(0, int(job.expires.replace(tzinfo=UTC).timestamp() - time.time()))
    if not token or not ttl:
        raise ValueError("Missing registration or expired job")
    return {"ios": _apple, "android": _android}[device.platform](token, job, ttl)
