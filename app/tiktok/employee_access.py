"""Opt-in pilot access by immutable Degen user ID."""
import os


def enabled():
    return os.getenv("TIKTOK_EMPLOYEE_ASSISTANT_ENABLED", "").lower() in {"1", "true", "on"}


def manager(user):
    return bool(user and user.is_active and user.role in {"admin", "manager"})


def allowed(user):
    listing_enabled = os.getenv("TIKTOK_LISTING_ASSISTANT_ENABLED", "true").lower() not in {"0", "false", "off"}
    if not enabled() or not listing_enabled or not user or not user.is_active:
        return False
    ids = os.getenv("TIKTOK_EMPLOYEE_ASSISTANT_USER_IDS", "").split(",")
    return manager(user) or str(user.id) in {value.strip() for value in ids if value.strip()}
