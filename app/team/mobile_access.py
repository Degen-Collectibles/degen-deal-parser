"""Phone-only limits. Existing web authorization must still allow every action."""

from posixpath import normpath
from urllib.parse import unquote, urlsplit


# The site keeps these tools. On phones also cover shortcuts, scanners, product
# stock editors, admin queues and links from older inbox messages.
UNAVAILABLE = (
    "/inventory", "/degen_eye", "/degen-eye", "/buylist", "/team/buylist",
    "/team/admin/buylist", "/team/tools/inventory", "/team/tools/degen-eye",
    "/tiktok/products", "/team/agent",  # shared product/stock editor
)
ADMIN_TOOLS = (
    "/team/admin/permissions", "/team/admin/sms", "/team/admin/invites",
    "/team/admin/password-reset-requests", "/team/admin/employees/pay-rates",
    "/team/admin/payroll", "/admin", "/finance", "/reports", "/ledger",
    "/bookkeeping", "/ops-log", "/status", "/status.json", "/tiktok/streamer/config",
    "/dashboard", "/deals", "/review", "/review-table", "/table", "/messages",
    "/shopify/orders", "/tiktok/orders", "/tiktok/analytics", "/tiktok/clients",
    "/loyalty",
)


def within(path, prefixes):
    return any(path == prefix or path.startswith(prefix + "/") for prefix in prefixes)


def mobile_tool_allowed(role, href):
    """Only narrow existing access. Never use this in place of route checks."""
    if not href.startswith("/") or href.startswith("//") or "\\" in href:
        return False
    path = normpath("/" + unquote(urlsplit(href).path).lstrip("/")).lower()
    if within(path, UNAVAILABLE):
        return False
    if role in ("employee", "manager") and within(path, ADMIN_TOOLS):
        return False
    if role == "employee" and within(path, ("/team/admin", "/stream-manager")):
        return False
    return True


def phone_page_blocked(request):
    """Identify isolated app sessions, including older logins in an updated WebView."""
    user = request.state.current_user
    if not user or not (
        request.session.get("ops_app_user") == user.id
        or "DegenOpsMobile/" in request.headers.get("user-agent", "")
    ):
        return False
    request.state.ops_mobile_role = user.role
    return not mobile_tool_allowed(user.role, request.url.path)


def _timeline(areas):
    """Use only the visible schedule grid. No extra staff, pay or account fields."""
    from .shift_labels import parse_shift_ranges

    rows = []
    for area, ctx in areas:
        stream = area == "Stream"
        lookup = ctx.get("stream_hint_map" if stream else "entry_map", {})
        for day in ctx.get("week_days", ()):
            iso = day.isoformat()
            for user in ctx.get("users", ()):
                for entry in lookup.get((user.id, iso), ()):
                    label = entry.get("label") if stream else entry.label
                    kind = "stream" if stream else entry.kind
                    slots = parse_shift_ranges(label) if kind in {"work", "show", "stream"} else []
                    rows.append({
                        "name": user.display_name or user.username,
                        "area": area,
                        "day": iso,
                        "label": label or kind,
                        "slots": slots,
                    })
    return rows


def mobile_template_context(request):
    """Only embedded Team pages get phone navigation. Browser templates keep their defaults."""
    role = getattr(getattr(request, "state", None), "ops_mobile_role", None)
    agent = getattr(request, "headers", {}).get("user-agent", "")
    if not role and "DegenOpsMobile/" not in agent:
        return {}
    style = "paper" if "OpsPaper/1" in agent else "graphite"
    if not role:
        return {"ops_skin": style}

    # Match the legacy reviewer gate on the two stream write endpoints.
    from ..auth import LEGACY_REVIEWER_ROLES

    def phone_tool(href):
        return mobile_tool_allowed(role, href)

    return {
        "ops_mobile": True,
        "ops_skin": style,
        "phone_timeline": _timeline,
        "phone_stream_edit": role in LEGACY_REVIEWER_ROLES,
        "phone_tool": phone_tool,
        "phone_items": lambda items: [item for item in items if phone_tool(item["href"])],
    }
