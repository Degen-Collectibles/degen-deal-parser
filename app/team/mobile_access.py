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


def mobile_template_context(request):
    """Only embedded Team pages get phone navigation. Browser templates keep their defaults."""
    role = getattr(getattr(request, "state", None), "ops_mobile_role", None)
    if not role:
        return {}

    def phone_tool(href):
        return mobile_tool_allowed(role, href)

    return {
        "ops_mobile": True,
        "phone_tool": phone_tool,
        "phone_items": lambda items: [item for item in items if phone_tool(item["href"])],
    }
