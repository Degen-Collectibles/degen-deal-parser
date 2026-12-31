"""Phone directory. Team supplies its own menu. Ops routes retain the same GET guards."""

from ..auth import has_legacy_role, has_permission
from ..routers.team_admin import _build_team_admin_nav
from .mobile_access import mobile_tool_allowed

# Include direct entry points even when the desktop sidebar is collapsed.
# Do not expose action endpoints, OAuth callbacks or record-specific URLs.
OPS = (
    (
        "viewer",
        "Operations",
        (
            ("/dashboard", "Degen Ops", "grid"),
            ("/deals", "Deals", "list"),
            ("/stream-manager", "Stream manager", "calendar"),
            ("/status", "Status", "chart"),
            ("/ops-log", "Ops log", "file"),
        ),
    ),
    (
        "viewer",
        "Orders & live sales",
        (
            ("/shopify/orders", "Shopify orders", "box"),
            ("/tiktok/orders", "TikTok orders", "box"),
            ("/tiktok/analytics", "Live analytics", "chart"),
            ("/tiktok/clients", "Customers & products", "users"),
        ),
    ),
    (
        "viewer",
        "Reporting",
        (
            ("/reports", "Reports", "chart"),
            ("/finance", "Finance", "wallet"),
        ),
    ),
    (
        "reviewer",
        "Review",
        (
            ("/review", "Review", "list"),
            ("/review/history", "Review history", "clock"),
        ),
    ),
    (
        "reviewer",
        "Accounting",
        (
            ("/ledger", "Ledger", "file"),
            ("/bookkeeping", "Bookkeeping", "wallet"),
            ("/bookkeeping/bank", "Bank reconciliation", "wallet"),
            ("/bookkeeping/gmail", "Gmail receipts", "file"),
        ),
    ),
    (
        "admin",
        "Orders & live sales",
        (
            ("/tiktok/streamer/config", "Stream settings", "prefs"),
        ),
    ),
    (
        "admin",
        "Review",
        (
            ("/table", "Deal queue", "list"),
            ("/review-table", "Review queue", "list"),
        ),
    ),
    (
        "admin",
        "Administration",
        (
            ("/admin", "Ops admin", "lock"),
            ("/admin/users", "User management", "users"),
            ("/admin/debug", "Diagnostics", "prefs"),
            ("/admin/logs", "Logs", "file"),
            ("/admin/health", "Service health", "chart"),
            ("/admin/parser/reparse-runs", "Reparse runs", "list"),
            ("/admin/parser/learned-rule-log", "Learned rules", "file"),
        ),
    ),
)

SCOPED = (
    (
        "ops.live_stream.view",
        "/tiktok/streamer/surprise-set-prices",
        "Surprise set prices",
        "list",
    ),
    ("ops.live_hits.view", "/hits/new", "New live hit", "plus"),
    ("ops.loyalty.view", "/loyalty", "POS loyalty", "wallet"),
)

ICONS = {
    "live-stream": "play",
    "live-hits": "play",
    "profile": "user",
    "employees": "users",
    "permissions": "lock",
    "team-schedule": "calendar",
    "shift-tracker": "clock",
    "payroll": "wallet",
    "schedule": "calendar",
    "clockify": "clock",
    "inbox": "inbox",
    "hours": "clock",
    "time-off": "calendar",
    "supply": "box",
}


def directory(session, user, nav, cache):
    tools = {}

    def add(group, href, label, icon):
        if mobile_tool_allowed(user.role, href):
            tools.setdefault(href, {"group": group, "href": href, "label": label, "icon": icon})

    for row in nav["tools_nav_items"]:
        add("Operations", row["href"], row["label"], ICONS.get(row["name"], "file"))
    for row in nav["admin_nav_items"]:
        add("Team admin", row["href"], row["label"], ICONS.get(row["name"], "file"))
    if user.role in ("manager", "admin", "reviewer"):
        for section in _build_team_admin_nav(session, user):
            for item in section["items"]:
                add(
                    "Team admin",
                    item["href"],
                    item["label"],
                    ICONS.get(item["active"], "file"),
                )
        if any(t["group"] == "Team admin" for t in tools.values()):
            add("Team admin", "/team/admin", "Team admin home", "grid")

    for key, href, label, icon in SCOPED:
        if has_permission(session, user, key, cache=cache):
            add("Operations", href, label, icon)
    for role, group, items in OPS:
        if has_legacy_role(session, user, role, cache=cache):
            for href, label, icon in items:
                add(group, href, label, icon)
    for item in nav["nav_items"]:
        name = item["name"]
        label = {
            "dashboard": "Team portal",
            "schedule": "Full schedule",
            "hours": "Hours history",
            "time-off": "Time off requests",
            "supply": "Supply requests",
            "inbox": "Full inbox",
        }.get(name, item["label"])
        add(
            "My team",
            item["href"],
            label,
            ICONS.get(name, "home" if name == "dashboard" else "file"),
        )
        if name == "profile":
            add("My team", "/team/password/change", "Change password", "lock")
    add("My team", "/team/help", "Help", "help")
    return list(tools.values())
