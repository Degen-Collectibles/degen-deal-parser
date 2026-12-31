"""Phone directory. Team supplies its own menu. Ops routes retain the same GET guards."""

import os

from ..auth import has_legacy_role, has_permission
from ..routers.team_admin import _build_team_admin_nav
from ..tiktok import employee_access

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
            ("/tiktok/products", "TikTok products", "boxes"),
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
            ("/degen_eye/v2/training", "Scanner training", "scan"),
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
            ("/tiktok/products/new", "New product", "plus"),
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
    ("ops.inventory.view", "/inventory/labels", "Barcode labels", "scan"),
    ("ops.inventory.receive", "/inventory/sealed", "Sealed inventory", "boxes"),
    ("ops.inventory.manage", "/inventory/new", "New inventory item", "plus"),
    ("ops.inventory.manage", "/inventory/shopify-sync", "Shopify sync", "refresh"),
    ("ops.degen_eye.view", "/inventory/scan", "Scan cards", "scan"),
    ("ops.degen_eye.view", "/inventory/scan/singles", "Singles scanner", "scan"),
    ("ops.degen_eye.view", "/inventory/scan/slabs", "Slab scanner", "scan"),
    ("ops.degen_eye.view", "/inventory/scan/batch-review", "Batch review", "list"),
    ("ops.degen_eye.view", "/degen_eye/v2", "Degen Eye v2", "scan"),
    ("ops.degen_eye.view", "/degen_eye/debug", "Scan history", "clock"),
    ("ops.degen_eye.view", "/degen_eye/v2/debug", "Scan history v2", "clock"),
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
    "inventory": "boxes",
    "add-stock": "plus",
    "degen-eye": "scan",
    "buylist": "list",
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
        tools.setdefault(href, {"group": group, "href": href, "label": label, "icon": icon})

    for row in nav["tools_nav_items"]:
        add("Operations", row["href"], row["label"], ICONS.get(row["name"], "file"))
    if nav["degen_agent_enabled"]:
        add("Operations", "/team/agent", "Degen Agent", "send")
    if nav["tiktok_employee_allowed"] or (
        employee_access.manager(user)
        and os.getenv("TIKTOK_LISTING_ASSISTANT_ENABLED", "true").lower() not in {"0", "false", "off"}
    ):
        add("Operations", "/tiktok/products/assistant", "Photo to listing", "scan")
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
            add(
                "Inventory" if key.startswith(("ops.inventory", "ops.degen_eye")) else "Operations",
                href,
                label,
                icon,
            )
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
