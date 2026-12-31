"""Offline audit of the phone directory against mounted Ops routes and actual HTML handlers."""

import csv
import os
import re
import socket
from pathlib import Path
from urllib.parse import urlsplit

import pytest
from check_integration import PASS
from check_integration import env as mobile_db
from fastapi.testclient import TestClient

from app import runtime_logging
from app.models import User
from app.routers import team, team_admin
from app.team.mobile_access import mobile_tool_allowed
from app.team.mobile_tools import OPS, SCOPED

env = mobile_db


@pytest.fixture
def mounted(env, monkeypatch):
    connect = socket.socket.connect

    def offline(sock, address):
        if address[0] in ("127.0.0.1", "::1"):
            return connect(sock, address)
        raise OSError("External connections disabled for local route tests")

    monkeypatch.setattr(socket.socket, "connect", offline)
    monkeypatch.setattr(runtime_logging, "setup_runtime_file_logging", lambda *a: None)
    from app import db
    from app.loyalty.schema import install_schema
    from app.main import app
    from app.routers import loyalty

    assert db.engine is env[0].get_bind() and db.engine.url.database is None
    install_schema(db.engine)
    monkeypatch.setattr(loyalty, "store", loyalty.Store(db.engine))

    # No lifespan, workers or service integrations.
    return app


@pytest.fixture(scope="module")
def checks():
    results = {}
    yield results
    if os.getenv("OPS_SAVE_AUDIT") != "1" or not results:
        return
    output = Path(__file__).with_name("dist")
    output.mkdir(exist_ok=True)
    roles = ("employee", "manager", "admin")
    with (output / "Ops-role-checks.csv").open("w", encoding="utf-8-sig", newline="") as report:
        writer = csv.writer(report)
        writer.writerow(["Section", "Tool", "Route", *(role.title() + " local page load" for role in roles)])
        for path, row in sorted(results.items(), key=lambda r: (r[1]["group"], r[1]["label"])):
            writer.writerow(
                [row["group"], row["label"], path, *(row.get(role, "Not listed") for role in roles)]
            )


@pytest.mark.parametrize("uid", [1, 2, 3])
def test_directory(env, mounted, uid, checks):
    session, _ = env
    actor = session.get(User, uid)
    phone = TestClient(mounted, base_url="https://ops.degencollectibles.com")
    mobile = "/team/mobile/v1"
    csrf = phone.get(mobile + "/session").json()["csrf"]
    login = phone.post(
        mobile + "/login",
        json={"username": f"user{uid}", "password": PASS},
        headers={"X-CSRF-Token": csrf},
    )
    assert login.status_code == 200, login.text
    dashboard = phone.get(mobile + "/dashboard").json()["data"]
    tools = dashboard["tools"]
    paths = {t["href"] for t in tools}
    assert len(paths) == len(tools)
    # The phone directory intentionally excludes stock tools and narrows website grants.
    assert all(mobile_tool_allowed(actor.role, path) for path in paths)
    assert not any(re.search(r"inventory|buylist|degen[-_]eye|tiktok/products|team/agent", p) for p in paths)
    assert ("/team/admin/schedule" in paths) == (uid > 1)
    assert ("/reports" in paths) == (uid == 3)
    nav = team._nav_context(session, actor)
    for key in ("tools_nav_items", "admin_nav_items", "nav_items"):
        assert all((r["href"] in paths) == mobile_tool_allowed(actor.role, r["href"]) for r in nav[key])
    if uid > 1:
        for section in team_admin._build_team_admin_nav(session, actor):
            assert all((t["href"] in paths) == mobile_tool_allowed(actor.role, t["href"]) for t in section["items"])
    else:
        assert not any(p.startswith("/team/admin") for p in paths)
    if uid != 3:
        assert paths.isdisjoint({"/admin", "/admin/users", "/team/admin/permissions", "/table"})
    else:
        sidebar = (Path("app/templates/_linear_sidebar.html")).read_text(encoding="utf-8")
        ops_links = set(re.findall(r'_ls_item\("([^"]+)"', sidebar))
        reachable = {urlsplit(p).path for p in paths}
        assert {p for p in ops_links if mobile_tool_allowed(actor.role, p)} <= reachable
        assert {p for _, _, entries in OPS for p, _, _ in entries} <= paths
        assert {p for _, p, _, _ in SCOPED} <= paths
    errors = []
    for tool in tools:
        path = tool["href"]
        audit = checks.setdefault(path, {"group": tool["group"], "label": tool["label"]})
        audit[actor.role] = "Failed"
        assert path.startswith("/") and not path.startswith("//")
        try:
            result = phone.get(path, follow_redirects=True)
            if (
                not result.is_success
                or "/login" in result.url.path
                or "text/html" not in result.headers.get("content-type", "")
            ):
                errors.append((path, result.status_code, result.url.path))
            else:
                assert "/static/ops-phone.css" in result.text, "Missing phone styles"
                if path == "/team/admin/schedule":
                    assert "data-ops-calendar" in result.text
                if path.startswith("/tiktok/streamer?"):
                    assert ('title="Edit stream goal"' in result.text) == (uid == 3)
                if path == "/tiktok/streamer/surprise-set-prices":
                    from app.routers.tiktok_streamer import _save_surprise_set_manual_price

                    _save_surprise_set_manual_price(session, "Test Cards", 42)
                    prices = phone.get(path)
                    assert "Test Cards" in prices.text
                    assert ('class="price-input"' in prices.text) == (uid == 3)
                    assert ('class="clear-btn"' in prices.text) == (uid == 3)
                    if uid != 3:
                        headers = {"X-CSRF-Token": phone.get(mobile + "/session").json()["csrf"]}
                        for suffix in ("goal", "surprise-set-price"):
                            denied = phone.post("/tiktok/streamer/" + suffix, json={}, headers=headers,
                                                follow_redirects=False)
                            assert denied.status_code == 403
                if path == "/tiktok/streamer/config":
                    assert uid == 3 and "datetime-local" in result.text
                    token = re.search(r'"X-CSRF-Token": "([A-Za-z0-9_-]+)"', result.text)
                    assert token and result.headers.get("cache-control") == "no-store"
                    goal = "/tiktok/streamer/goal"
                    assert phone.post(goal, json={"goal": 2800}).status_code == 403
                    saved = phone.post(goal, json={"goal": 2800}, headers={"X-CSRF-Token": token[1]})
                    assert saved.json()["ok"]
                    assert 'value="2800"' in phone.get(path).text
                if path == "/reports":
                    assert "data-ops-report" in result.text
                audit[actor.role] = f"HTTP {result.status_code}"
        except Exception as exc:  # noqa: BLE001 - report every broken destination together
            errors.append((path, type(exc).__name__, str(exc)[:120]))
    print(actor.role, len(paths), "tool links", errors)
    assert not errors, errors
