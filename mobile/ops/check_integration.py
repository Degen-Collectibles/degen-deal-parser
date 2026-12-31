"""Run with pytest after building OPS_BUILD=integration. Synthetic local ASGI only."""

import os
import socket
import threading
import time
from datetime import timedelta
from pathlib import Path

import pytest
import uvicorn
from cryptography.fernet import Fernet
from fastapi.responses import FileResponse
from playwright.sync_api import sync_playwright
from sqlmodel import select

os.environ["TEAM_MOBILE_PUSH"] = "false"
os.environ["EMPLOYEE_PORTAL_ENABLED"] = "true"
os.environ["EMPLOYEE_PII_KEY"] = Fernet.generate_key().decode()
os.environ["EMPLOYEE_EMAIL_HASH_SALT"] = "local-test"
os.environ["EMPLOYEE_TOKEN_HMAC_KEY"] = "test-only-token-" + "x" * 38
os.environ["SESSION_SECRET"] = "local-only-" + "x" * 40
os.environ["ADMIN_PASSWORD"] = "local-test-only-" + "x" * 26
os.environ["TEAM_REQUEST_ALERT_EMAIL_ENABLED"] = "false"
os.environ["TEAM_SUPPLY_DISCORD_ENABLED"] = "false"
os.environ["SMS_PROVIDER"] = "dry_run"
os.environ["SMS_OPERATIONAL_ALERTS_ENABLED"] = "false"
os.environ["DATABASE_URL"] = "sqlite://"

from tests.test_team_mobile import PASS, add_shift, team
from tests.test_team_mobile import env as mobile_db

env = mobile_db
from app.models import SupplyRequest
from app.team.mobile import Delivery


@pytest.mark.parametrize("engine", ["chromium", "webkit"])
def test_staff(env, engine, monkeypatch):
    session, api = env
    from fastapi.staticfiles import StaticFiles

    from app.routers import team_admin_supply, team_timeoff

    api.include_router(team.router)
    api.include_router(team_admin_supply.router)
    api.include_router(team_timeoff.router)
    api.mount("/static", StaticFiles(directory="app/static"))
    add_shift(session, "10-6", team._portal_now().date() + timedelta(days=1))
    html = Path(__file__).with_name("integration") / "index.html"
    assert html.exists()

    @api.get("/")
    def home():
        return FileResponse(html)

    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        url = "http://127.0.0.1:" + str(sock.getsockname()[1])
        server = uvicorn.Server(uvicorn.Config(api, log_level="error", ws="none"))
        thread = threading.Thread(target=server.run, kwargs={"sockets": [sock]}, daemon=True)
        thread.start()
        try:
            for _ in range(80):
                if server.started:
                    break
                time.sleep(0.05)
            with sync_playwright() as pw:
                browser = getattr(pw, engine).launch()
                page = browser.new_page(viewport={"width": 390, "height": 844})
                page.set_default_timeout(5000)
                errors = []
                page.on("pageerror", lambda error: errors.append(error.message))
                page.route(
                    "**/*",
                    lambda r: r.continue_() if r.request.url.startswith(url + "/") else r.abort(),
                )
                page.goto(url)

                def click(cmd):
                    page.locator(f'[data-do="{cmd}"]').first.click()

                def capture(name):
                    if engine == "webkit" and os.getenv("OPS_SAVE_PILOT_SCREENS") == "1":
                        output = Path(__file__).with_name("dist")
                        output.mkdir(exist_ok=True)
                        page.screenshot(path=str(output / f"pilot-{name}.png"), animations="disabled")

                def verify_tools(role):
                    click("more")
                    labels = page.locator("#tool-list").inner_text().lower()
                    assert all(word not in labels for word in ("inventory", "buylist", "degen eye", "stock", "scanner"))
                    assert ("team schedule" in labels) == (role != "employee")
                    assert ("permissions" in labels) == ("payroll export" in labels) == (role == "admin")
                    page.fill("#find", "inventory")
                    page.get_by_text("No matching tools.").wait_for()
                    page.fill("#find", "")

                def login(uid):
                    page.fill("[name=username]", f"user{uid}")
                    page.fill("[name=password]", PASS)
                    page.click("form button.primary")
                    page.wait_for_selector("nav")

                page.wait_for_selector(".b .login")
                page.fill("[name=username]", "user1")
                page.get_by_label("Switch to light mode").click()
                assert page.input_value("[name=username]") == "user1"
                login(1)
                assert page.locator("article").get_attribute("data-theme") == "c"
                page.get_by_label("Switch to dark mode").click()
                assert page.locator(".shift-time").inner_text() == "10 AM – 6 PM"
                click("requests")
                click("supply")
                page.fill("[name=title]", "Test sleeves")
                page.click("dialog button.primary")
                page.get_by_text("Test sleeves").wait_for()
                assert session.exec(select(SupplyRequest)).one().submitted_by_user_id == 1
                click("request:0")
                click("edit:0")
                assert page.input_value("dialog [name=title]") == "Test sleeves"
                page.fill("dialog [name=title]", "Updated sleeves")
                page.click("dialog button.primary")
                page.locator("article").get_by_text("Updated sleeves").wait_for()
                click("timeoff")
                day = (team._portal_now().date() + timedelta(days=8)).isoformat()
                page.fill("[name=start_date]", day)
                page.fill("[name=end_date]", day)
                page.fill("[name=reason]", "Appointment")
                page.click("dialog button.primary")
                page.locator("article").get_by_text("Time off", exact=True).wait_for()
                click("web:/team/requests")
                frame = page.frame_locator("iframe")
                frame.get_by_text("Updated sleeves", exact=False).first.wait_for()
                assert not frame.locator('a[href^="/inventory"],a[href^="/team/buylist"],a[href^="/degen_eye"]').count()
                page.click("dialog.test-view button")
                page.wait_for_selector("iframe", state="detached")
                click("more")
                click("logout")
                login(2)
                page.get_by_text("1 pending", exact=True).first.wait_for()
                click("queue:0")
                click("review:0")
                page.locator("#sheet").get_by_text("Appointment").wait_for()
                click("approve:0")
                page.fill("dialog [name=notes]", "Covered")
                page.click("dialog button.primary")
                page.wait_for_selector("[data-do='queue:1']", state="detached")
                click("queue:0")
                click("review:0")
                page.locator("#sheet").get_by_text("Updated sleeves").wait_for()
                click("web:/team/admin/supply")
                frame.locator("form[action$='/approve'] button").first.click()
                frame.locator("form[action$='/mark-ordered']").first.wait_for(state="attached")
                page.click("dialog.test-view button")
                page.wait_for_selector("[data-do='queue:0']", state="detached")
                session.expire_all()
                assert session.exec(select(SupplyRequest)).one().status == "approved"
                click("add")
                page.fill("[name=title]", "Synthetic shipment")
                page.locator("[name=people][value='1']").check()
                page.click("dialog button.primary")
                page.locator("article").get_by_text("Synthetic shipment", exact=True).wait_for()
                assert session.exec(select(Delivery)).one().title == "Synthetic shipment"
                click("account")
                page.locator("dialog [data-do='logout']").click()
                login(1)
                click("requests")
                assert page.locator("article").get_by_text("approved", exact=True).count() == 2
                click("request:0")
                page.locator("dialog").get_by_text("Manager note · Covered").wait_for()
                click("close")
                click("inbox")
                page.get_by_text("Delivery expected", exact=True).click()
                page.locator("dialog [data-do=shipments]").click()
                page.locator("article").get_by_text("Synthetic shipment", exact=True).wait_for()
                assert not page.locator("[data-do=add]").count()
                click("inbox")
                click("read-all")
                page.get_by_text("0 unread", exact=True).wait_for()
                from app.config import get_settings
                from app.team.mobile import Push

                click("account")
                assert not page.locator("dialog [data-do='accounts']").count()
                page.locator("dialog [data-do='logout']").click()
                monkeypatch.setattr(get_settings(), "team_mobile_pilot_user_id", 3)
                login(3)
                # Exercise a real registration on this browser's isolated local session.
                session_url = url + "/team/mobile/v1/"
                context = page.context.request
                csrf = context.get(session_url + "session").json()["csrf"]
                registered = context.post(
                    session_url + "device",
                    headers={"X-CSRF-Token": csrf},
                    data={"enable": True, "platform": "ios", "token": "d" * 64},
                )
                assert registered.ok
                page.reload()
                click("account")
                click("pilot")
                click("pilot:pilot_clock")
                page.get_by_text("Queued", exact=False).wait_for()
                capture("alerts")
                from app.team.mobile_alerts import dispatch
                from app.team.mobile_transport import content

                job = session.exec(select(Push).where(Push.kind == "pilot_clock")).one()
                assert job.user_id == 3
                dispatch(session, job.id, team._portal_now() + timedelta(seconds=20), lambda *_: "accepted")
                details = {"notification": {"data": content(job)[1]}}
                page.evaluate(
                    "detail=>window.dispatchEvent(new CustomEvent('ops-integration-push',{detail}))",
                    {**details, "actionId": "dismiss"},
                )
                page.locator("dialog [data-do='pilot']").click()
                page.get_by_text("Accepted by Apple", exact=False).wait_for()
                page.evaluate(
                    "detail=>window.dispatchEvent(new CustomEvent('ops-integration-push',{detail}))",
                    {**details, "actionId": "tap"},
                )
                page.locator("header").get_by_text("Hours", exact=True).wait_for()
                click("account")
                click("pilot")
                page.locator("dialog").get_by_text("Opened on this phone", exact=False).wait_for()
                click("close")
                click("account")
                click("accounts")
                page.locator("[data-do='switch:employee']").wait_for()
                capture("accounts")
                click("switch:employee")
                page.get_by_text("Test account · Employee", exact=False).wait_for()
                verify_tools("employee")
                click("requests")
                click("supply")
                page.fill("[name=title]", "Test account tape")
                page.click("dialog button.primary")
                page.get_by_text("Test account tape").wait_for()
                assert not page.locator('[data-do^="web:"]').count()
                click("accounts")
                click("switch:manager")
                page.get_by_text("Test account · Manager", exact=False).wait_for()
                capture("manager")
                verify_tools("manager")
                click("home")
                click("queue:0")
                click("review:0")
                click("approve:0")
                page.locator("dialog button.primary").click()
                page.wait_for_selector("[data-do='queue:0']", state="detached")
                click("accounts")
                click("switch:admin")
                page.get_by_text("Test account · Admin", exact=False).wait_for()
                verify_tools("admin")
                click("tool:0")
                assert not page.locator("iframe").count()
                page.get_by_text("This tool is available to this role", exact=False).wait_for()
                page.locator("dialog [data-do='accounts']").click()
                click("switch:live")
                page.wait_for_selector(".test-team", state="detached")
                click("account")
                page.locator("dialog [data-do='pilot']").wait_for()
                page.locator("dialog [data-do='install']").click()
                page.get_by_text("Sharing is off", exact=False).wait_for()
                assert not page.locator("[data-do='share-install']").count()
                monkeypatch.setattr(get_settings(), "team_mobile_pilot_user_id", 0)
                monkeypatch.setattr(
                    get_settings(), "team_mobile_ios_url", "https://apps.apple.com/us/app/id123456789"
                )
                page.reload()
                page.evaluate("""() => Object.defineProperty(navigator,'share',{
                    value: async (payload) => {window.testShare=payload}, configurable:true
                })""")
                click("account")
                page.locator("dialog [data-do='install']").click()
                click("share-install")
                shared = page.evaluate("window.testShare")
                assert shared["url"] == "https://ops.degencollectibles.com/team/app"
                assert "user3" not in str(shared) and "invite" not in str(shared)
                session.expire_all()
                assert session.exec(select(SupplyRequest)).one().title == "Updated sleeves"
                assert not errors
                browser.close()
        finally:
            server.should_exit = True
            thread.join(timeout=8)
