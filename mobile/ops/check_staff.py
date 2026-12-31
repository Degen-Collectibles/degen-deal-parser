"""Offline WebKit replay against the real staff bundle. The iOS bridge and provider are simulated.

Run node build.mjs staff --web-only, then python -m pytest mobile/ops/check_staff.py.
"""
from datetime import timedelta
from pathlib import Path
from urllib.parse import urlparse

import pytest
from fastapi.testclient import TestClient
from playwright.sync_api import sync_playwright
from sqlmodel import select

from mobile.ops.check_integration import mobile_db, PASS, team
from app.config import get_settings
from app.team.mobile import Device, Push
from app.team.mobile_alerts import dispatch
from app.team.mobile_transport import content

env = mobile_db

bridge="""window.CapacitorCustomPlatform={name:'ios'};
window.recv={};window.mockToken='b'.repeat(64);
window.Capacitor={
PluginHeaders:Object.entries({CapacitorHttp:['request'],SystemBars:['setStyle'],OpsTools:['open','pendingAlert'],App:['addListener'],PushNotifications:['addListener','register','unregister','checkPermissions','requestPermissions']}).map(([name,items])=>({name,methods:items.map(n=>({name:n,rtype:n=='addListener'?'callback':'promise'}))})),
nativeCallback(p,m,options,cb){window.recv[options.eventName]=cb;return '0'},
async nativePromise(p,m,o){
 if(p=='OpsTools'&&m=='open')return new Promise(r=>{window.openToolActive=true;window.closeTool=()=>{window.openToolActive=false;r()}})
 if(p=='OpsTools'&&m=='pendingAlert'){window.notified=true;return {}}
 if(p=='CapacitorHttp' && window.mockOffline)throw new Error('Simulated outage')
 if(p=='CapacitorHttp' && window.failOnce && o.url.endsWith('/pilot/opened')){
  window.failOnce=false; throw new Error('Simulated receipt failure')
 }
 if(p=='CapacitorHttp' && window.slowDashboard && o.url.endsWith('/dashboard')){
  await new Promise(r=>window.releaseDashboard=r)
 }
 if(p=='CapacitorHttp')return await window.asgi(o)
 if(m=='requestPermissions'||m=='checkPermissions')return {receive:window.osDenied?'denied':'granted'}
 if(m=='register')setTimeout(()=>window.recv.registration({value:window.mockToken}),30)
 return {}
}};"""


def test_staff_phone_lifecycle(env, monkeypatch):
    session, app = env
    monkeypatch.setattr(get_settings(), "team_mobile_pilot_user_id", 3)
    client = TestClient(app, base_url="https://testserver")
    calls = []

    def local_http(options):
        u = urlparse(options["url"])
        assert u.hostname == "ops.degencollectibles.com" and u.path.startswith("/team/mobile/v1/")
        r = client.request(options["method"], u.path, json=options.get("data"), headers=options["headers"])
        calls.append(u.path.split("/v1/")[1])
        return {"data": r.json(), "status": r.status_code}

    with sync_playwright() as pw:
        browser = pw.webkit.launch()
        page = browser.new_page(viewport={"width": 390, "height": 844})
        page.set_default_timeout(5000)
        page.route("**/*", lambda route: route.abort())
        page.expose_function("asgi", local_http)
        page.add_init_script(bridge)
        html = Path(__file__).with_name("staff") / "index.html"
        page.route("https://opsmock.test/", lambda route: route.fulfill(path=html, content_type="text/html; charset=utf-8"))
        page.goto("https://opsmock.test/")

        def click(action):
            area = page.locator("dialog[open]") if page.locator("dialog[open]").count() else page
            area.locator(f'[data-do="{action}"]:visible').first.click()

        page.fill('[name="username"]', "user3")
        page.fill('[name="password"]', PASS)
        page.locator("form button.primary").click()
        click("account")
        click("accounts")
        click("switch:manager")
        page.get_by_text("Test account · Manager", exact=False).wait_for()
        page.evaluate("()=>{window.mockOffline=true;window.recv.resume()}")
        page.wait_for_selector("[data-do='refresh']")
        assert not page.locator("form[data-form=login]").count()
        calls.clear()
        page.evaluate("()=>{window.mockOffline=false}")
        click("refresh")
        page.get_by_text("Test account · Manager", exact=False).wait_for()
        page.reload()
        page.get_by_text("Test account · Manager", exact=False).wait_for()
        assert "dashboard" not in calls
        click("accounts")
        page.evaluate("window.mockOffline=true")
        click("switch:live")
        page.wait_for_selector("[data-do='refresh']")
        page.evaluate("window.mockOffline=false")
        click("refresh")
        click("account")
        click("prefs")
        click("push")
        page.get_by_text("Phone notifications enabled", exact=True).wait_for()
        click("account")
        click("pilot")
        click("pilot:pilot_upcoming")
        page.get_by_text("Queued", exact=False).wait_for()
        job = session.exec(select(Push).where(Push.kind=="pilot_upcoming")).one()
        dispatch(session, job.id, team._portal_now()+timedelta(seconds=21), lambda *_: "accepted")
        detail = {"actionId":"tap","notification":{"data":content(job)[1]}}
        click("close")
        click("more")
        click("tool:0")
        page.wait_for_function("()=>window.openToolActive===true")
        page.evaluate("d=>window.recv.pushNotificationActionPerformed(d)",detail)
        page.wait_for_function("()=>window.notified===true")
        assert "pilot/opened" not in calls
        page.evaluate("()=>{window.failOnce=true;window.closeTool()}")
        page.locator("header").get_by_text("Schedule", exact=True).wait_for()
        page.get_by_text("Could not confirm the tap.", exact=False).wait_for()
        click("more")
        click("pilot")
        page.get_by_text("Opened on this phone", exact=False).wait_for()
        click("close")
        session.refresh(job)
        assert job.state=="opened"
        click("account")
        click("pilot")
        click("pilot:pilot_clock")
        page.get_by_text("Queued", exact=False).wait_for()
        bad = session.exec(select(Push).where(Push.kind=="pilot_clock")).one()
        dispatch(session, bad.id, team._portal_now()+timedelta(seconds=21), lambda *_: "apple_token")
        page.locator("dialog [data-do='pilot']").click()
        page.get_by_text("Apple rejected this phone registration.", exact=False).wait_for()
        page.get_by_text("Enable on this device", exact=True).click()
        page.get_by_text("Phone notifications enabled", exact=True).wait_for()
        page.evaluate("()=>{window.osDenied=true;window.recv.resume()}")
        page.get_by_text("Notifications blocked in phone settings", exact=True).wait_for()
        session.expire_all()
        assert not session.exec(select(Device).where(Device.enabled == True)).all()
        page.evaluate("()=>{window.slowDashboard=true;window.recv.resume()}")
        page.wait_for_function("()=>!!window.releaseDashboard")
        click("account")
        page.locator('dialog [data-do="logout"]').click()
        page.evaluate("()=>window.releaseDashboard()")
        page.get_by_text("Team sign in", exact=True).wait_for()
        assert not client.get("/team/mobile/v1/session").json()["signed"]
        assert not page.locator("article header").count()
        browser.close()
