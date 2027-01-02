"""Synthetic pilot, group and direct-message delivery tests. No external sends."""

import json
from datetime import timedelta
from uuid import uuid4

import pytest
from sqlmodel import select

from app.config import get_settings
from app.models import User
from app.team import messaging, mobile_alerts, mobile_transport
from app.team.mobile import Push
from tests.test_team_mobile import client, team
from tests.test_team_mobile import env as mobile_env

env = mobile_env


def compose(text="Private sample", **kwargs):
    return dict(nonce=str(uuid4()), text=text, **kwargs)


@pytest.fixture
def people(env, monkeypatch):
    monkeypatch.setattr(get_settings(), "team_mobile_messages", True)
    session, _app = env
    phones = [client(env, i) for i in (1, 2, 3, 4)]
    return session, *phones


@pytest.mark.parametrize("sender", range(3))
def test_send_and_receive(people, sender, monkeypatch):
    s, *phones = people
    for i, p in enumerate(phones, 1):
        r = p.post(
            "device",
            json={
                "token": str(i) * 64,
                "platform": "android" if i == 2 else "ios",
                "enable": True,
            },
        )
        assert r.is_success, r.text
    a = phones[sender]
    form = compose(
        people=[i for i in [1, 2, 3] if i != sender + 1], title="Private group"
    )
    r = a.post("messages/send", json=form)
    assert r.is_success, r.text
    room = r.json()["room"]
    assert r.json() == a.post("messages/send", json=form).json()
    assert (
        a.post("messages/send", json={**form, "text": "different"}).status_code == 409
    )
    assert len(s.exec(select(messaging.Message)).all()) == 1
    assert b"Private sample" not in s.exec(select(messaging.Message)).one().text
    assert b"Private group" not in s.get(messaging.Conversation, room).title
    assert phones[3].get("messages").json()["rows"] == []
    for route, payload in [
        ("messages/" + room, None),
        ("messages/send", compose(room=room)),
        ("messages/" + room + "/read", {"through": 1}),
        ("messages/" + room + "/leave", {}),
    ]:
        out = (
            phones[3].get(route)
            if payload is None
            else phones[3].post(route, json=payload)
        )
        assert out.status_code == 404, out.text
    pushes = s.exec(select(Push).where(Push.kind == "team_message")).all()
    assert sorted(j.user_id for j in pushes) == form["people"]
    sent = []

    def provider(device, job):
        body, data = mobile_transport.content(job)
        assert "Private" not in str(data) + body
        assert data == {"screen": "inbox", "view": "messages", "room": room}
        assert "New message" in body
        sent.append(device.user_id)
        return "accepted"

    for job in pushes:
        mobile_alerts.dispatch(
            s, job.id, team._portal_now() + timedelta(seconds=2), provider
        )
    assert sorted(sent) == form["people"]
    for i, p in enumerate(phones[:3], 1):
        assert p.get("dashboard").json()["data"]["messageUnread"] == int(
            i != sender + 1
        )
        assert p.post("read-all", json={}).is_success
        assert p.get("messages").json()["unread"] == int(i != sender + 1)
        assert p.get("messages/" + room).json()["items"][0]["text"] == "Private sample"
        assert (
            p.post(
                "messages/" + room + "/read", json={"through": r.json()["id"]}
            ).json()["unread"]
            == 0
        )
    assert phones[0].post("messages/" + room + "/leave", json={}).is_success
    assert phones[0].get("messages/" + room).status_code == 404
    assert phones[1].post("messages/send", json=compose(room=room)).is_success
    assert phones[0].get("messages").json()["rows"] == []
    monkeypatch.setattr(get_settings(), "team_mobile_messages", False)
    assert phones[1].get("messages").status_code == 404


def test_direct_and_alert_guards(people):
    s, a, b, admin, other = people
    assert (
        a.post(
            "messages/send", json=compose(people=[2]), headers={"X-CSRF-Token": ""}
        ).status_code
        == 403
    )
    for form in [
        compose(people=[1]),
        compose(people=[2, 2]),
        compose(people=[99]),
        compose(people=[2, 3]),
        compose("   ", people=[2]),
    ]:
        assert a.post("messages/send", json=form).status_code == 422
    assert b.post(
        "device", json={"token": "a" * 64, "platform": "ios", "enable": True}
    ).is_success
    n = a.post("messages/send", json=compose(people=[2])).json()
    key = n["room"]
    path = "messages/" + key
    assert b.post("messages/send", json=compose(people=[1])).json()["room"] == key
    assert admin.get(path).status_code == 404
    assert other.get(path).status_code == 404
    assert admin.get("messages").json()["rows"] == []
    assert b.post(path + "/read", json={"through": 99999}).status_code == 404
    assert b.post(path + "/read", json={"through": n["id"]}).is_success

    def no_send(*_args):
        pytest.fail("Already read or ineligible")

    job = s.exec(select(Push)).one()
    mobile_alerts.dispatch(
        s, job.id, team._portal_now() + timedelta(seconds=3), no_send
    )
    assert job.state == "skipped"
    assert a.post("messages/send", json=compose(room=key)).is_success
    s.get(User, 2).is_active = False
    s.commit()
    assert b.get(path).status_code == 401
    assert not a.get(path).json()["writable"]
    assert a.post("messages/send", json=compose(room=key)).status_code == 409
    job = s.exec(select(Push).where(Push.state == "pending")).one()
    mobile_alerts.dispatch(
        s, job.id, team._portal_now() + timedelta(seconds=3), no_send
    )
    assert job.state == "skipped"


def test_pilot_conversations_confined(people, monkeypatch):
    s, a, _b, admin, _other = people
    key = a.post("messages/send", json=compose(people=[3])).json()["room"]
    monkeypatch.setattr(get_settings(), "team_mobile_pilot_user_id", 3)
    assert admin.post("pilot/accounts", json={}).is_success
    paths = ["pilot/roles/" + r + "/messages" for r in ("employee", "manager", "admin")]
    assert admin.get(paths[0] + "/" + key).status_code == 404
    assert admin.post(paths[0] + "/send", json=compose(people=[3])).status_code == 422
    key = admin.post(
        paths[0] + "/send", json=compose(people=[-2, -3], title="Sandbox only")
    ).json()["room"]
    for p in paths:
        assert admin.get(p + "/" + key).json()["title"] == "Sandbox only"
    assert admin.get("messages/" + key).status_code == 404
    assert admin.get(paths[1]).json()["unread"] == 1
    assert a.get(paths[0]).status_code == 403
    assert not s.exec(select(Push)).all()


@pytest.mark.parametrize("group", [False, True])
def test_phone_transports_and_unread_status(people, monkeypatch, group):
    # Exercise the actual transport builders and device checks with no network.
    from types import SimpleNamespace

    import httpcore

    from app.team.mobile import Device

    s, a, b, c, _d = people
    monkeypatch.setenv("OPS_APNS_ENV", "sandbox")
    monkeypatch.setattr(mobile_transport, "_apple_jwt", lambda *args: "test-only")
    monkeypatch.setattr(
        mobile_transport,
        "_google",
        lambda: SimpleNamespace(valid=True, token="fake", project_id="local"),
    )
    sent = []

    class FakePool:
        def __init__(self, **kwargs):
            assert kwargs["http2"]

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def request(self, _method, url, **opts):
            data = json.loads(opts["content"])
            assert opts["headers"]["apns-topic"] == "com.degencollectibles.ops"
            assert data["aps"]["alert"]["body"] == "New message in Degen Ops"
            sent.append(("ios", data))
            return SimpleNamespace(status=200, content=b"")

    def android(url, **opts):
        payload = opts["json"]["message"]
        assert payload["notification"]["body"] == "New message in Degen Ops"
        assert "Private" not in str(payload)
        sent.append(("android", payload["data"]))
        return SimpleNamespace(status_code=200, is_success=True)

    monkeypatch.setattr(httpcore, "ConnectionPool", FakePool)
    monkeypatch.setattr(mobile_transport.httpx, "post", android)
    for phone, platform, token in [
        (a, "ios", "a"),
        (b, "ios", "b"),
        (c, "android", "c"),
    ]:
        assert phone.post(
            "device", json={"enable": True, "token": token * 64, "platform": platform}
        ).is_success
    form = (
        compose(people=[2, 3], title="Private group") if group else compose(people=[3])
    )
    room = a.post("messages/send", json=form).json()["room"]
    assert a.get("messages/status").json()["unread"] == 0
    assert c.get("messages/status").json()["unread"] == 1
    mobile_alerts.tick(messages_only=True)
    s.expire_all()
    assert sorted(platform for platform, payload in sent) == (
        ["android", "ios"] if group else ["android"]
    )
    for _, payload in sent:
        assert (payload["room"], payload["screen"], payload["view"]) == (
            room,
            "inbox",
            "messages",
        )
        assert "Private" not in str(payload)
    assert all(job.state == "accepted" for job in s.exec(select(Push)).all())
    mobile_alerts.tick(messages_only=True)
    assert len(sent) == (2 if group else 1)
    assert s.exec(select(Device)).all()


def test_old_read_does_not_clear_newer_message(people):
    _s, a, b, _c, _d = people
    first = a.post("messages/send", json=compose(people=[2])).json()
    route = "messages/" + first["room"]
    second = a.post("messages/send", json=compose(room=first["room"])).json()
    assert second["id"] > first["id"]
    assert b.post(route + "/read", json={"through": first["id"]}).json()["unread"] == 1
    assert b.post(route + "/read", json={"through": second["id"]}).json()["unread"] == 0
    assert b.post(route + "/read", json={"through": first["id"]}).json()["unread"] == 0
    assert (
        b.get(route + "?before=" + str(second["id"])).json()["items"][0]["id"]
        == first["id"]
    )
