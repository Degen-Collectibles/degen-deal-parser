"""Phone-only styling and schedule summaries must respect existing access boundaries."""

from datetime import date
from types import SimpleNamespace

from starlette.requests import Request

from app.team.mobile_access import _timeline, mobile_template_context


def test_phone_style_alone_never_grants_tools():
    def request(ua):
        return Request({"type": "http", "headers": [(b"user-agent", ua)]})

    assert mobile_template_context(request(b"Safari OpsPaper/1")) == {}
    phone = request(b"Safari DegenOpsMobile/1 OpsPaper/1")
    assert mobile_template_context(phone) == {"ops_skin": "paper"}
    phone.state.ops_mobile_role = "manager"
    context = mobile_template_context(phone)
    assert context["ops_skin"] == "paper"
    assert not context["phone_stream_edit"]
    for role in ("employee", "manager", "admin", "reviewer"):
        phone.state.ops_mobile_role = role
        assert mobile_template_context(phone)["phone_stream_edit"] == (role in ("admin", "reviewer"))
    assert context["phone_tool"]("/team/admin/schedule")
    assert not context["phone_tool"]("/reports")
    assert not context["phone_tool"]("/inventory")
    assert mobile_template_context(request(b"DegenOpsMobile/1")) == {"ops_skin": "graphite"}


def test_phone_timeline_uses_only_visible_people_days_and_fields():
    day = date(2026, 12, 31)
    key = (1, day.isoformat())
    label = "9 AM - 1 PM / 2 PM - 6 PM"
    split = SimpleNamespace(kind="work", label=label, notes="private")
    hidden = SimpleNamespace(kind="work", label="hidden")
    grid = {
        "users": [SimpleNamespace(id=1, display_name="Casey", username="private")],
        "week_days": [day],
        "entry_map": {
            key: [split, SimpleNamespace(kind="off", label="Off")],
            (2, day.isoformat()): [hidden],
            (1, "2027-01-01"): [hidden],
        },
        "stream_hint_map": {key: [{"label": "10 PM - 2 AM", "notes": "private"}]},
    }
    rows = _timeline([("Store", grid), ("Stream", grid)])
    assert len(rows) == 3
    assert rows[0] == {
        "name": "Casey", "day": day.isoformat(), "area": "Store",
        "label": label, "slots": [(540, 780), (840, 1080)],
    }
    assert rows[1]["slots"] == []
    assert rows[2]["slots"] == [(1320, 1560)]
    assert "private" not in repr(rows)
