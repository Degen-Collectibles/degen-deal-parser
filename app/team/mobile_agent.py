"""Mobile staff Q&A. Personal records never enter the manager chat or a model."""

from __future__ import annotations

import logging
import re
from datetime import UTC, date, datetime, time, timedelta
from threading import Lock
from time import monotonic

import httpx
from fastapi import HTTPException
from pydantic import BaseModel, Field
from sqlmodel import select

from ..auth import has_permission
from ..config import get_settings
from ..models import TimeOffRequest
from .inbox_store import active_announcements
from .mobile import Delivery, Recipient, eligible, shifts

log = logging.getLogger(__name__)
EVENTS = "https://degencollectibles.com/tv/events/data"
_cache = None
_cache_lock = Lock()


class Question(BaseModel):
    question: str = Field(min_length=1, max_length=900)
    previous: str = Field(default="", max_length=32)


def event_data():
    global _cache
    with _cache_lock:
        if _cache and monotonic() < _cache[0]:
            return _cache[1]
        response = httpx.get(EVENTS, timeout=5, follow_redirects=False)
        response.raise_for_status()
        data = response.json()
        if not isinstance(data.get("slides"), list):
            raise TypeError("Missing events")
        _cache = monotonic() + 120, data
        return data


def event_date(text, today):
    # Public game slides have month/day labels, card shows also have a year in their ID.
    found = re.search(r"\b([A-Za-z]{3}) (\d{1,2})\b", text)
    if not found:
        return None
    for year in (today.year, today.year + 1):
        try:
            d = datetime.strptime(f"{found[1]} {found[2]} {year}", "%b %d %Y").date()
        except ValueError:
            continue
        if today <= d <= today + timedelta(days=180):
            return d
    return None


def event_slots(now, first, day, hours, show):
    """Index every day on the public board, including overnight weekends."""
    span = re.search(
        r"\b([A-Za-z]{3}) (\d{1,2})\s*[-–]\s*(?:([A-Za-z]{3}) )?(\d{1,2})\b", day
    )
    length = 1
    if show and span:
        # Only short ranges on a card-show listing are consecutive event days.
        last = datetime.strptime(
            f"{span[3] or span[1]} {span[4]} {first.year}", "%b %d %Y"
        ).date()
        if last.month < first.month:
            last = last.replace(year=first.year + 1)
        if 0 < (last - first).days <= 6:
            length += (last - first).days
    for offset in range(length):
        d = first + timedelta(days=offset)
        if d < now.date():
            continue
        part = next(
            (
                p.strip()
                for p in hours.split("/")
                if p.strip().startswith(d.strftime("%a"))
            ),
            hours,
        )
        times = re.findall(r"(\d{1,2})(?::(\d\d))?\s*(AM|PM)", part, re.IGNORECASE)

        def moment(stamp, d=d):
            h, minute, ampm = stamp
            return datetime.combine(
                d,
                time(
                    int(h) % 12 + (12 if ampm.upper() == "PM" else 0), int(minute or 0)
                ),
                tzinfo=now.tzinfo,
            )

        when = (
            moment(times[0])
            if times
            else datetime.combine(d, time.min, tzinfo=now.tzinfo)
        )
        if times and (moment(times[-1]) if len(times) > 1 else when) < now:
            continue
        yield when


def event_rows(now, data):
    rows = set()
    if data.get("updatedAt"):
        updated = datetime.fromisoformat(data["updatedAt"])
        if abs(updated - now) > timedelta(days=1):
            raise ValueError("Calendar is stale")
    for slide in data["slides"]:
        kind = slide.get("kind")
        if kind not in {"game", "store", "card-show-feature", "card-show-list"}:
            continue
        shows = slide.get("cardShows", [])
        if slide.get("cardShow"):
            shows = [slide["cardShow"]]
        for event in shows + slide.get("upcomingEvents", []):
            if event.get("status", "confirmed") not in ("confirmed", "scheduled"):
                continue
            day = event.get("dateLabel", "")
            hours = event.get("timeLabel", "")
            label = event.get("title", "").strip()
            if not label or not day:
                continue
            show = event in shows
            key = re.search(r"card-show-(\d{4}-\d\d-\d\d)", event.get("id", ""))
            d = date.fromisoformat(key[1]) if key else event_date(day, now.date())
            if not d:
                continue
            category = "Card show" if show else slide.get("game", "Store")
            description = " · ".join(
                x
                for x in (category, label, day, hours, event.get("locationLabel", ""))
                if x
            )
            for when in event_slots(now, d, day, hours, show):
                rows.add((when, description, category))
    return sorted(rows)


def period(q, today):
    if "day after tomorrow" in q:
        return today + timedelta(days=2), today + timedelta(days=2)
    if "tomorrow" in q or "tmrw" in q or "tmr" in q:
        return today + timedelta(days=1), today + timedelta(days=1)
    if "today" in q or "tonight" in q:
        return today, today
    explicit = re.search(r"\b(20\d\d)-(\d{1,2})-(\d{1,2})\b", q)
    numeric = re.search(r"\b(\d{1,2})/(\d{1,2})(?:/(20\d\d))?\b", q)
    named = re.search(
        r"\b(jan(?:uary)?|feb(?:ruary)?|mar(?:ch)?|apr(?:il)?|may|june?|july?|aug(?:ust)?|sept?(?:ember)?|oct(?:ober)?|nov(?:ember)?|dec(?:ember)?)\.? (\d{1,2})(?:st|nd|rd|th)?(?:,? (20\d\d))?\b",
        q,
    )
    if explicit:
        chosen = date(*map(int, explicit.groups()))
        return chosen, chosen
    if numeric or named:
        match = numeric or named
        month = (
            int(numeric[1]) if numeric else datetime.strptime(named[1][:3], "%b").month
        )
        day = int(match[2])
        year = (
            int(match[3])
            if match[3]
            else today.year + ((month, day) < (today.month, today.day))
        )
        chosen = date(year, month, day)
        return chosen, chosen
    mon = today - timedelta(days=today.weekday())
    if "next week" in q:
        mon += timedelta(days=7)
    if "weekend" in q:
        return mon + timedelta(days=5), mon + timedelta(days=6)
    for n, name in enumerate(("mon", "tue", "wed", "thu", "fri", "sat", "sun")):
        if re.search(r"\b" + name + r"(?:day|sday|nesday|rsday|urday|rs|s)?\b", q):
            target = mon + timedelta(days=n)
            if target < today or (target == today and "next " in q):
                target += timedelta(days=7)
            return target, target
    if "week" in q:
        return mon, mon + timedelta(days=6)
    return None, None


def help_answer(session, user, form, now, *, sample=None):
    if not get_settings().team_mobile_agent or user.role not in {
        "employee",
        "manager",
        "admin",
    }:
        raise HTTPException(404)
    q = " ".join(form.question.lower().replace("’", "'").split())
    if not q:
        raise HTTPException(422, "Enter a question.")

    def can(name):
        return has_permission(session, user, name)

    def say(text, source, topic):
        return {
            "ok": True,
            "answer": text,
            "source": ("Test team · " if sample is not None else "") + source,
            "topic": topic,
        }

    def denied():
        return say(
            "I can only help with your own shifts and requests, public events, and Team information you can open.",
            "Degen Ops",
            "help",
        )

    try:
        start, end = period(q, now.date())
    except ValueError:
        return say(
            "I couldn’t read that date. Try a weekday, tomorrow, or a date like Jan 15.",
            "Degen Ops",
            "help",
        )
    if re.search(
        r"\b(payroll|salary|passwords?|bank|revenue|profit|customers?|dms?|messages?|finances?|orders?|inventory|buylist|private)\b",
        q,
    ):
        return denied()
    if re.search(r"\b(swap|trade shifts?|switch shifts?|cover my shift)\b", q):
        if not can("page.schedule"):
            return denied()
        if (
            sample is not None and "board" not in sample
        ) or not get_settings().team_mobile_swaps:
            return say(
                "Ask a manager about changing a shift. Your current assignment stays in place until approved.",
                "Schedule",
                "shifts",
            )
        return say(
            "Open Schedule → Who’s working. Tap a matching shift, choose one of yours, and send the offer. Both teammates and a manager must agree before the schedule changes.",
            "Schedule",
            "shifts",
        )
    if re.search(r"\b(time off|pto|vacation|leave request)\b", q):
        if not can("page.timeoff") or not can("action.timeoff.submit"):
            return denied()
        lines = []
        if sample is None and not re.search(r"\bhow (?:do|can|to)\b", q):
            for r in session.exec(
                select(TimeOffRequest)
                .where(
                    TimeOffRequest.submitted_by_user_id == user.id,
                    TimeOffRequest.end_date >= now.date(),
                )
                .order_by(TimeOffRequest.start_date)
                .limit(6)
            ):
                lines.append(f"{r.start_date:%b %d} – {r.end_date:%b %d} · {r.status}")
        return say(
            "\n".join(lines)
            or "Open Requests → Request time off. Choose your dates and submit for review.",
            "My requests",
            "leave",
        )
    if re.search(r"\b(shipments?|deliver(?:y|ies)|packages?)\b", q):
        if sample is not None:
            return say(
                "This test account has no incoming shipments.",
                "My shipments",
                "shipments",
            )
        if not eligible(session, user):
            return denied()
        query = (
            select(Delivery)
            .join(Recipient)
            .where(
                Recipient.user_id == user.id,
                Delivery.status == "expected",
                Delivery.day >= now.date(),
            )
        )
        if start:
            query = query.where(Delivery.day.between(start, end))
        assigned = session.exec(query.order_by(Delivery.day, Delivery.id).limit(6))
        return say(
            "\n".join(f"{d.day:%a, %b %d} · {d.title}" for d in assigned)
            or "I found no upcoming shipments assigned to you for that period.",
            "My shipments",
            "shipments",
        )

    schedule_question = re.search(
        r"\b(shifts?|working|work|schedule[d]?|come in|start|on duty|am i on|clock in|clock out|get off|am i in|do i close|do i open|closing shift|roster|coverage|when am i in|am i off|hours am i|who(?:'s| is) in)\b",
        q,
    )
    if re.search(
        r"\b(events?|tournaments?|what(?:'s| is) (?:happening|coming up|on today|on tomorrow)|card shows?|next show|shows|league|locals?|drafts?|lorcana|magic|mtg|pokemon|pokémon|one piece|riftbound|vanguard)\b",
        q,
    ) or (form.previous == "events" and start and not schedule_question):
        if sample is not None:
            return say(
                "Example tournament · Saturday at 2 PM. This is a sample event.",
                "Events",
                "events",
            )
        try:
            events = event_rows(now, event_data())
        except (
            httpx.HTTPError,
            ValueError,
            KeyError,
            TypeError,
            AttributeError,
        ) as exc:
            log.warning("Public event feed unavailable (%s)", type(exc).__name__)
            return say(
                "I couldn’t verify the event calendar. Check degencollectibles.com/events or try again shortly.",
                "Events unavailable",
                "events",
            )
        wanted = next(
            (
                k
                for k in (
                    "one piece",
                    "lorcana",
                    "mtg",
                    "vanguard",
                    "riftbound",
                    "pokemon",
                    "card show",
                )
                if k in q.replace("é", "e").replace("magic", "mtg")
            ),
            None,
        )
        chosen = [
            line
            for at, line, cat in events
            if (not start or start <= at.date() <= end)
            and (
                not wanted
                or wanted in line.lower().replace("é", "e").replace("magic", "mtg")
            )
        ]
        return say(
            "\n\n".join(list(dict.fromkeys(chosen))[:6])
            or "I found no matching upcoming events on the public board. Check degencollectibles.com/events for changes.",
            "Degen events board · Pacific time",
            "events",
        )
    roster_question = re.search(r"\b(who|roster|coverage|team schedule)\b", q)
    follow_roster = form.previous == "roster" and start and not schedule_question
    if (schedule_question and roster_question) or follow_roster:
        from .shift_swaps import Roster, can_see

        if not get_settings().team_mobile_swaps:
            return denied()
        if sample is not None:
            board = sample.get("board")
            if board is None:
                return denied()
        elif can_see(session, user):
            board = Roster(session, user, now)
        else:
            return denied()
        first, last = start or now.date(), end or now.date()
        if first < board.first or last > board.last:
            return say(
                f"I can check team coverage from {board.first:%b %d} through {board.last:%b %d}.",
                "Who’s working",
                "roster",
            )
        entries = sorted(
            (r["day"], r["time"], r["name"], r["area"])
            for r in board.visible
            if first <= r["day"] <= last
        )
        groups = {}
        for d, hours, name, area in entries[:12]:
            groups.setdefault((d, area, hours), []).append(name)

        def clock(match):
            value = datetime.strptime(match[0], "%H:%M")
            return value.strftime("%I:%M %p").lstrip("0")

        lines = []
        for (d, area, hours), names in groups.items():
            span = re.sub(r"\d\d:\d\d", clock, hours).replace("–", " – ")
            lines.append(f"{d:%a, %b %d} · {area}\n{span}\n{', '.join(names)}")
        if len(entries) > 12:
            lines.append("Open Schedule → Who’s working for the full list.")
        window = (
            f"{first:%a, %b %d}" if first == last else f"{first:%b %d} – {last:%b %d}"
        )
        return say(
            "\n\n".join(lines) or f"I found no posted shifts for {window}.",
            "Who’s working · Pacific time",
            "roster",
        )
    if schedule_question or (form.previous == "shifts" and start):
        if not can("page.schedule"):
            return denied()
        if re.search(r"\b(who|their|his|her|coworker)\b|\w+'s shift", q):
            return say(
                "I can look up your own shifts here. Use Schedule → Who’s working to check team coverage."
                if get_settings().team_mobile_swaps and not sample
                else "I can only look up your own shifts.",
                "Schedule",
                "shifts",
            )
        if start and (
            start < now.date() - timedelta(days=now.weekday())
            or end > now.date() + timedelta(days=21)
        ):
            return say(
                "I can check your posted shifts from the start of this week through the next 21 days. Open Schedule for other dates.",
                "My schedule",
                "shifts",
            )
        unsure = []
        rows = (
            shifts(session, user.id, now, uncertain=unsure)
            if sample is None
            else sample["shifts"]
        )
        listed = []
        spans = []
        for r in rows:
            at, until = r["at"], r["until"]
            if (start and not start <= at.date() <= end) or (
                not start and until <= now
            ):
                continue
            area = r["area"]
            spans.append((at, until))
            finish = until.strftime(
                "%a %I:%M %p" if until.date() != at.date() else "%I:%M %p"
            )
            status = "Now · " if at <= now < until else ""
            begin = at.strftime("%I:%M %p").lstrip("0")
            listed.append(
                f"{status}{at:%a, %b %d} · {area}\n{begin} – {finish.lstrip('0')}"
            )
        count = (
            1
            if re.search(r"\b(next shift|when do i|when is my shift)\b", q)
            and not start
            else 8
        )
        text = "\n\n".join(listed[:count])
        if spans and re.search(r"\b(how many hours|total hours|scheduled hours)\b", q):
            covered = None
            total = timedelta()
            for at, until in sorted(spans):
                if covered is None or until > covered:
                    total += until.astimezone(UTC) - max(at, covered or at).astimezone(
                        UTC
                    )
                    covered = until
            hours, minutes = divmod(int(total.total_seconds() // 60), 60)
            window = f"{start:%b %d} – {end:%b %d}" if start else "upcoming schedule"
            text = (
                f"Scheduled for {hours}h {minutes:02d}m · {window}\nBefore breaks.\n\n"
                + text
            )
        if len(listed) > count > 1:
            text += "\n\nOpen Schedule for the rest of your shifts."
        if any(
            (start or now.date())
            <= date.fromisoformat(r["day"])
            <= (end or now.date() + timedelta(days=21))
            for r in unsure
        ):
            text += (
                "\n\n" if text else ""
            ) + "Some have unconfirmed times. Check Schedule or ask a manager."
        return say(
            text
            or (
                "I found no posted shifts for you in that period."
                if start
                else "I found no timed shifts for you in the next 21 days."
            ),
            "My schedule · Pacific time",
            "shifts",
        )
    if re.search(r"\b(announcement[s]?|updates?|news|notices?)\b", q):
        if not can("page.announcements"):
            return denied()
        notes = active_announcements(session, limit=6) if sample is None else []
        return say(
            "\n\n".join(
                f"{n.title}\n{n.body[:350]}"
                for n in notes
                if n.published_at.replace(tzinfo=UTC) <= now
            )
            or "No active announcements found.",
            "Team announcements",
            "updates",
        )
    if can("page.policies") and sample is None:
        from ..routers.team import _published_policies

        words = {
            w
            for w in re.findall(r"[a-z]{4,}", q)
            if w
            not in {
                "what",
                "about",
                "when",
                "have",
                "your",
                "does",
                "policies",
                "policy",
                "with",
                "that",
                "from",
                "this",
                "should",
                "where",
                "know",
                "work",
                "degen",
                "team",
            }
        }
        policies = [
            p
            for p in _published_policies(session)
            if not p.get("published_at") or p["published_at"].replace(tzinfo=UTC) <= now
        ]
        matches = [
            p
            for p in policies
            if {w.rstrip("s") for w in words}
            & {w.rstrip("s") for w in re.findall(r"[a-z]{4,}", p["title"].lower())}
        ]
        if matches:
            p = matches[0]
            return say(
                p["title"]
                + "\n"
                + p["body_md"][:900]
                + "\n\nOpen Policies for the full document.",
                "Published Team policies",
                "policy",
            )
        if "polic" in q:
            return say(
                "\n".join(p["title"] for p in policies[:10])
                or "No policies are published.",
                "Published Team policies",
                "policy",
            )
    return say(
        "Try “When is my next shift?”, “What events are coming up?”, “How do I swap shifts?” or “Any new announcements?” For anything else, ask your manager.",
        "Degen Ops",
        "help",
    )
