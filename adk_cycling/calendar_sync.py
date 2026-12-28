"""
Keeps training in Google Calendar in step with the plan. The plan shifts with sleep, the
check-in and the weather; this works out what that means for the events the app added and
offers it. Nothing in the calendar changes until they confirm.

Only events the app added are changed. Training left over from before it kept track is
offered for removal too, but unticked: it can't tell who added it. Its own events are noted in the season store under
"calendar": {"events": {event id: {"cal", "cal_name", "kind", "date", "session"}},
"skip": [changes they turned down]}. Where an event is now always comes from Google, so
one they've moved to another time by hand keeps that time.
"""
from __future__ import annotations

import hashlib
import logging
import re
from datetime import date, datetime, timedelta
from typing import Any, Optional
from uuid import uuid4

import arrange
import duathlon as du
import quality

LOGGER = logging.getLogger(__name__)
KINDS = {"run": "run", "ride": "ride", "brick": "brick", "strength": "strength", "rehab": "rehab"}
OFF_START, WORK_START, LATEST_END = "10:00", "17:30", 21 * 60 + 30
SAME_LENGTH = 10   # minutes of difference not worth a prompt
NEAR_DAYS = 6
KEEP_DAYS = 30


# ── Working out what's different (pure) ──────────────────────────────────────

def kind_of(title: str, session_id: str = "") -> Optional[str]:
    """Which sport an event is, or None if it isn't one of the plan's sessions."""
    m = re.match(r"(?:app|you)-\d{4}-\d\d-\d\d-(run|ride|brick|strength|rehab)\b", session_id)
    if m:
        return m[1]
    t = title.lower().strip()
    if t.startswith("core strength"):
        return "strength"
    if t.startswith(("strength", "brick")):
        return t.split()[0].strip(",:")
    m = re.match(r"(?:easy|long|steady|hard) (?:cycle )?(run|ride)\b", t)
    if m:
        return m[1]
    return next((k for k, name in quality.SHORT.items() if k in KINDS and t.startswith(name.lower())), None)


def looks_like_training(title: str) -> Optional[str]:
    """The sport of an event nobody noted, going by its name. Looser than kind_of, since
    the coach used to name them freely, but "Ride to the airport" still isn't one."""
    t = title.lower()
    m = re.search(r"\b(run|ride|cycle|cycling|strength|brick|core|gym)\b", t)
    if kind_of(title) or not m:
        return kind_of(title)
    word = r"\b(easy|long|steady|hard|endurance|recovery|tempo|threshold|intervals?|sweet ?spot|vo2|z[1-5]|zone|aerobic|anaerobic|sprints?|session|training|workout|turbo|zwift)\b"
    return {"cycle": "ride", "cycling": "ride", "core": "strength", "gym": "strength"}.get(m[1], m[1]) if re.search(word, t) else None


def sport_of(title: str, session_id: str = "") -> Optional[str]:
    """For an event that's about to be added: the session's sport, or the title's."""
    return kind_of(title, session_id) or looks_like_training(title)


def _base(title: str) -> str:
    return title.split(",")[0].strip().lower()


def name_for(s: dict) -> str:
    return s["title"] + (f", {s['minutes']} min" if s["minutes"] and not re.search(r"\d (min|km)", s["title"]) else "")


def _off(d: date) -> bool:
    return d.weekday() >= 5 or d in arrange.bank_holidays(d.year)


def _mins(hhmm: str) -> int:
    h, m = hhmm.split(":")
    return int(h) * 60 + int(m)


def _hhmm(m: int) -> str:
    return f"{m // 60:02d}:{m % 60:02d}"


def free_time(want: str, minutes: int, busy: list[tuple[int, int]], not_before: int = 0) -> str:
    """`want`, or the next gap that day. If there isn't one, `want` anyway: they can
    change it before confirming."""
    at = max(_mins(want), not_before)
    for start, end in sorted(busy):
        if at < end and start < at + minutes:
            at = -(-end // 5) * 5
    return _hhmm(at) if at + minutes <= LATEST_END else want


def pair_up(events: list[dict], sessions: list[dict]) -> tuple[list[tuple[dict, dict]], list[dict], list[dict]]:
    """Which event is which session: the surest matches first. Returns pairs, then the
    events and the sessions left over."""
    ev, ss, pairs = list(events), list(sessions), []
    away = lambda e, s: abs((du._d(e["date"]) - du._d(s["date"])).days)
    tests = [lambda e, s: e["session"] and e["session"] == s["id"] and e["kind"] == s["kind"],
             lambda e, s: e["kind"] == s["kind"] and e["date"] == s["date"],
             # One with no session behind it only stands for something in its own week, and
             # strength they agreed with the coach stays on its day: the plan moves to match.
             lambda e, s: e["kind"] == s["kind"] and away(e, s) <= NEAR_DAYS
             and bool(e["session"] or e["kind"] != "strength" and arrange.monday_of(du._d(e["date"])) == arrange.monday_of(du._d(s["date"]))),
             # A run swapped for a ride. Strength shares days with both, so it's never the swap.
             lambda e, s: e["date"] == s["date"] and not {"strength", "rehab"} & {e["kind"], s["kind"]}]
    for test in tests:
        for _, i, j in sorted((away(e, s), i, j) for i, e in enumerate(ev) for j, s in enumerate(ss) if test(e, s)):
            if ev[i] is not None and ss[j] is not None:
                pairs.append((ev[i], ss[j]))
                ev[i] = ss[j] = None
        ev, ss = [e for e in ev if e], [s for s in ss if s]
    return pairs, ev, ss


def _offered(rows: list[dict], skip: list[str]) -> list[dict]:
    """Rows named after what they'd do, without the ones already turned down."""
    for r in rows:
        s, e = r["to"], r["event"]
        r["id"] = hashlib.sha256("|".join(map(str, [r["op"], e and e["id"], *([s["date"], s["kind"], _base(s["title"]), s["minutes"]] if s else [])])).encode()).hexdigest()[:16]
    return [r for r in rows if r["id"] not in skip]


def changes(now: datetime, events: list[dict], sessions: list[dict], done: set[str], gone: list[dict],
            busy: dict[str, list[tuple[str, int, int]]], skip: list[str], loose: Optional[list[dict]] = None, fill: Optional[date] = None, ruled_out: set[str] = frozenset()) -> list[dict]:
    """What the calendar needs to match the plan, one row each.

    events: the app's, as they are in Google. sessions: still to do, as shown today.
    done: sports done today. gone: the app's events they've deleted, which stay deleted.
    busy: {date: [(event id, start, end)]} in minutes, everything in their calendar.
    loose: training in their calendar that the app has no note of.
    fill: the Monday of a week they've asked to add. Only what that week is missing comes back,
    including anything they turned down or deleted before.
    ruled_out: sports an injury has stopped. Otherwise something the coach put in the
    calendar without a session behind it is offered to the plan, not taken away."""
    today, clock = now.date().isoformat(), now.hour * 60 + now.minute
    last = (arrange.monday_of(now.date()) + timedelta(days=13)).isoformat()  # as far as the plan goes
    # Today's are settled once they're done or have started.
    past = {e["kind"] for e in events if e["date"] == today and _mins(e["start"]) <= clock} | done
    weeks: dict[date, int] = {}
    for e in events + (loose or []):  # old training counts, or taking it off would leave the week empty
        weeks[arrange.monday_of(du._d(e["date"]))] = weeks.get(arrange.monday_of(du._d(e["date"])), 0) + 1
    ahead = [e for e in events if today <= e["date"] <= last and not (e["date"] == today and e["kind"] in past)]
    todo = [s for s in sessions if not (s["date"] == today and s["kind"] in past)]
    pairs, spare, new = pair_up(ahead, todo)
    old = []
    for e in loose or []:
        if not today <= e["date"] <= last or (e["date"] == today and (e["kind"] in done or _mins(e["start"]) <= clock)):
            continue
        same = next((s for s in new if (s["date"], s["kind"]) == (e["date"], e["kind"])), None)
        if same:
            new.remove(same)  # that session is in the calendar already
        else:
            old.append(e)

    if fill:
        rows = _offered([{"op": "add", "event": None, "to": s} for s in new if arrange.monday_of(du._d(s["date"])) == fill and s["date"] > today], [])
        return _timed(rows, events, busy, today, clock)

    rows = []
    for e, s in pairs:
        moved, other = e["date"] != s["date"], e["kind"] != s["kind"] or _base(e["title"]) != _base(s["title"])
        if moved or other or (s["minutes"] and abs(e["minutes"] - s["minutes"]) >= SAME_LENGTH):
            rows.append({"op": "move" if moved else "change", "event": e, "to": s, "renamed": other})
    rows += [{"op": "remove" if e["session"] or e["kind"] in ruled_out or e["date"] == today and e["kind"] != "strength" else "adopt", "event": e, "to": None} for e in spare]
    rows += [{"op": "remove", "event": e, "to": None, "unsure": True} for e in old]
    rows = _offered(rows, skip)
    # Only fill gaps in a week they keep in their calendar, and only when it's changing anyway.
    changing = {arrange.monday_of(du._d(d)) for r in rows if r["op"] != "adopt" for d in (r["event"]["date"], (r["to"] or r["event"])["date"])}
    deleted = {(g["date"], g["kind"]) for g in gone}
    rows += [{"op": "add", "event": None, "to": s} for s in new
             if (w := arrange.monday_of(du._d(s["date"]))) in changing and weeks.get(w, 0) >= 2 and s["date"] > today and (s["date"], s["kind"]) not in deleted]
    return _timed(_offered(rows, skip), events, busy, today, clock)


def _timed(rows: list[dict], events: list[dict], busy: dict[str, list[tuple[str, int, int]]], today: str, clock: int) -> list[dict]:
    """Rows with start times: where they had it, unless it crosses between a work day and a day off."""
    leaving = {r["event"]["id"] for r in rows if r["op"] in ("move", "remove")}
    taken = {d: [(a, b) for i, a, b in slots if i not in leaving] for d, slots in busy.items()}
    for r in sorted((r for r in rows if r["op"] in ("move", "add")), key=lambda r: r["to"]["date"]):
        s, on = r["to"], du._d(r["to"]["date"])
        like = [e for e in events if e["kind"] == s["kind"] and _off(du._d(e["date"])) == _off(on)]
        if r["event"] and _off(du._d(r["event"]["date"])) == _off(on):
            want = r["event"]["start"]
        else:
            want = like[-1]["start"] if like else OFF_START if _off(on) else WORK_START
        slots = taken.setdefault(s["date"], [])
        minutes = s["minutes"] or 60
        r["start"] = free_time(want, minutes, slots, clock + 15 if s["date"] == today else 0)
        slots.append((_mins(r["start"]), _mins(r["start"]) + minutes))
    for r in rows:
        r.setdefault("start", r["event"]["start"] if r["event"] else "")
    return sorted(rows, key=lambda r: ((r["to"] or r["event"])["date"], r["start"]))


def shown(r: dict) -> dict:
    """One row for the page."""
    s, e = r["to"], r["event"]
    day = lambda iso: du._d(iso).strftime("%a %-d %b")
    if r["op"] == "remove":
        text = f"Take off {day(e['date'])}, {e['start']}. " + ("Looks like old training that isn't in your plan" if r.get("unsure") else "No longer in your plan")
    elif r["op"] == "adopt":
        text = f"{day(e['date'])}, {e['start']}. In your calendar but not your plan. Add it to the plan"
    elif r["op"] == "add":
        text = f"Add to {day(s['date'])}"
    elif r["op"] == "move":
        text = f"{day(e['date'])}, {e['start']} → {day(s['date'])}"
    else:
        text = f"{day(e['date'])}, {e['start']}"
    if s and e and _base(e["title"]) != _base(s["title"]):
        text += f". Was {e['title']}"
    elif s and e and s["minutes"] and abs(e["minutes"] - s["minutes"]) >= SAME_LENGTH:
        text += f". Was {e['minutes']} min"
    return {"id": r["id"], "op": r["op"], "title": name_for(s) if s else e["title"], "sport": (s or e)["kind"], "text": text,
            "ticked": not r.get("unsure"), "start": r["start"] if r["op"] in ("move", "add") else "", "calendar": (e or {}).get("cal_name") or ""}


# ── What the app has added ───────────────────────────────────────────────────

def _entry(kind: str, day: str, session_id: str, cal: str, cal_name: str) -> dict:
    return {"kind": kind, "date": day, "session": session_id, "cal": cal or "primary", "cal_name": cal_name}


def _keep(events: dict[str, dict], off: tuple = ()) -> None:
    """Note events that were added or moved, and forget those taken off and old ones."""
    import season_data
    import season_store
    old = (season_data.today_local() - timedelta(days=KEEP_DAYS)).isoformat()

    def mutate(data: dict) -> None:
        box = data.setdefault("calendar", {})
        have = {**(box.get("events") or {}), **events}
        box["events"] = {i: e for i, e in have.items() if i not in off and e["date"] >= old}
    season_store.update(mutate)


def record(event_id: str, title: str, day: str, session_id: str = "", calendar_id: str = "", calendar_name: str = "", kind: str = "") -> None:
    """Remember an event that was just added, if it's a training session. The event is
    already there, so a failure here is only logged."""
    kind = kind or kind_of(title, session_id) or ""
    if kind not in KINDS:
        return
    try:
        _keep({event_id: _entry(kind, day, session_id, calendar_id, calendar_name)})
    except Exception as exc:
        LOGGER.warning("Calendar event not noted, so it won't follow the plan: %s", exc)


def add(email: str, sessions: list[dict]) -> str:
    """Put these sessions in their usual calendar, each at its own "at" time. Returns what
    went wrong, or "" if they're all in. The plan already has them, so nothing is raised."""
    import calendar_store
    try:
        cal = calendar_store.default_calendar()
        keep, why = {}, ""
        for s in sessions:
            eid = uuid4().hex
            r = calendar_store.create_event_for_session(email, {"title": name_for(s), "date": s["date"], "target_duration_min": s["minutes"], "note": s.get("how") or ""},
                                                        start_time=s["at"], event_id=eid, calendar_id=cal["id"])
            if not r["ok"]:
                why = ("your calendar isn't connected. Sign out and back in to connect it." if r.get("not_connected") else
                       f"you can't add events to {cal['name']}." if r.get("denied") else "Google Calendar didn't accept it. Try again in a minute.")
                break
            keep[eid] = _entry(s["kind"], s["date"], s["id"], cal["id"], "" if cal["id"] == "primary" else cal["name"])
        if keep:
            _keep(keep)
        return why
    except Exception as exc:
        LOGGER.error("Calendar add failed: %s", exc)
        return "Google Calendar couldn't be reached. Try again in a minute."


def _from_chats(email: str) -> dict[str, dict]:
    """Sessions added from the chat before events were noted. Raises if they can't be read."""
    import json
    from concurrent.futures import ThreadPoolExecutor

    import session_store
    client, bucket = session_store._get_client()
    if bucket is None:
        if session_store._GCS_BUCKET:
            raise RuntimeError("Chats can't be read right now.")
        return {}
    blobs = client.list_blobs(bucket, prefix=f"{session_store._SESSION_PREFIX}/{session_store._email_safe(email)}/")
    with ThreadPoolExecutor(8) as pool:
        chats = list(pool.map(lambda b: json.loads(b.download_as_text()), blobs))
    out = {}
    for c in (c for chat in chats for m in chat.get("messages", []) for c in m.get("cards") or []):
        a = c.get("args") or {}
        if c.get("kind") == "calendar" and c.get("state") == "done" and (kind := kind_of(a["title"], a.get("session_id") or "")):
            out[c["id"]] = _entry(kind, a["day"], a.get("session_id") or "", a.get("calendar_id") or "", a.get("calendar_name") or "")
    return out


def _known(email: str) -> dict[str, Any]:
    import season_store
    box = season_store.load().get("calendar") or {}
    if "events" not in box:
        _keep(_from_chats(email))
        box = season_store.load().get("calendar") or {}
    return {"events": box.get("events") or {}, "skip": box.get("skip") or []}


# ── Google ───────────────────────────────────────────────────────────────────

def _local(stamp: str) -> datetime:
    from zoneinfo import ZoneInfo
    return datetime.fromisoformat(stamp.replace("Z", "+00:00")).astimezone(ZoneInfo("Europe/London"))


def _read(email: str, known: dict[str, dict], first: date, last: date) -> tuple[list[dict], list[dict], dict, list[dict]]:
    """The app's events as they are now, the ones that have been deleted, when they're busy,
    and training on their own calendar that nobody noted. Raises if a calendar can't be read: "couldn't look" isn't "it's gone"."""
    import calendar_store
    from zoneinfo import ZoneInfo
    edge = lambda d: datetime(d.year, d.month, d.day, tzinfo=ZoneInfo("Europe/London")).isoformat()
    params = {"timeMin": edge(first), "timeMax": edge(last + timedelta(days=1)), "singleEvents": "true", "maxResults": 2500,
              "fields": "items(id,summary,start,end,transparency,recurringEventId,attendees(email),organizer(self))"}
    events, busy, seen, loose = [], {}, set(), []
    for cal in sorted({"primary", *(e["cal"] for e in known.values())}):
        for ev in calendar_store.call(email, "GET", calendar_store.events_path(cal), params=params).get("items", []):
            seen.add(ev["id"])
            if "dateTime" not in ev.get("start", {}):
                continue  # all day: they've made it something else, or it's a birthday
            a, b = _local(ev["start"]["dateTime"]), _local(ev["end"]["dateTime"])
            minutes, day = round((b - a).total_seconds() / 60), a.date().isoformat()
            if ev.get("transparency") != "transparent":
                busy.setdefault(day, []).append((ev["id"], a.hour * 60 + a.minute, a.hour * 60 + a.minute + minutes))
            if ev["id"] in known:
                events.append({**known[ev["id"]], "id": ev["id"], "title": ev.get("summary") or "Training", "date": day, "start": f"{a:%H:%M}", "minutes": minutes})
            elif cal == "primary" and (ev.get("organizer") or {}).get("self") and not ev.get("attendees") and not ev.get("recurringEventId") \
                    and (kind := looks_like_training(ev.get("summary") or "")):
                loose.append({**_entry(kind, day, "", cal, ""), "id": ev["id"], "title": ev["summary"], "start": f"{a:%H:%M}", "minutes": minutes})
    events.sort(key=lambda e: (e["date"], e["start"]))
    return events, [e for i, e in known.items() if i not in seen], busy, loose


def outing(title: str) -> Optional[str]:
    """The sport of anything that could be a run or a ride, however they wrote it: "Cycle",
    "Bike with Tom". Too loose to act on alone, so it only counts next to a planned session."""
    t = title.lower()
    if re.search(r"\b(dry|test|trial) run\b|\brun[- ]?(through|over)\b|\b(airport|taxi|uber|train|lift)\b", t):
        return None
    m = re.search(r"\b(brick|duathlon)\b|\b(run|running|jog|jogging|parkrun)\b|\b(ride|riding|cycle|cycling|bike|biking)\b", t)
    return m and ("brick" if m[1] else "run" if m[2] else "ride")


def agenda(email: str) -> list[dict]:
    """Runs and rides in their calendars today and tomorrow, as they are now:
    {session, kind, date, at, minutes, title, ours, sure, work, indoors}. at is minutes past midnight.
    ours: the app put it there. sure: it's clearly their training, planned or not.
    Raises if the main calendar can't be read: "couldn't look" isn't "nothing there"."""
    from concurrent.futures import ThreadPoolExecutor
    from zoneinfo import ZoneInfo

    import calendar_store
    import season_data
    today, zone = season_data.today_local(), ZoneInfo("Europe/London")
    edge = lambda n: datetime.combine(today + timedelta(days=n), datetime.min.time(), zone).isoformat()
    params = {"timeMin": edge(0), "timeMax": edge(2), "singleEvents": "true", "maxResults": 250, "fields": "items(id,summary,start,end)"}
    try:
        known = _known(email)["events"]
    except Exception as exc:  # their calendar still says when, without our notes on it
        LOGGER.warning("Noted events unavailable: %s", exc)
        known = {}
    own = {"primary", calendar_store.default_calendar()["id"]}
    cals = own | {e["cal"] for e in known.values() if e["date"] >= (today - timedelta(days=KEEP_DAYS)).isoformat()}
    try:
        cals |= {c["id"] for c in calendar_store.calendars(email) if c["writable"]}
    except calendar_store.NotConnected:
        raise
    except Exception as exc:
        LOGGER.warning("Calendar list unavailable: %s", exc)

    def read(cal):
        try:
            return cal, calendar_store.call(email, "GET", calendar_store.events_path(cal), params=params).get("items", [])
        except Exception as exc:
            if cal == "primary" or isinstance(exc, calendar_store.NotConnected):
                raise
            LOGGER.warning("Could not read a calendar: %s", exc)
            return cal, []
    with ThreadPoolExecutor(4) as pool:
        found = list(pool.map(read, sorted(cals)))
    out = []
    for cal, evs in found:
        for ev in evs:
            title, note = ev.get("summary") or "", known.get(ev["id"])
            kind = note["kind"] if note else looks_like_training(title) or outing(title)
            if "dateTime" not in ev.get("start", {}) or kind not in ("run", "ride", "brick"):
                continue
            a, b = _local(ev["start"]["dateTime"]), _local(ev["end"]["dateTime"])
            out.append({"session": (note or {}).get("session") or "", "kind": kind, "date": a.date().isoformat(), "at": a.hour * 60 + a.minute,
                        "minutes": round((b - a).total_seconds() / 60), "title": title or "Training", "ours": bool(note),
                        "sure": bool(note) or cal in own and bool(looks_like_training(title)),
                        "work": not note and bool(re.search(r"\b(to|from) (the )?(work|office)\b|\bcommut|\bhome\b", title.lower())),
                        "indoors": bool(re.search(r"\b(zwift|turbo|indoors?|treadmill|trainer|gym)\b", title.lower()))})
    return sorted(out, key=lambda e: (e["date"], e["at"]))


def _plan_rows(day: dict) -> tuple[list[dict], set[str]]:
    """Both weeks' sessions as the Training page shows them, and sports done today."""
    todo, done = [], set()
    for d in day["week"]["days"] + day["next_week"]["days"]:
        for i in d["items"]:
            if i["state"] in ("suggested", "planned"):
                todo.append({"id": i.get("id") or "", "date": d["date"], "kind": i["sport"], "title": i["title"], "minutes": i["minutes"] or 0, "how": i.get("how") or ""})
            elif i["state"] == "done" and d["date"] == day["date"]:
                done.add(i["sport"])
    return todo, done


def _garmin_ended() -> bool:
    """A Garmin plan that has finished or been quit. One that couldn't be read hasn't: its
    sessions are missing here, not cancelled."""
    import plan_store
    plan = plan_store.load()
    return bool(plan.get("plan_id")) and not plan.get("active")


def _work_out(email: str, next_week: bool = False) -> list[dict]:
    import season_data
    now = season_data.now_local()
    known = _known(email)
    first = arrange.monday_of(now.date())
    ahead = {i: e for i, e in known["events"].items() if e["date"] >= first.isoformat()}
    events, gone, busy, loose = _read(email, ahead, first, first + timedelta(days=13))
    if not events and not loose and not next_week:
        return []
    day = season_data.get_today()
    if not next_week and not day["has_plan"] and not _garmin_ended():
        loose = []
        events = [e for e in events if not e["session"].startswith("garmin-")]
    todo, done = _plan_rows(day)
    no = set((day.get("readiness") or {}).get("avoid") or [])
    ruled_out = (no & {"run", "ride"}) | ({"brick"} if no & {"run", "ride"} else set()) | ({"strength"} if {"strength", "core"} <= no else set())
    return changes(now, events, todo, done, gone, busy, known["skip"], [e for e in loose if e["id"] not in known["events"]],
                   first + timedelta(days=7) if next_week else None, ruled_out)


def pending(email: str, next_week: bool = False) -> dict[str, Any]:
    """What to ask about. Empty when it all matches or no calendar is connected.
    next_week: they've asked to add next week, so NotConnected is raised for them to see."""
    import calendar_store
    if next_week:
        return {"rows": [shown(r) for r in _work_out(email, True)]}
    try:
        return {"rows": [shown(r) for r in _work_out(email)]}
    except calendar_store.NotConnected:
        return {"rows": []}


def dismiss(ids: list[str]) -> None:
    """Not now. The same change isn't offered again; a different one is."""
    import season_store

    def mutate(data: dict) -> None:
        box = data.setdefault("calendar", {})
        box["skip"] = list(dict.fromkeys((box.get("skip") or []) + ids))[-60:]
    season_store.update(mutate)


def apply(email: str, accepted: dict[str, str], turned_down: list[str], next_week: bool = False) -> dict[str, Any]:
    """Make the accepted changes: {row id: start time, or "" to keep it}. Works from the
    plan as it is now, and refuses if that's no longer what they agreed to."""
    import calendar_store
    import requests
    import season_data
    import season_store
    season_store.invalidate_cache()
    rows = {r["id"]: r for r in _work_out(email, next_week)}
    if not accepted or any(i not in rows for i in accepted):
        raise ValueError("Your plan has changed again since this was shown. Have another look.")
    usual = calendar_store.default_calendar()
    keep, off, failed = {}, [], []
    try:
        for i, start in accepted.items():
            r, s, e = rows[i], rows[i]["to"], rows[i]["event"]
            try:
                if r["op"] == "remove":
                    try:
                        calendar_store.call(email, "DELETE", calendar_store.events_path(e["cal"], e["id"]))
                    except requests.HTTPError as exc:
                        if exc.response.status_code not in (404, 410):  # already gone
                            raise
                    off.append(e["id"])
                    continue
                if r["op"] == "adopt":
                    s = season_data.put_in_plan(e["title"].split(",")[0], e["kind"], e["date"], e["minutes"], taken={k["session"] for k in keep.values()})
                    keep[e["id"]] = _entry(e["kind"], e["date"], s["id"], e["cal"], e["cal_name"])
                    continue
                at = start if r["op"] in ("move", "add") and start else r["start"]
                begins = datetime.fromisoformat(f"{s['date']}T{at}:00")
                body = {"summary": name_for(s), "start": {"dateTime": begins.isoformat(), "timeZone": "Europe/London"},
                        "end": {"dateTime": (begins + timedelta(minutes=s["minutes"] or 60)).isoformat(), "timeZone": "Europe/London"}}
                if r["op"] == "add":
                    where, eid = usual, uuid4().hex
                    made = calendar_store.create_event_for_session(email, {"title": name_for(s), "date": s["date"], "target_duration_min": s["minutes"], "note": s["how"]},
                                                                   start_time=at, event_id=eid, calendar_id=where["id"])
                    if not made["ok"]:
                        raise RuntimeError(made.get("error") or "not connected")
                    keep[eid] = _entry(s["kind"], s["date"], s["id"], where["id"], "" if where["id"] == "primary" else where["name"])
                    continue
                if r["renamed"]:
                    body["description"] = s["how"]
                calendar_store.call(email, "PATCH", calendar_store.events_path(e["cal"], e["id"]), json=body)
                keep[e["id"]] = _entry(s["kind"], s["date"], s["id"], e["cal"], e["cal_name"])
            except Exception as exc:
                LOGGER.error("Calendar change failed: %s", exc)
                failed.append(i)
    finally:
        if keep or off:
            _keep(keep, tuple(off))
    if turned_down:
        dismiss([i for i in turned_down if i in rows])
    return {"changed": len(accepted) - len(failed), "failed": len(failed)}
