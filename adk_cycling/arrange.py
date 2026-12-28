"""
Fitting training around real life: moving sessions, dinners out, cycling to work and
the weather. Pure: season_data.py does the reading and saving.

Sessions come from two places. Garmin's live in the plan and are edited there. The app's
own are worked out afresh each time, until the user rearranges a week. From then on that
week is kept exactly as they left it (`set`), so nothing shuffles behind their back.

`life` is what they've told us:
  commute_days  weekdays they usually cycle to work, 0 is Monday (from Settings)
  days          {date: {"commute": bool, "event": {"kind", "label"}}}, one-off changes
  set           {monday: [app sessions]}, weeks they've rearranged
  rehab         [sessions for an injury], see injuries.rehab. Kept apart so adding one doesn't fix the week
  avoid, gentle, run_walk   what an injury changes, see injuries.for_plan
"""
from __future__ import annotations

import copy
import hashlib
import json
import re
from datetime import date, timedelta
from typing import Optional

import duathlon as du
import quality
import race_ready

EVENTS = {"big_meal": "Big meal", "late_night": "Late night", "busy": "No time to train", "away": "Away", "other": "Plans"}
NO_TRAINING = {"busy", "away"}
SPORTS = ("run", "ride", "strength", "brick")
CORE = re.compile(r"\b(core|abs|upper)\b", re.I)
BIG_MINUTES = 75
AHEAD_DAYS = 60       # how far off a dinner or a day without the commute can be
INDOOR_SHARE = 0.8    # ASSUMPTION: no coasting or junctions, so an indoor hour does a bit more
SURE_DAYS = 3         # a forecast further off than this is mentioned, not acted on


def monday_of(d: date) -> date:
    return d - timedelta(days=d.weekday())


def _name(iso: str) -> str:
    return du._d(iso).strftime("%A")


# ── Cycling to work ──────────────────────────────────────────────────────────

def bank_holidays(year: int) -> set[date]:
    """England and Wales, from the standing rules (one-off extra days aren't known)."""
    a, b, c = year % 19, year // 100, year % 100
    h = (19 * a + b - b // 4 - (b - (b + 8) // 25 + 1) // 3 + 15) % 30
    k = (32 + 2 * (b % 4) + 2 * (c // 4) - h - c % 4) % 7
    m = (a + 11 * h + 22 * k) // 451
    easter = date(year, (h + k - 7 * m + 114) // 31, (h + k - 7 * m + 114) % 31 + 1)
    last_monday = lambda month: monday_of(date(year, month, 31))
    out = {easter - timedelta(days=2), easter + timedelta(days=1), monday_of(date(year, 5, 7)), last_monday(5), last_monday(8)}
    for d in (date(year, 1, 1), date(year, 12, 25), date(year, 12, 26)):
        while d.weekday() >= 5 or d in out:
            d += timedelta(days=1)
        out.add(d)
    return out


def commutes(d: date, life: dict) -> bool:
    day = (life.get("days") or {}).get(d.isoformat()) or {}
    if "commute" in day:
        return bool(day["commute"])
    if (day.get("event") or {}).get("kind") == "away" or "ride" in (life.get("avoid") or []):
        return False
    return d.weekday() in (life.get("commute_days") or []) and d not in bank_holidays(d.year)


def event(d: date, life: dict) -> Optional[dict]:
    return ((life.get("days") or {}).get(d.isoformat()) or {}).get("event")


def _asked(s: dict) -> dict:
    """A session as it was before an injury changed it, on the day it's on now."""
    return {**s["was"], "id": s["id"], "date": s["date"]} if s.get("was") else s


def _around(sessions: list[dict], life: dict, steps: list) -> list[dict]:
    """Fit the week to an injury. What it rules out goes, a run becomes an easy ride if
    riding is fine, and strength becomes whichever kind is safe. Coming back to running,
    each run takes the next of `steps`, which is used up as it goes so the second week
    carries on from the first. `was` keeps the original, so a week that's saved like this
    goes back to normal once it heals."""
    out, avoid, back = [], set(life.get("avoid") or []), bool(life.get("run_walk"))
    for s in sorted(sessions, key=lambda s: s["date"]):
        needs, was = {"run", "ride"} if s["kind"] == "brick" else {s["kind"]}, {"was": s}
        if s["kind"] == "strength":
            safe = du.safe_strength(s, avoid)
            if safe:
                out.append(s if safe is s else {**safe, **was})
        elif needs & avoid or back and s["kind"] == "brick":
            if "run" in needs and "ride" not in avoid and not any(x["kind"] in ("ride", "brick") and x["date"] == s["date"] for x in sessions if x is not s):
                out.append({**quality.plain({**s, "kind": "ride"}), "note": f"Instead of: {s['title']}. Only if it's pain-free.", **was})
        elif s["kind"] == "run" and back:
            title, minutes, how = steps.pop(0) if len(steps) > 1 else steps[0]
            out.append({**quality.plain(s), "title": title, "minutes": minutes, "how": f"{how} Stop if it hurts more than 3 out of 10.", **was})
        elif s["kind"] == "ride" and life.get("gentle") and s.get("work"):
            out.append({**quality.plain(s), **was})
        else:
            out.append(s)
    return out


# ── The next two weeks ───────────────────────────────────────────────────────

def build(today: date, plan: list[dict], acts: list[dict], races: list[dict], can_run: bool, life: dict,
          outlook: Optional[dict] = None) -> list[dict]:
    """This week and next: stage, targets, what's done and the app's own sessions. With a
    forecast (see weather.outlook), the app's rides avoid the grim days."""
    window, this_monday, avoid = du.season_window(today), monday_of(today), life.get("avoid") or []
    steps = list(life.get("run_walk") or [])
    work = du.commute_ids(acts, life.get("commute_days") or [])
    out = []
    for monday in (this_monday, this_monday + timedelta(days=7)):
        start = max(today, monday)
        days = [monday + timedelta(days=i) for i in range(7)]
        phase = du.phase_for(start, races, window)
        blocked = {d.isoformat() for d in days if (event(d, life) or {}).get("kind") in NO_TRAINING}
        blocked |= {d.isoformat() for d in days if (d.month, d.day) == (12, 25)}  # nothing suggested; they can still add something
        riding = {d.isoformat() for d in days if commutes(d, life)}
        # Pain today says nothing certain about next week, unless it's an injury they're tracking.
        fit, kind = "run" not in avoid and (can_run or monday > today), race_ready.week_kind(monday, races)
        # With a Garmin plan the app fills in around it. Without one it sets the week.
        ours = not any(s["date"] >= today.isoformat() and s.get("status") == "pending" and s["session_type"] != "rest" for s in plan)
        kept = (life.get("set") or {}).get(monday.isoformat())
        whole = ours and kept is None and kind in ("build", "easy") and phase in quality.RIDES
        if whole:
            off = {d.isoformat() for d in days if d.weekday() >= 5 or d in bank_holidays(d.year)}
            late = {(d + timedelta(days=1)).isoformat() for d in [monday - timedelta(days=1), *days] if (event(d, life) or {}).get("kind") == "late_night"}
            sunday = (monday - timedelta(days=1)).isoformat()
            tired = any(str(a["date"])[:10] == sunday and (a.get("duration_s") or 0) >= BIG_MINUTES * 60 for a in acts) or any(
                s["date"] == sunday and is_big(s) for w in out for s in w["suggestions"])
            week = quality.plan_week(monday, start, phase, kind, acts, races, fit, riding, blocked | (du.rest_days_chosen(plan) & {d.isoformat() for d in days}), late, off, outlook or {}, work, tired, "run" in avoid)
            week["suggestions"] = [{**s, "id": f"app-{s['date']}-{s['kind']}"} for s in week["suggestions"]]
        else:
            week = du.fill_week(start, phase, plan, acts, races, fit, riding, blocked, work)
        if whole:
            pass
        elif kept is not None:
            week["suggestions"] = [dict(_asked(s)) for s in kept if s["date"] >= start.isoformat()]
        else:
            if phase != "recover":
                taken = {s["date"] for s in plan if s["session_type"] != "rest" and s.get("status") == "pending"}
                taken |= du.rest_days_chosen(plan) | blocked | {r["date"] for r in races}
                week["suggestions"] = race_ready.stretch(week["suggestions"], race_ready.this_week(acts, races, start), start, taken)
            fixed = {s["date"] for s in plan if s["session_type"] != "rest"} | du.rest_days_chosen(plan) | blocked | {r["date"] for r in races}
            ran = {str(a["date"])[:10] for a in acts if du.sport(a["activity_type"]) == "run"}
            trained = {str(a["date"])[:10] for a in acts if a.get("activity_id") not in work}
            week["suggestions"] = dodge(week["suggestions"], outlook or {}, days, start, fixed | riding | trained, ran | {
                s["date"] for s in plan if s["session_type"] != "rest" and du.session_sport(s) == "run"})
            if ours and phase == "taper":
                week["suggestions"] = quality.openers(week["suggestions"], races)
            week["suggestions"] = [{**s, "id": f"app-{s['date']}-{s['kind']}"} for s in week["suggestions"]]
        if avoid or steps or life.get("gentle"):
            week = {**week, "suggestions": _around(week["suggestions"], life, steps)}
        if kept is not None:
            did = {du.sport(a["activity_type"]) for a in acts if str(a["date"])[:10] == today.isoformat() and a.get("activity_id") not in work}
            week["suggestions"] = [s for s in week["suggestions"] if not (s["date"] == today.isoformat() and ("run" if s["kind"] == "brick" else s["kind"]) in did)]
        rehab = [dict(s) for s in life.get("rehab") or [] if start.isoformat() <= s["date"] <= days[-1].isoformat()]
        if rehab:
            week = {**week, "suggestions": sorted(week["suggestions"] + rehab, key=lambda s: s["date"])}
        out.append({**week, "monday": monday.isoformat(), "start": start.isoformat(), "phase": phase, "arranged": kept is not None})
    return out


def dodge(sessions: list[dict], outlook: dict, days: list[date], start: date, fixed: set[str], runs: set[str]) -> list[dict]:
    """Put the app's rides on days fit for riding. A ride on a grim day goes to a better
    one, swapping with a run if there's one there, since runs don't mind the rain. Days
    in `fixed` are left alone, and runs still never land back to back."""
    out = [dict(s) for s in sessions]
    for ride in sorted((s for s in out if s["kind"] in ("ride", "brick") and s["title"] != "Run off the bike"), key=lambda s: -s["minutes"]):
        old = ride["date"]
        if (outlook.get(old) or {}).get("state") != "grim" or old in fixed:
            continue
        options = []
        for d in days:
            iso = d.isoformat()
            w = outlook.get(iso)
            if d < start or iso == old or iso in fixed or not w or w["state"] == "grim" or (d.weekday() < 5 and ride["minutes"] > 90):
                continue
            there = [s for s in out if s["date"] == iso and s["kind"] != "strength"]
            if any(s["kind"] != "run" for s in there):
                continue
            after = runs | {s["date"] for s in out if s["kind"] in ("run", "brick") and s not in there and s is not ride}
            landing = ([old] if there else []) + ([iso] if ride["kind"] == "brick" else [])
            if any((du._d(x) + timedelta(days=o)).isoformat() in after for x in landing for o in (-1, 1)):
                continue
            weekend = du._d(old).weekday() >= 5
            options.append((weekend and d.weekday() < 5, w["state"] != "good", bool(there), abs((d - du._d(old)).days), iso, there))
        if options:
            *_, iso, there = min(options, key=lambda o: o[:5])
            reason = outlook[old]["text"][0].lower() + outlook[old]["text"][1:]
            for s in there:
                s["date"] = old
            ride.update(date=iso, moved=f"Here rather than {_name(old)}: {reason}.")
    return sorted(out, key=lambda s: s["date"])


def kind_of(s: dict) -> str:
    return s.get("kind") or du.session_sport(s)


def mins_of(s: dict) -> int:
    return s.get("target_duration_min") or s.get("minutes") or 0


def is_big(s: dict) -> bool:
    return kind_of(s) not in ("strength", "rehab") and (mins_of(s) >= BIG_MINUTES or s.get("session_type") in du.HARD_SESSIONS or s["title"].startswith("Long "))


def upcoming(today: date, plan: list[dict], weeks: list[dict]) -> list[dict]:
    """Every session still to do in the two weeks, Garmin's and the app's, in date order."""
    end = (du._d(weeks[-1]["monday"]) + timedelta(days=6)).isoformat()
    mine = [s for s in plan if today.isoformat() <= s["date"] <= end and s["session_type"] != "rest" and s.get("status") == "pending"]
    return sorted(mine + [s for w in weeks for s in w["suggestions"]], key=lambda s: s["date"])


def fingerprint(sessions: list[dict], life: dict) -> str:
    """Changes when the week does, so an old offer can't be applied to a different week."""
    rows = sorted([s["id"], s["date"], s["title"], mins_of(s), s.get("where") or ""] for s in sessions)
    return hashlib.sha256(json.dumps([rows, life], sort_keys=True).encode()).hexdigest()[:16]


# ── Changing it ──────────────────────────────────────────────────────────────

def _date(text: str, today: date, last: date) -> date:
    try:
        d = date.fromisoformat(str(text))
    except ValueError:
        raise ValueError("Dates need to be YYYY-MM-DD.")
    if d < today:
        raise ValueError(f"{d:%A %-d %B} has already gone.")
    if d > last:
        raise ValueError(f"That's too far ahead. The furthest is {last:%A %-d %B}.")
    return d


def run_cap(acts: list[dict], today: date) -> int:
    """The longest sensible run, in minutes: 10% beyond the longest of the last month."""
    km = race_ready.longest(acts, "run", today + timedelta(days=1)) * race_ready.STEP
    return max(30, race_ready.minutes(acts, "run", km)) if km else 30


def propose(today: date, plan: list[dict], acts: list[dict], races: list[dict], can_run: bool, life: dict,
            changes: list[dict], outlook: Optional[dict] = None) -> dict:
    """Work out what `changes` would do, without doing it. Raises ValueError with a
    reason when one of them can't or shouldn't be done."""
    if not changes:
        raise ValueError("Say what to change.")
    before = build(today, plan, acts, races, can_run, life, outlook)
    old = upcoming(today, plan, before)
    plan, life = [dict(s) for s in plan], copy.deepcopy(life)
    days, kept = life.setdefault("days", {}), life.setdefault("set", {})
    lists = {w["monday"]: [dict(s) for s in w["suggestions"]] for w in before}
    last = du._d(before[-1]["monday"]) + timedelta(days=6)
    race_days = {r["date"] for r in races}
    longest, touched, notes, garmin = run_cap(acts, today), set(), [], False

    def find(sid: str) -> tuple[dict, Optional[str]]:
        for m, items in lists.items():
            for s in items:
                if s["id"] == sid:
                    return s, m
        for s in plan:
            if s["id"] == sid and s["date"] >= today.isoformat() and s.get("status") == "pending" and s["session_type"] != "rest":
                return s, None
        raise ValueError(f"There's no session to change with the id {sid or '(none)'}. Use the ids from get_week_plan.")

    def check(kind: str, minutes: int, day: date, longer: bool) -> None:
        if kind in ("run", "brick") and day == today and not can_run:
            raise ValueError("No running today because of the pain or illness they logged. Offer a pain-free easy ride or rest.")
        out = {"run", "ride"} & set(life.get("avoid") or []) & ({"run", "ride"} if kind == "brick" else {kind})
        if out:
            raise ValueError(f"The injury they're tracking rules out {' and '.join('running' if k == 'run' else 'riding' for k in sorted(out))} for now. If it's better, update the injury first.")
        if kind == "strength" and {"strength", "core"} <= set(life.get("avoid") or []):
            raise ValueError("The injuries they're tracking rule out both leg and core strength for now. If it's better, update the injury first.")
        if day.isoformat() in race_days:
            raise ValueError(f"{day:%A} is race day. Nothing else goes on it.")
        if longer and kind == "run" and minutes > longest:
            raise ValueError(f"That run is too long. The longest that's safe right now is {longest} minutes, 10% more than their longest this month. A longer ride is fine.")

    for c in changes:
        do = c.get("action")
        minutes = int(c.get("minutes") or 0)
        if minutes and not 5 <= minutes <= 360:
            raise ValueError("minutes must be between 5 and 360.")
        title, where = str(c.get("title") or "").strip()[:80], str(c.get("where") or "")
        if where not in ("", "indoors", "outside"):
            raise ValueError("where is indoors or outside.")

        if do in ("move", "change", "remove"):
            s, m = find(str(c.get("session_id") or ""))
            kind = kind_of(s)
            if do == "remove":
                if m:
                    lists[m].remove(s)
                    touched |= {m} if kind != "rehab" else set()
                else:
                    s.update(title="Rest day", session_type="rest", target_duration_min=None, target_load=None, adjusted=True)
                continue
            if do == "change" and not (minutes or title or where):
                raise ValueError("Give new minutes, a new title, or indoors or outside.")
            to = _date(c.get("date"), today, last) if do == "move" else du._d(s["date"])
            check(kind, minutes or mins_of(s), to, minutes > mins_of(s))
            if do == "change":
                s.pop("was", None)  # they've picked this version now
                if kind == "strength" and c.get("title"):
                    s["focus"] = "core" if CORE.search(title) else "legs"
            if minutes:
                # A distance in the name would no longer be true.
                if not title and " km" in s["title"]:
                    title = s["title"].split(",")[0]
                s["target_duration_min" if m is None else "minutes"] = minutes
            if where:
                s["where"] = where
            if s.get("work"):
                new = quality.plain(s) if c.get("title") else quality.refit(s)  # renamed, so it's something else now
                s.clear()
                s.update(new)
            if title:
                s["title"] = title
            if m is None:
                garmin = True
                s.update(adjusted=True, **({"target_load": None} if minutes else {}), **({"session_type": "custom"} if c.get("title") else {}))
            elif do == "change" and kind != "rehab":
                touched.add(m)
            if do == "move":
                was = s["date"]
                also = [x for x in lists[monday_of(du._d(was)).isoformat()] if x["title"] == "Run off the bike" and x["date"] == was] if kind == "ride" else []
                for x, home in [(s, m)] + [(x, monday_of(du._d(was)).isoformat()) for x in also]:
                    x["date"] = to.isoformat()
                    if home:
                        new = monday_of(to).isoformat()
                        lists[home].remove(x)
                        lists[new].append(x)
                        touched |= {home, new} if kind != "rehab" else set()
                if s.get("calendar_event_id"):
                    notes.append("The app will offer to move it in your calendar too.")
        elif do == "add":
            kind = str(c.get("sport") or "")
            core = kind == "core" or kind == "strength" and bool(CORE.search(title))
            kind = "strength" if core else kind
            if kind not in SPORTS:
                raise ValueError(f"sport is one of: {', '.join(SPORTS)}, core")
            day = _date(c.get("date"), today, last)
            name, usual, how = du.ROUTINES["core"] if core else du.SUGGESTIONS[kind]
            minutes = minutes or usual
            check(kind, minutes, day, True)
            m = monday_of(day).isoformat()
            there = next((s for s in lists[m] if kind == "strength" == s["kind"] and s["date"] == day.isoformat()), None)
            if there:
                raise ValueError(f"There's already {there['title']} on {day:%A}, id {there['id']}. Change that one, or pick another day.")
            n = 1 + sum(1 for s in old + lists[m] if s["id"].startswith(f"you-{day}-{kind}"))
            lists[m].append({"id": c.get("id") or f"you-{day}-{kind}-{n}", "date": day.isoformat(), "kind": kind, "title": title or (name if kind != "strength" or core else "Strength"),
                             "minutes": minutes, "how": how, **({"where": where} if where else {}), **({"focus": "core" if core else "legs"} if kind == "strength" else {}),
                             **{k: c[k] for k in ("injury", "at") if c.get(k)}})
            touched.add(m)
        elif do == "event":
            day = _date(c.get("date"), today, today + timedelta(days=AHEAD_DAYS)).isoformat()
            kind = str(c.get("event") or "")
            if kind == "none":
                days.get(day, {}).pop("event", None)
            elif kind in EVENTS:
                days.setdefault(day, {})["event"] = {"kind": kind, "label": title or EVENTS[kind]}
            else:
                raise ValueError(f"event is one of: {', '.join(EVENTS)}, none")
        elif do in ("commute", "no_commute"):
            day = _date(c.get("date"), today, today + timedelta(days=AHEAD_DAYS)).isoformat()
            days.setdefault(day, {})["commute"] = do == "commute"
        elif do == "reset":
            m = monday_of(_date(c.get("date"), today, last)).isoformat()
            kept.pop(m, None)
            touched.discard(m)
        else:
            raise ValueError("action is one of: move, change, remove, add, event, commute, no_commute, reset")

    for m in touched:
        kept[m] = sorted(({k: v for k, v in s.items() if k != "moved"} for s in lists[m] if s["kind"] != "rehab"), key=lambda s: s["date"])
    if life.get("rehab"):
        life["rehab"] = sorted((s for items in lists.values() for s in items if s["kind"] == "rehab"), key=lambda s: s["date"])
    recent = (today - timedelta(days=21)).isoformat()
    for box in (days, kept):
        for k in [k for k in box if k < recent or not box[k] and box is days]:
            del box[k]
    after = build(today, plan, acts, races, can_run, life, outlook)
    new = upcoming(today, plan, after)
    if garmin:
        notes.append("Garmin's own calendar and your watch won't change.")
    fresh = [w for w in concerns(today, new, acts, life, last) if w not in concerns(today, old, acts, life, last)]
    return {"plan": plan, "life": life, "weeks": after, "sessions": new, "diff": _diff(old, new, changes, life), "warnings": fresh, "notes": notes}


def _diff(old: list[dict], new: list[dict], changes: list[dict], life: dict) -> list[dict]:
    """What's different, one row each, for the card."""
    rows = []
    was, now = {s["id"]: s for s in old}, {s["id"]: s for s in new}
    gone, came = [s for i, s in was.items() if i not in now], [s for i, s in now.items() if i not in was]
    pairs = [(was[i], now[i]) for i in was if i in now]
    for g in list(gone):  # the app's own sessions are named after their day, so a shifted one looks new
        twin = next((c for c in came if (c["title"], kind_of(c)) == (g["title"], kind_of(g))), None)
        if twin:
            pairs.append((g, twin))
            gone.remove(g)
            came.remove(twin)
    row = lambda s, text: rows.append({"date": s["date"], "title": s["title"], "text": text, "sport": kind_of(s), "value": f"{mins_of(s)} min" if mins_of(s) else ""})
    for a, b in pairs:
        bits = []
        if a["date"] != b["date"]:
            bits.append(f"{_name(a['date'])} to {_name(b['date'])}" if abs((du._d(a["date"]) - du._d(b["date"])).days) < 7
                        else f"{du._d(a['date']):%a %-d %b} to {du._d(b['date']):%a %-d %b}")
        if mins_of(a) != mins_of(b):
            bits.append(f"was {mins_of(a)} min")
        if a["title"] != b["title"] and mins_of(a) == mins_of(b):
            bits.append(f"was {a['title']}")
        if a.get("where") != b.get("where"):
            bits.append(b["where"])
        if bits:
            row(b, (bits[0] if a["date"] != b["date"] else f"{_name(b['date'])}, {bits[0]}") + "".join(f", {x}" for x in bits[1:]))
    for s in came:
        row(s, f"New on {_name(s['date'])}")
    for s in gone:
        rows.append({"date": s["date"], "title": s["title"], "text": f"Taken off {_name(s['date'])}", "sport": kind_of(s), "value": ""})
    for c in changes:
        if c.get("action") in ("event", "commute", "no_commute"):
            d = du._d(c["date"])
            e = event(d, life)
            title = {"commute": "Cycling to work", "no_commute": "Not cycling to work"}.get(c["action"]) or (e["label"] if e else "Plans cleared")
            rows.append({"date": c["date"], "title": title, "text": f"{d:%A %-d %B}", "sport": "other", "value": ""})
    return sorted(rows, key=lambda r: r["date"])


def concerns(today: date, sessions: list[dict], acts: list[dict], life: dict, last: date) -> list[str]:
    """What a coach would raise an eyebrow at. Said on the card, never blocking."""
    out = []
    sessions = [s for s in sessions if kind_of(s) != "rehab"]  # a few minutes on the floor is still a rest day
    by_day: dict[str, list[dict]] = {}
    for s in sessions:
        by_day.setdefault(s["date"], []).append(s)
    ran = {str(a["date"])[:10] for a in acts if du.sport(a["activity_type"]) == "run"}
    runs = {d for d, ss in by_day.items() if any(kind_of(s) in ("run", "brick") for s in ss)}
    big = {d for d, ss in by_day.items() if any(is_big(s) for s in ss)}
    for iso in sorted(by_day):
        d, before = du._d(iso), (du._d(iso) - timedelta(days=1)).isoformat()
        if iso in runs and before in runs | ran:
            out.append(f"{_name(iso)} is a second run day in a row, which is harder on your legs.")
        if iso in big and before in big:
            out.append(f"{_name(before)} and {_name(iso)} are both big days.")
        e, eve = event(d, life), event(du._d(before), life)
        if e and e["kind"] in NO_TRAINING:
            out.append(f"There's still training on {_name(iso)} ({e['label'].lower()}).")
        if eve and eve["kind"] == "late_night" and iso in big:
            out.append(f"{_name(iso)}'s big session follows a late night.")
        if d.weekday() < 5 and d not in bank_holidays(d.year) and any(mins_of(s) > 120 for s in by_day[iso]):
            out.append(f"{_name(iso)} is a work day, so that's a lot to fit in.")
    for monday in {monday_of(today), monday_of(last)}:
        lifts = sum(kind_of(s) == "strength" and monday_of(du._d(s["date"])) == monday for s in sessions)
        if lifts > 3:
            out.append(f"That makes {lifts} strength sessions in a week. Two or three is plenty.")
        week = [(monday + timedelta(days=i)) for i in range(7)]
        moved = {str(a["date"])[:10] for a in acts}
        if all(d.isoformat() in by_day or d.isoformat() in moved or (d >= today and commutes(d, life)) for d in week):
            out.append("There's no rest day that week." if monday > today else "There's no rest day this week.")
    return out


# ── Weather ──────────────────────────────────────────────────────────────────

def has_trainer(equipment: str) -> bool:
    return any(k in (equipment or "").lower() for k in ("zwift", "kickr", "trainer", "turbo"))


def _better_day(day: date, outlook: dict, taken: set[str]) -> str:
    """The other weekend day, when the weather there is fine and it's free of rides."""
    if day.weekday() < 5:
        return ""
    other = (day + timedelta(days=1 if day.weekday() == 5 else -1)).isoformat()
    w = outlook.get(other)
    return _name(other) if w and w["state"] != "grim" and other not in taken else ""


def with_weather(sessions: list[dict], outlook: dict, today: date, trainer: bool) -> list[dict]:
    """Rides move indoors on a grim day. Runs stay outside: the user doesn't mind the wet,
    so only ice and storms get a mention. Changes copies for display, never what's saved."""
    out = []
    rides = {s["date"] for s in sessions if kind_of(s) in ("ride", "brick")}
    for s in sessions:
        w, kind = outlook.get(s["date"]), kind_of(s)
        s = dict(s)
        moved = s.pop("moved", "")
        note = ""
        if not w or s.get("status") == "completed" or kind in ("strength", "rehab"):
            out.append(s)
            continue
        sure = (du._d(s["date"]) - today).days < SURE_DAYS
        if kind == "run":
            if w["danger"]:
                note = w["danger"]
        elif s.get("where") == "indoors" or (not s.get("where") and s.get("equipment_hint") == "indoor trainer"):
            pass
        elif w["state"] == "grim":
            better = _better_day(du._d(s["date"]), outlook, rides) if mins_of(s) >= BIG_MINUTES else ""
            swap = f" {better} looks better if you'd rather ride outside." if better else ""
            if s.get("where") == "outside":
                note = f"{w['text']}. Dress for it."
            elif not sure:
                note = f"{w['text']} so far. {'It may need to go indoors.' if trainer else 'Check nearer the time.'}{swap}"
            elif trainer and s["title"] != "Run off the bike":
                key = "target_duration_min" if s.get("target_duration_min") else "minutes"
                planned = mins_of(s)
                if kind == "ride" and planned > 60:
                    s[key] = max(60, int(round(planned * INDOOR_SHARE / 5) * 5))
                s["where"] = "indoors"
                note = f"{w['text']}, so do {'this' if kind == 'ride' else 'the ride'} indoors." + (f" {mins_of(s)} min inside is worth about {planned} outside." if mins_of(s) != planned else "") + swap
            elif not trainer:
                note = f"{w['text']}. Best moved or skipped.{swap}"
        elif w["state"] == "window":
            note = f"{w['text']}."
        note = " ".join(x for x in (moved, note) if x)
        if note:
            s["note"] = f"{s['note']} {note}" if s.get("note") and not s["note"].startswith("Garmin:") else note
            s["weather"] = True
        out.append(s)
    return out
