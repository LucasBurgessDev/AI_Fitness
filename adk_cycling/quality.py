"""
The whole week, for when no Garmin Coach plan is setting it. Pure.

A week is a long ride, a long run, one harder ride and an easy run or two, plus strength.
One of the runs gets quicker once running is a habit. Easy weeks have nothing hard, and
race weeks and recovery are left to duathlon.fill_week. Which step they're on comes from
the weeks they've actually trained, so missed weeks don't pile up.

A hard session is an ordinary app session plus `work`: {"reps", "secs", "rest", "effort"}.
"""
from __future__ import annotations

from datetime import date, timedelta
from itertools import permutations
from typing import Optional

import duathlon as du
import race_ready

HANDOVER = date(2026, 12, 28)  # the first week the app planned by itself; steps count from here
STEP_WEEKS = 10                # trained weeks further back than this no longer count
EFFORT = {
    "steady": "7 out of 10: short sentences only",
    "hard": "8 out of 10: a few words at most",
    "sharp": "9 out of 10: short and strong",
    "quick": "quick but relaxed, not a sprint",
}
# (reps, seconds, easy seconds between, effort), a step a week.
RIDES = {
    "foundation": [(3, 480, 240, "steady"), (3, 600, 240, "steady"), (3, 720, 240, "steady"), (4, 360, 180, "hard"), (4, 480, 240, "hard"), (3, 600, 300, "hard")],
    "build": [(4, 480, 240, "hard"), (5, 180, 180, "sharp"), (3, 600, 300, "hard"), (5, 240, 180, "sharp"), (3, 720, 300, "hard")],
    "sharpen": [(2, 900, 300, "hard"), (5, 180, 180, "sharp"), (2, 1200, 300, "hard")],
    "race_season": [(4, 240, 180, "sharp"), (3, 480, 240, "hard")],
}
LONG_RACE_KM = 60  # beyond this the race is ridden steadily, so the race work is too
LONG_RIDES = [(2, 1200, 300, "steady"), (3, 900, 300, "steady"), (2, 1500, 300, "steady")]
RUNS = {
    "foundation": [(4, 20, 100, "quick"), (6, 20, 100, "quick"), (8, 20, 100, "quick")],
    "build": [(3, 180, 120, "steady"), (3, 240, 120, "steady"), (4, 240, 120, "steady"), (3, 360, 120, "steady")],
    "sharpen": [(4, 240, 120, "hard"), (3, 360, 120, "hard")],
    "race_season": [(6, 20, 100, "quick"), (4, 180, 120, "hard")],
}
OPENERS = (4, 60, 180, "sharp")
EASY_ENDS = {"ride": 15, "run": 10, "brick": 15}  # least warm-up and cool-down together, minutes
SHORT = {"ride": "Hard ride", "run": "Quicker run", "brick": "Hard brick"}


def _time(secs: int) -> str:
    return f"{secs // 60} min" if secs >= 60 else f"{secs} sec"


def block(work: dict) -> float:
    """Minutes from the first effort to the last."""
    return (work["reps"] * work["secs"] + (work["reps"] - 1) * work["rest"]) / 60


def make(s: dict, step: tuple, minutes: Optional[int] = None) -> dict:
    """The session with these efforts in it, as many as its length has room for."""
    reps, secs, rest, effort = step
    kind = s["kind"]
    minutes = minutes or s["minutes"]
    riding = minutes - 15 if kind == "brick" else minutes  # the run at the end is 15
    while reps and block({"reps": reps, "secs": secs, "rest": rest}) + EASY_ENDS[kind] > riding:
        reps -= 1
    if reps < 2:
        return plain({**s, "minutes": minutes})
    how = f"Warm up well. {reps} × {_time(secs)} at {EFFORT[effort]}. {_time(rest)} easy between. Cool down."
    if kind == "brick":
        how += " Then straight into 15 min running" + (", the first 8 at race effort." if s.get("race_run") else ", easy.")
    return {**s, "minutes": minutes, "title": f"{SHORT[kind] if effort != 'quick' else 'Easy run with pick-ups'}, {reps} × {_time(secs)}", "how": how,
            "session_type": "intervals" if effort != "quick" else "strides", "work": {"reps": reps, "secs": secs, "rest": rest, "effort": effort}}


def plain(s: dict) -> dict:
    """The same session with the hard part taken out."""
    title, _, how = du.SUGGESTIONS[s["kind"]]
    return {**{k: v for k, v in s.items() if k not in ("work", "session_type", "race_run")}, "title": title, "how": how}


def refit(s: dict) -> dict:
    """After its length was changed."""
    w = s.get("work")
    return make(s, (w["reps"], w["secs"], w["rest"], w["effort"])) if w else s


def _monday(d: date) -> date:
    return d - timedelta(days=d.weekday())


def _weeks(acts: list[dict], kind: str, monday: date, weeks: int, least: int, minutes: int, since: date = date.min) -> int:
    """How many of the last weeks had at least this many sessions of this length."""
    n: dict[date, int] = {}
    for a in acts:
        d = du._d(a["date"])
        if du.sport(a["activity_type"]) == kind and max(since, monday - timedelta(weeks=weeks)) <= d < monday and (a.get("duration_s") or 0) >= minutes * 60:
            n[_monday(d)] = n.get(_monday(d), 0) + 1
    return sum(1 for v in n.values() if v >= least)


def runs_ready(acts: list[dict], monday: date) -> bool:
    """Running is a habit: at least twice a week in four of the last six."""
    return _weeks(acts, "run", monday, 6, 2, 15) >= 4


def already_hard(acts: list[dict], monday: date, today: date, minutes: float, effort: str) -> bool:
    """A ride this week that was hard enough to count, whatever it was meant to be."""
    zones = (3, 4, 5) if effort == "steady" else (4, 5)
    return any(du.sport(a["activity_type"]) == "ride" and monday <= du._d(a["date"]) <= today
               and sum(a.get(f"hr_zone_{z}_secs") or 0 for z in zones) / 60 >= minutes for a in acts)


def openers(sessions: list[dict], races: list[dict]) -> list[dict]:
    """Race week: a few short efforts in one easy ride, not the day before."""
    out = [dict(s) for s in sessions]
    for i, s in enumerate(out):
        if s["kind"] == "ride" and not s["title"].startswith("Long ") and (du._d(s["date"]) + timedelta(days=1)).isoformat() not in {r["date"] for r in races}:
            out[i] = make(s, OPENERS, 40)
            break
    return out


def _step(phase: str, level: int, races: list[dict], start: date) -> tuple:
    nxt = next((r for r in sorted(races, key=lambda r: r["date"]) if r["date"] >= start.isoformat() and r.get("priority", "B") in ("A", "B")), None)
    steps = LONG_RIDES if phase == "sharpen" and nxt and float(nxt.get("bike_km") or 0) >= LONG_RACE_KM else RIDES[phase]
    # Foundation builds up and holds at the top. Later stages take turns, week by week.
    return steps[min(level, len(steps) - 1)] if phase == "foundation" else steps[(start - HANDOVER).days // 7 % len(steps)]


def _wanted(phase: str, kind: str, monday: date, start: date, acts: list[dict], proper: list[dict], races: list[dict],
            commuting: bool, can_run: bool) -> list[dict]:
    """What the week still needs, most important first. `role` is only for placing it."""
    week = [a for a in proper if monday <= du._d(a["date"]) <= start]
    long = race_ready.this_week(proper, races, start) or {}
    out = []

    def one(role: str, sport: str, minutes: int = 0, **more) -> dict:
        title, usual, how = du.SUGGESTIONS[sport]
        out.append({"role": role, "kind": sport, "title": title, "minutes": minutes or usual, "how": how, **more})
        return out[-1]

    t = long.get("ride")
    if not (t and t["done"]):
        if t:
            one("long", "ride", max(t["minutes"], 60), title=f"Long ride, {t['km']:g} km", how="All easy. Eat and drink every half hour from the start, as you will on race day.")
        elif not any((a.get("duration_s") or 0) >= 3000 and du.sport(a["activity_type"]) == "ride" for a in week):
            one("long", "ride", 60)

    recent = sum(1 for a in acts if du.sport(a["activity_type"]) == "run" and monday - timedelta(days=28) <= du._d(a["date"]) < monday)
    runs = min(du.PHASES[phase]["targets"]["run"], round(recent / 4) + 1) - sum(du.sport(a["activity_type"]) == "run" for a in week)
    t = long.get("run")
    if can_run and runs > 0:
        s = one("run", "run")
        if t and not t["done"] and t["minutes"] > s["minutes"]:
            s.update(role="long run", minutes=t["minutes"], title=f"Long run, {t['km']:g} km", how="All easy. Walk breaks are fine; the distance is the point.")

    level = _weeks(proper, "ride", monday, STEP_WEEKS, 1, 40, HANDOVER)
    step = _step(phase, level, races, start)
    if kind == "build" and not already_hard(proper, monday, start, step[0] * step[1] / 60, step[3]):
        off_bike = can_run and du.PHASES[phase]["targets"]["brick"] > 0 and not du.find_bricks(week)
        need = int(-(-(block(dict(zip(("reps", "secs", "rest"), step))) + EASY_ENDS["ride"]) // 5) * 5) + 15 * off_bike
        s = one("hard", "brick" if off_bike else "ride", need, **({"race_run": True} if off_bike and phase != "build" and runs_ready(acts, monday) else {}))
        s.update(make(s, step))
    elif kind == "easy" and not commuting and not any(du.sport(a["activity_type"]) == "ride" for a in week):
        one("ride", "ride")

    for n in range(1, runs if can_run else 0):
        s = one("run", "run")
        if n == 1 and kind == "build" and runs_ready(acts, monday):
            fit = _weeks(acts, "run", monday, STEP_WEEKS, 2, 15, HANDOVER)
            step = RUNS[phase][min(max(fit - 4, 0), len(RUNS[phase]) - 1)]
            need = int(-(-(block(dict(zip(("reps", "secs", "rest"), step))) + EASY_ENDS["run"]) // 5) * 5)
            s.update(make(s, step, max(s["minutes"], need) if t and t["minutes"] >= need else None))
    return out


def plan_week(monday: date, start: date, phase: str, kind: str, acts: list[dict], races: list[dict], can_run: bool, riding: set[str],
              closed: set[str], late: set[str], days_off: set[str], outlook: dict, work_rides: set = frozenset(), tired: bool = False, hurt: bool = False) -> dict:
    """Decide what the week needs, then try every way of laying it out and keep the best.
    riding: days they cycle to work. closed: days with no time, or that they've made rest.
    late: days after a late night. days_off: weekends and bank holidays. tired: the day
    before this week was a big one. hurt: an injury has taken the runs out, so there's room
    for one more strength session (see duathlon.safe_strength for what it becomes)."""
    days = [(monday + timedelta(days=i)).isoformat() for i in range(7)]
    proper = [a for a in acts if a.get("activity_id") not in work_rides]
    race_days = {r["date"] for r in races}
    trained, moved = {str(a["date"])[:10] for a in proper}, {str(a["date"])[:10] for a in acts}
    ran = {str(a["date"])[:10] for a in acts if du.sport(a["activity_type"]) == "run"} | race_days
    shift = lambda d, n: (du._d(d) + timedelta(days=n)).isoformat()
    ahead = [d for d in days if d >= start.isoformat()]
    open_ = [d for d in ahead if d not in closed | race_days | trained]
    rested = any(d < start.isoformat() and d not in moved for d in days) or any(d in closed and d not in riding for d in days)
    on_foot = lambda s: s["kind"] in ("run", "brick")

    def cost(s: dict, d: str, outlook: dict) -> Optional[float]:
        """How well one session suits one day. None: not at all."""
        role, home, w = s["role"], d in days_off, (outlook.get(d) or {}).get("state")
        if on_foot(s) and (shift(d, -1) in ran or shift(d, 1) in ran):
            return None
        if s["kind"] != "run" and d in riding:
            return None
        if role in ("long", "long run", "hard") and shift(d, 1) in race_days:
            return None
        if role == "long":
            return (0.2 * (du._d(d).weekday() < 5) if home else 9 if s["minutes"] > 90 else 3) + (4 if w == "grim" else 0) + 2 * (d in late) + 0.2 * (du._d(d).weekday() == 6)
        if role == "long run":
            return (0 if home else 7 if s["minutes"] > 75 else 1) + 2 * (d in riding) + 2 * (d in late) + (9 if (outlook.get(d) or {}).get("danger") else 0)
        if role == "hard":
            return 4 * (d in late) + (w == "grim") + 0.5 * home + 0.3 * (du._d(d).weekday() == 4)
        return 0.5 * home + 0.5 * (d in riding) + (9 if s["kind"] == "run" and (outlook.get(d) or {}).get("danger") else 0)

    CLASH = {frozenset(("long", "hard")): 4, frozenset(("long run", "hard")): 3, frozenset(("long", "long run")): 1.5}

    def lay_out(want: list[dict], outlook: dict) -> Optional[list[dict]]:
        table = [{d: c for d in open_ if (c := cost(s, d, outlook)) is not None} for s in want]
        best, found = None, None
        for picked in permutations(open_, len(want)):
            if any(d not in t for d, t in zip(picked, table)):
                continue
            if not rested and all(d in picked or d in riding or d in moved | race_days for d in ahead):
                continue
            feet = {d for s, d in zip(want, picked) if on_foot(s)}
            if any(shift(d, 1) in feet for d in feet):
                continue
            total = sum(t[d] for d, t in zip(picked, table))
            total += 3 * sum(tired and d == monday.isoformat() and s["role"] in ("long", "long run", "hard") for s, d in zip(want, picked))
            total += 0.35 * sum(shift(d, n) in trained or (n == 1 and shift(d, n) in picked) for d in picked for n in (-1, 1))  # spread out, all else equal
            for i, a in enumerate(picked):
                for j in range(i + 1, len(picked)):
                    if abs((du._d(a) - du._d(picked[j])).days) == 1:
                        total += CLASH.get(frozenset((want[i]["role"], want[j]["role"])), 0)
            if best is None or (total, picked) < best:
                best, found = (total, picked), [{**s, "date": d} for s, d in zip(want, picked)]
        return found

    want = _wanted(phase, kind, monday, start, acts, proper, races, bool(riding), can_run)
    out = lay_out(want, outlook)
    while out is None:  # not enough days: let the least important go
        want.pop()
        out = lay_out(want, outlook)
    # Keeping a spare easy run isn't worth a long ride before or after work.
    squeezed = lambda o: any(s["role"] == "long" and s["minutes"] > 90 and s["date"] not in days_off for s in o)
    if squeezed(out) and want[-1]["role"] == "run":
        fewer = lay_out(want[:-1], outlook)
        if fewer and not squeezed(fewer):
            want, out = want[:-1], fewer
    ride = next((s for s in out if s["role"] == "long"), None)
    if ride:
        was = next(s["date"] for s in lay_out(want, {}) if s["role"] == "long")
        w = outlook.get(was) or {}
        if was != ride["date"] and w.get("state") == "grim":
            ride["moved"] = f"Here rather than {du._d(was):%A}: {w['text'][0].lower()}{w['text'][1:]}."

    done = [a for a in proper if str(a["date"])[:10] in days]
    did = {k: sum(du.sport(a["activity_type"]) == k for a in done) for k in ("run", "ride", "strength")}
    did["ride"] += any(d in moved - trained for d in days)
    did["brick"] = len(du.find_bricks(done))
    # Strength shares a day with something, never the day before a big one.
    lifted = {str(a["date"])[:10] for a in done if du.sport(a["activity_type"]) == "strength"}
    main, big = {s["date"] for s in out}, {s["date"] for s in out if s["role"] in ("long", "long run", "hard")} | race_days
    empty = [d for d in ahead if d not in main | riding | moved | race_days]
    goal = du.PHASES[phase]["targets"]["strength"] + hurt
    for n in range(did["strength"], goal):
        spots = [d for d in ahead if d not in closed | race_days | lifted and shift(d, 1) not in big and not any(shift(d, n) in lifted for n in (-1, 1))
                 and (rested or [x for x in empty if x != d])]
        if not spots:
            break
        d = min(spots, key=lambda d: (d in empty, d in big, d))
        lifted.add(d)
        empty = [x for x in empty if x != d]
        out.append({"role": "", "kind": "strength", **du.strength(n, goal, monday), "date": d})
    to_come = lambda k: sum(s["kind"] == k for s in out)
    targets = {k: did[k] + to_come(k) for k in did}
    targets["ride"] += bool({d for d in riding if d >= start.isoformat()}) and not any(d in moved - trained for d in days)
    return {"targets": targets, "done": did, "suggestions": sorted(({k: v for k, v in s.items() if k != "role"} for s in out), key=lambda s: s["date"])}
