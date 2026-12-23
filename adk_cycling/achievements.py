"""
Achievements, worked out from the history itself.

Pure logic, no I/O. Nothing here depends on saved progress: every medal and its date
is recomputed from activities, watch data, check-ins and food logs, so a lost or
overwritten file can't wipe a record. season_data.get_achievements() does the reading;
app.py keeps a small list of what has already been announced.
"""
from __future__ import annotations

from datetime import date, timedelta
from typing import Any, Callable, Iterable, Optional

import duathlon as du

STREAK_TIERS = [3, 7, 14, 30, 60, 100, 200, 365]
WEIGHT_FROM = "2026-12-01"  # when this attempt started; earlier lows don't count towards it

WEEKLY_GOALS = {
    "weekly_cycling_km": {"label": "Weekly cycling goal", "unit": "km", "actual": "cycling_km_adjusted"},
    "weekly_running_km": {"label": "Weekly running goal", "unit": "km", "actual": "running_km_adjusted"},
    "weekly_active_days": {"label": "Weekly active days goal", "unit": "days", "actual": "active_days"},
    "weekly_strength": {"label": "Weekly strength goal", "unit": "sessions", "actual": "strength"},
    "weekly_food_days": {"label": "Weekly food logging goal", "unit": "days", "actual": "food_days"},
    "weekly_steps": {"label": "Weekly steps goal", "unit": "steps", "actual": "steps"},
}


def _d(s: Any) -> date:
    return date.fromisoformat(str(s)[:10])


def streak(days: Iterable[Any], today: date) -> dict[str, Any]:
    """Current and longest run of consecutive days, and when each length was first
    reached. Today only ever helps: until it's over, a missing today isn't a miss."""
    have = {_d(d) for d in days}
    reached: dict[int, str] = {}
    best = run = 0
    prev: Optional[date] = None
    for d in sorted(x for x in have if x <= today):
        run = run + 1 if prev and d - prev == timedelta(days=1) else 1
        if run > best:
            best = run
            reached[run] = d.isoformat()
        prev = d
    current = run if prev and (today - prev).days <= 1 else 0
    return {"current": current, "best": best, "reached": reached}


def _family(key: str, group: str, title: str, unit: str, tiers: list[float], value: float,
            earned: dict[float, str], pct: Optional[Callable[[float], float]] = None, how: str = "") -> dict[str, Any]:
    left = [t for t in tiers if t not in earned]
    nxt = left[0] if left else None
    done = 0 if nxt is None else (pct(nxt) if pct else value / nxt)
    return {
        "key": key, "group": group, "title": title, "unit": unit, "how": how,
        "value": round(value, 1),
        "tiers": [{"id": f"{key}:{t:g}", "tier": t, "date": earned.get(t)} for t in tiers],
        "next": nxt, "pct": max(0, min(99, int(done * 100))) if nxt is not None else 100,
    }


def _total(rows: list[tuple[str, float]], tiers: list[float]) -> tuple[float, dict[float, str]]:
    total, earned = 0.0, {}
    for day, amount in sorted(rows):
        total += amount
        for t in tiers:
            if t not in earned and total >= t:
                earned[t] = day
    return total, earned


def _longest(rows: list[tuple[str, float]], tiers: list[float]) -> tuple[float, dict[float, str]]:
    best, earned = 0.0, {}
    for day, amount in sorted(rows):
        best = max(best, amount)
        for t in tiers:
            if t not in earned and amount >= t:
                earned[t] = day
    return best, earned


def _weight(rows: list[tuple[str, float]], target: float) -> Optional[dict[str, Any]]:
    """Uses the average of the last three weigh-ins (within three weeks), so one light
    morning doesn't earn anything. Weigh-ins come once or twice a week."""
    rows = sorted(r for r in rows if r[0] >= WEIGHT_FROM)
    avg = [(c[0], (a[1] + b[1] + c[1]) / 3) for a, b, c in zip(rows, rows[1:], rows[2:])
           if (_d(c[0]) - _d(a[0])).days <= 21]
    if not avg or avg[0][1] <= target:
        return None
    start, now = avg[0][1], avg[-1][1]
    step = int(start) - 1
    tiers = [float(t) for t in range(step - step % 2, int(target), -2) if t > target] + [float(target)]
    earned = {t: next(d for d, kg in avg if kg <= t) for t in tiers if any(kg <= t for _, kg in avg)}
    return _family("weight", "Health", "Weight", "kg", tiers, now, earned, lambda t: (start - now) / (start - t),
                   "The average of your last three weigh-ins")


def collection(acts: list[dict], stats: list[dict], checkin_days: list[Any], food_days: list[Any],
               goal_weeks: list[tuple[str, str]], races: list[dict], target_kg: float, today: date) -> dict[str, Any]:
    """`stats` rows: date, steps, step_goal, sleep_total_hr, weight_lbs.
    `goal_weeks`: (goal key, date it was hit)."""
    iso = today.isoformat()
    by = lambda kind: [a for a in acts if du.sport(a.get("activity_type")) == kind]
    km = lambda rows: [(str(a["date"])[:10], (a.get("distance_m") or 0) / 1000) for a in rows]
    ones = lambda days: [(str(d)[:10], 1.0) for d in days]
    runs, rides = km(by("run")), km(by("ride"))
    finished = [r["date"] for r in races if r["date"] <= iso
                and du.stitch_race([a for a in acts if str(a["date"])[:10] == r["date"]])]
    weeks = {}
    for key, day in sorted(goal_weeks, key=lambda g: g[1]):
        d = _d(day)
        weeks.setdefault((key, d - timedelta(days=d.weekday())), str(day)[:10])

    out = []
    for key, title, unit, tiers, how, fn, rows in (
        ("races", "Duathlons finished", "", [1, 3, 5, 10], "Counted from your race calendar and recordings", _total, ones(finished)),
        ("longest_run", "Longest run", "km", [3, 5, 8, 10, 15, 21.1], "In one go", _longest, runs),
        ("longest_ride", "Longest ride", "km", [20, 40, 60, 80, 100, 160], "In one go", _longest, rides),
        ("bricks", "Bricks", "", [1, 5, 10, 20, 40], "A ride with a run straight after", _total,
         ones(b["date"] for b in du.find_bricks(acts))),
        ("run_total", "Running distance", "km", [25, 50, 100, 250, 500, 1000], "All your runs added up", _total, runs),
        ("ride_total", "Cycling distance", "km", [500, 1000, 2500, 5000, 10000, 20000], "All your rides added up", _total, rides),
        ("strength", "Strength sessions", "", [1, 10, 25, 50, 100], "Recorded on your watch", _total,
         ones(a["date"] for a in by("strength"))),
    ):
        value, earned = fn(rows, tiers)
        out.append(_family(key, "Training", title, unit, tiers, value, earned, how=how))

    if (w := _weight([(str(r["date"])[:10], float(r["weight_lbs"]) / 2.20462) for r in stats if r.get("weight_lbs")], target_kg)):
        out.append(w)
    value, earned = _total(ones(weeks.values()), [1, 5, 10, 25, 50, 100])
    out.append(_family("goals", "Health", "Weekly goals hit", "", [1, 5, 10, 25, 50, 100], value, earned,
                       how="Any of the weekly goals on your Goals page"))
    food = {str(d)[:10] for d in food_days}
    value, earned = _total(ones(food), [10, 50, 100, 200, 365])
    out.append(_family("food", "Health", "Days of food logged", "", [10, 50, 100, 200, 365], value, earned,
                       how="Any day with calories entered"))

    # Shown on the Goals page. Active days in a row isn't: it would reward never resting.
    s = streak(food, today)
    streaks = {"food": {"current": s["current"], "best": s["best"]}}
    for key, title, how, days in (
        ("active_days", "Active days in a row", "Any recorded activity", [a["date"] for a in acts]),
        ("sleep_goal", "Good sleep in a row", "Seven hours or more", [r["date"] for r in stats if (r.get("sleep_total_hr") or 0) >= 7]),
        ("step_goal", "Step goal in a row", "Your watch's daily goal", [r["date"] for r in stats if r.get("steps") and r.get("step_goal") and r["steps"] >= r["step_goal"]]),
        ("checkin", "Check-ins in a row", "Morning or evening", checkin_days),
    ):
        s = streak(days, today)
        streaks[key] = {"current": s["current"], "best": s["best"]}
        tiers = STREAK_TIERS if key != "active_days" else [t for t in STREAK_TIERS if t <= 3 or t in s["reached"]]
        fam = _family(f"streak_{key}", "Streaks", title, "days", tiers, s["current"],
                      {t: s["reached"][t] for t in tiers if t in s["reached"]}, how=how)
        out.append({**fam, "best": s["best"]})

    medals = [{"id": t["id"], "tier": t["tier"], "date": t["date"], "title": f["title"], "unit": f["unit"], "key": f["key"]}
              for f in out for t in f["tiers"] if t["date"]]
    medals.sort(key=lambda m: (m["date"], m["tier"]), reverse=True)
    # Nearest first, but only things already under way.
    close = sorted((f for f in out if f["next"] is not None and f["pct"] > 0), key=lambda f: -f["pct"])
    return {
        "families": out, "medals": medals, "streaks": streaks,
        "earned": len(medals), "total": sum(len(f["tiers"]) for f in out),
        "next_up": [f["key"] for f in close[:3]],
    }


def weekly_hits(kpis: dict[str, Any], actuals: dict[str, Any], week_start: str) -> list[dict[str, Any]]:
    """Weekly goals met so far this week. The id is stable for the week."""
    hits = []
    for key, meta in WEEKLY_GOALS.items():
        cfg = kpis.get(key) or {}
        target, actual = float(cfg.get("target") or 0), actuals.get(meta["actual"])
        if cfg.get("enabled") and target > 0 and actual is not None and actual >= target:
            hits.append({"id": f"week:{key}:{week_start}", "key": key, "label": meta["label"],
                         "unit": meta["unit"], "value": actual, "target": target})
    return hits


def medal_text(m: dict[str, Any]) -> str:
    n = f"{m['tier']:,.0f}" if float(m["tier"]).is_integer() else f"{m['tier']:g}"
    return f"{m['title']}: {n}{' ' + m['unit'] if m['unit'] else ''}"
