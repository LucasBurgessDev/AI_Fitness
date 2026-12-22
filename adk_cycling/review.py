"""
The week in review: what went well, what slipped, and one change for next week. Pure.

Everything is recomputed from the data, so any past week can be opened, and last week's
one change is checked against what actually happened instead of asking.
"""
from __future__ import annotations

from datetime import date, timedelta
from statistics import mean
from typing import Any, Optional

import duathlon as du

SPORTS = {"run": "run", "ride": "ride", "strength": "strength session"}


def week_of(today: date) -> date:
    """Monday of the week to review: this one on a Sunday, otherwise the last full one."""
    monday = today - timedelta(days=today.weekday())
    return monday if today.weekday() == 6 else monday - timedelta(days=7)


def _avg(rows: list[dict], key: str) -> Optional[float]:
    xs = [float(r[key]) for r in rows if r.get(key) is not None]
    return mean(xs) if xs else None


def numbers(monday: date, acts: list[dict], stats: list[dict], food: list[dict],
            mornings: list[dict], evenings: list[dict]) -> dict[str, Any]:
    end = monday + timedelta(days=7)

    def mine(rows: list[dict]) -> list[dict]:
        return [r for r in rows if monday <= du._d(r["date"]) < end]

    a, s, f, m, e = map(mine, (acts, stats, food, mornings, evenings))
    burned = {str(r["date"])[:10]: r["cals_total"] for r in s if r.get("cals_total")}
    f = [r for r in f if r.get("calories_eaten") is not None]
    gaps = [burned[str(r["date"])[:10]] - r["calories_eaten"] for r in f if str(r["date"])[:10] in burned]
    drinks = [float(r["alcohol_drinks"]) for r in e if r.get("alcohol_drinks") is not None]
    moods = [float(r["mood_score"]) for r in m + e if r.get("mood_score")]
    trained = [x for x in a if (x.get("duration_s") or 0) >= 900 and du.sport(x["activity_type"]) != "other"]
    return {
        "sessions": len(trained),
        "by_sport": {k: sum(1 for x in trained if du.sport(x["activity_type"]) == k) for k in SPORTS},
        "active_days": len({str(x["date"])[:10] for x in trained}),
        "hours": sum((x.get("duration_s") or 0) for x in trained) / 3600,
        "run_km": sum((x.get("distance_m") or 0) for x in trained if du.sport(x["activity_type"]) == "run") / 1000,
        "ride_km": sum((x.get("distance_m") or 0) for x in trained if du.sport(x["activity_type"]) == "ride") / 1000,
        "sleep": _avg(s, "sleep_total_hr"),
        "short_nights": sum(1 for r in s if r.get("sleep_total_hr") and r["sleep_total_hr"] < du.SLEEP_EASE_H),
        "steps": _avg(s, "steps"),
        "weight": (w / 2.20462 if (w := _avg(s, "weight_lbs")) else None),
        "food_days": len(f),
        "gap": mean(gaps) if len(gaps) >= 3 else None,
        "protein": _avg(f, "protein_g"),
        "drinks": sum(drinks) if drinks else None,
        "mood": mean(moods) if len(moods) >= 3 else None,
        "checkins": len({str(r["date"])[:10] for r in m + e}),
    }


# The one change. First match wins, so the order is the priority: sleep holds up
# everything else, and there's no steering the food without knowing what was eaten.
# (key, applies when, title, why, how to read next week's result, met when)
def _changes(target_kg: float) -> list[tuple]:
    return [
        ("sleep", lambda n: n["sleep"] is not None and n["sleep"] < 6.5,
         "Average 7 hours' sleep", lambda n: f"You averaged {du.hm(n['sleep'])}. Pick a lights-out time and keep it Sunday to Thursday.",
         lambda n: f"You averaged {du.hm(n['sleep'])}." if n["sleep"] else "There's no sleep data to judge it by.",
         lambda n: bool(n["sleep"] and n["sleep"] >= 6.9)),
        ("food", lambda n: n["food_days"] < 5,
         "Log food on 5 days", lambda n: f"You logged {n['food_days']}. Five is enough to steer by, and a rough total counts.",
         lambda n: f"You logged {n['food_days']}.", lambda n: n["food_days"] >= 5),
        ("move", lambda n: n["active_days"] < 3,
         "Train on 3 days", lambda n: f"You trained on {n['active_days']}. Short and easy counts; the habit matters more than the length.",
         lambda n: f"You trained on {n['active_days']}.", lambda n: n["active_days"] >= 3),
        ("gap", lambda n: n["gap"] is not None and n["gap"] < 150 and (n["weight"] is None or n["weight"] > target_kg + 0.3),
         "Eat about 300 kcal less on rest days", lambda n: "You ate about what you burned. Rest days are the easiest place to trim without hurting training.",
         lambda n: "There weren't enough logged days to tell." if n["gap"] is None
         else f"You averaged {abs(n['gap']):,.0f} kcal a day {'under' if n['gap'] >= 0 else 'over'} what you burned.",
         lambda n: n["gap"] is not None and n["gap"] >= 200),
        ("strength", lambda n: n["by_sport"]["strength"] == 0,
         "Do one 20-minute strength session", lambda n: "You didn't do any. It protects your knees and calves as the running builds.",
         lambda n: f"You did {n['by_sport']['strength']}.", lambda n: n["by_sport"]["strength"] >= 1),
        ("drinks", lambda n: (n["drinks"] or 0) >= 7,
         "Halve the drinks", lambda n: f"You logged {n['drinks']:g}. That's a lot of calories for no fuel.",
         lambda n: "No drinks were logged either way." if n["drinks"] is None else f"You logged {n['drinks']:g}.",
         lambda n: n["drinks"] is not None and n["drinks"] <= 4),
        ("same", lambda n: True, "Do the same again", lambda n: "Nothing needs fixing. Repeating a good week is how fitness gets built.",
         lambda n: f"You trained on {n['active_days']} days.", lambda n: n["active_days"] >= 3),
    ]


def pick_change(n: dict[str, Any], target_kg: float) -> tuple:
    return next(c for c in _changes(target_kg) if c[1](n))


def build(monday: date, today: date, target_kg: float, **data: list[dict]) -> dict[str, Any]:
    now = numbers(monday, **data)
    before = [numbers(monday - timedelta(days=7 * i), **data) for i in range(1, 5)]

    def usual(key: str) -> Optional[float]:
        xs = [b[key] for b in before if b[key] is not None]
        return mean(xs) if len(xs) >= 2 else None

    good: list[str] = []
    slipped: list[str] = []
    n, trained = now, now["sessions"]
    split = ", ".join(f"{c} {SPORTS[k]}{'s' if c != 1 else ''}" for k, c in n["by_sport"].items() if c)
    if n["active_days"] >= 3:
        good.append(f"You trained on {n['active_days']} days: {split}.")
    elif trained:
        slipped.append(f"You trained on only {n['active_days']} day{'s' if n['active_days'] != 1 else ''}: {split}.")
    else:
        slipped.append("There was no training this week.")
    u = usual("hours")
    if u and n["hours"] >= u * 1.25 and n["hours"] - u >= 0.75:
        good.append(f"That's {n['hours']:.1f} hours, up from your usual {u:.1f}.")
    if n["sleep"]:
        if n["sleep"] >= 7:
            good.append(f"You averaged {du.hm(n['sleep'])} of sleep.")
        elif n["sleep"] < 6.5:
            slipped.append(f"You averaged only {du.hm(n['sleep'])} of sleep.")
    if n["short_nights"] >= 2:
        slipped.append(f"{n['short_nights']} nights were under five and a half hours.")
    if n["gap"] is not None:
        if n["gap"] >= 200:
            good.append(f"You ate {n['gap']:,.0f} kcal a day less than you burned, on the days you logged.")
        elif n["gap"] < 0:
            slipped.append(f"You ate {-n['gap']:,.0f} kcal a day more than you burned, on the days you logged.")
    if n["food_days"] >= 5:
        good.append(f"You logged food on {n['food_days']} days.")
    elif n["food_days"] < 4:
        slipped.append(f"Food was logged on {n['food_days']} day{'s' if n['food_days'] != 1 else ''}, so the calorie picture is patchy.")
    w = usual("weight")
    if n["weight"] and w and n["weight"] <= w - 0.4 and n["weight"] > target_kg:
        good.append(f"Your weight averaged {n['weight']:.1f} kg, down {w - n['weight']:.1f} on the month before.")
    elif n["weight"] and w and n["weight"] >= w + 0.6:
        slipped.append(f"Your weight averaged {n['weight']:.1f} kg, up {n['weight'] - w:.1f} on the month before. Some of that can be water.")
    mood = usual("mood")
    if n["mood"] and mood and n["mood"] >= mood + 0.4:
        good.append("Your mood was better than usual.")
    elif n["mood"] and mood and n["mood"] <= mood - 0.4:
        slipped.append("Your mood was lower than usual. Go gently, and tell someone if it hangs around.")

    def row(label: str, key: str, show, better: int = 1) -> dict[str, Any]:
        v, b = n[key], usual(key)
        tone = ""
        if v is not None and b:
            change = (v - b) / abs(b)
            tone = "" if abs(change) < 0.05 or not better else "good" if change * better > 0 else "low"
        return {"label": label, "value": show(v) if v is not None else "–", "usual": show(b) if b is not None else "", "tone": tone}

    last = pick_change(before[0], target_kg)
    title, why = (c := pick_change(n, target_kg))[2], c[3](n)
    return {
        "week": monday.isoformat(), "end": (monday + timedelta(days=6)).isoformat(),
        "so_far": monday <= today < monday + timedelta(days=7),
        "good": good, "slipped": slipped,
        "last_change": {"title": last[2], "result": last[4](n), "met": bool(last[5](n))},
        "change": {"key": c[0], "title": title, "why": why},
        "rows": [
            row("Training", "hours", lambda v: f"{v:.1f} h"), row("Running", "run_km", lambda v: f"{v:.1f} km"),
            row("Riding", "ride_km", lambda v: f"{v:.0f} km"), row("Sleep a night", "sleep", lambda v: f"{v:.1f} h"),
            row("Steps a day", "steps", lambda v: f"{v:,.0f}"), row("Weight", "weight", lambda v: f"{v:.1f} kg", 0),
            row("Protein a day", "protein", lambda v: f"{v:.0f} g"), row("Mood, out of 5", "mood", lambda v: f"{v:.1f}"),
            row("Drinks", "drinks", lambda v: f"{v:g}" if v == int(v) else f"{v:.1f}", -1),
        ],
    }


def notification(r: dict[str, Any]) -> tuple[str, str, str]:
    lead = (r["good"] or r["slipped"] or ["Your week is ready."])[0]
    return "Your week in review 📊", f"{lead} Next week: {r['change']['title'][0].lower()}{r['change']['title'][1:]}.", "/review"
