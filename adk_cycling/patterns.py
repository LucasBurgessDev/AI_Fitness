"""
Does what you did in the day go with how you slept and woke? Pure.

Honest by design. Each answer is measured against the fortnight either side, so a new
watch or getting fitter over a season can't pass for an effect. A difference is only
reported if shuffling the days at random would almost never produce one that big, and
"no clear difference" is an answer too. Even then it's a link, not a cause.
"""
from __future__ import annotations

import random
from datetime import date, timedelta
from statistics import mean, median
from typing import Any, Callable, Optional

import duathlon as du

MIN_DAYS = 10     # with, and without
SHUFFLES = 2000
CHANCE = 0.01     # sixteen questions get asked, so one in twenty would throw up flukes

HABITS: list[tuple[str, str, Callable[[dict], Optional[bool]]]] = [
    ("train", "Training days", lambda d: d["trained"]),
    ("drinks", "Days with a drink", lambda d: None if d.get("alcohol_drinks") is None else float(d["alcohol_drinks"]) > 0),
    ("late", "Working late", lambda d: d.get("worked_late")),
    ("chocolate", "Days with chocolate", lambda d: None if d.get("chocolate") is None else d["chocolate"] not in ("None", "")),
]
# key, name, smallest difference worth mentioning, 1 if more is better, how to say it
RESULTS = [
    ("sleep_total_hr", "sleep", 0.35, 1, lambda v: f"{round(v * 60)} min {{}} sleep"),
    ("body_battery_high", "Body Battery", 5, 1, lambda v: f"Body Battery charges {v:.0f} {{}}"),
    ("rhr", "resting heart rate", 1.5, -1, lambda v: f"resting heart rate {v:.0f} bpm {{}}"),
    ("mood", "morning mood", 0.3, 1, lambda v: f"morning mood {v:.1f} {{}}, out of 5"),
]
WORDS = {"sleep_total_hr": ("more", "less")}
NOTES = {
    ("train", "rhr"): "Normal: your heart is still recovering. It's why hard days need easy ones after them.",
    ("train", "body_battery_high"): "Normal after a hard day, and a reason to put easy days in between.",
    ("drinks", "rhr"): "Alcohol keeps your heart working overnight.",
}


def _against_nearby(series: dict[date, float]) -> dict[date, float]:
    """Each day minus the median of the fortnight either side."""
    out = {}
    for d, v in series.items():
        near = [series[x] for i in range(-14, 15) if i and (x := d + timedelta(days=i)) in series]
        if len(near) >= 8:
            out[d] = v - median(near)
    return out


def _chance(yes: list[float], no: list[float]) -> float:
    """How often shuffling the days gives a gap at least this big."""
    gap, pool, k, rng, hits = abs(mean(yes) - mean(no)), yes + no, len(yes), random.Random(7), 0
    total = sum(pool)
    for _ in range(SHUFFLES):
        s = sum(rng.sample(pool, k))
        hits += abs(s / k - (total - s) / (len(pool) - k)) >= gap - 1e-9
    return hits / SHUFFLES


def find(evenings: list[dict], nights: list[dict], mornings: list[dict], acts: list[dict]) -> dict[str, Any]:
    """Day D's evening check-in and training against the night that follows, which
    Garmin files under D+1."""
    trained = {du._d(a["date"]) for a in acts if du.sport(a["activity_type"]) != "other" and (a.get("duration_s") or 0) >= 1200}
    days = {du._d(e["date"]): {**e, "trained": du._d(e["date"]) in trained} for e in evenings}
    series = {key: {du._d(r["date"]): float(r[key]) for r in nights if r.get(key)}
              for key in ("sleep_total_hr", "body_battery_high", "rhr")}
    # Body Battery only means "charged overnight" when a night was recorded.
    series["body_battery_high"] = {d: v for d, v in series["body_battery_high"].items() if d in series["sleep_total_hr"]}
    series["mood"] = {du._d(r["date"]): float(r["mood_score"]) for r in mornings if r.get("mood_score")}
    flat = {k: _against_nearby(s) for k, s in series.items()}

    out = []
    for hkey, label, did in HABITS:
        links, checked = [], 0
        most = 0
        for key, name, least, better, say in RESULTS:
            yes = [flat[key][n] for d, e in days.items() if did(e) is True and (n := d + timedelta(days=1)) in flat[key]]
            no = [flat[key][n] for d, e in days.items() if did(e) is False and (n := d + timedelta(days=1)) in flat[key]]
            most = max(most, min(len(yes), len(no)))
            if min(len(yes), len(no)) < MIN_DAYS:
                continue
            checked += 1
            gap = mean(yes) - mean(no)
            if abs(gap) >= least and _chance(yes, no) < CHANCE:
                more, less = WORDS.get(key, ("higher", "lower"))
                links.append({"text": say(abs(gap)).format(more if gap > 0 else less), "good": gap * better > 0,
                              "days": len(yes), "note": NOTES.get((hkey, key), "") if gap * better < 0 else ""})
        out.append({"key": hkey, "label": label, "links": links,
                    "state": "link" if links else "none" if checked else "waiting", "need": max(MIN_DAYS - most, 0)})
    return {"habits": out, "evenings": len(days)}
