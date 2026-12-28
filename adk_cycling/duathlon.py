"""
Duathlon season logic. Pure functions only — no BigQuery, GCS or clock access, so
every rule here can be tested (see tests/test_duathlon.py). season_data.py does
the I/O and passes plain rows in.

House rule carried over from the rest of the app: no FTP/TSS/CTL jargon in any
string a user sees. Pace, heart rate, distance and time only.

Numbers marked ASSUMPTION are sensible coaching defaults, not measurements of this
user. They're named constants so they can be tuned once real race data exists.
"""
from __future__ import annotations

from datetime import date, datetime, timedelta
from statistics import mean, median
from typing import Any, Optional

RUN_TYPES = {"running", "treadmill_running", "trail_running"}
RIDE_TYPES = {
    "cycling", "road_cycling", "road_biking", "gravel_cycling", "mountain_biking",
    "indoor_cycling", "virtual_ride", "spinning",
}
INDOOR_RIDE_TYPES = {"indoor_cycling", "virtual_ride", "spinning"}
HARD_SESSIONS = {
    "tempo", "tempo_run", "sweet_spot", "hill_repeats", "intervals",
    "race_pace_long", "race_pace_long_run", "long_endurance", "long_run",
}
LOWER_LIMB = {"foot", "ankle", "achilles", "calf", "shin", "knee", "hamstring", "quad", "hip", "glute"}
BODY_AREAS = sorted(LOWER_LIMB) + ["back", "neck", "shoulder", "other"]


def sport(activity_type: Optional[str]) -> str:
    t = (activity_type or "").lower()
    if t in RUN_TYPES:
        return "run"
    if t in RIDE_TYPES:
        return "ride"
    return {"strength_training": "strength", "multi_sport": "multisport", "rehab": "rehab"}.get(t, "other")


def _d(s: str) -> date:
    return date.fromisoformat(str(s)[:10])


def _start(a: dict) -> Optional[datetime]:
    try:
        return datetime.fromisoformat(str(a.get("start_time_local") or "")).replace(tzinfo=None)
    except ValueError:
        return None


def _span(a: dict) -> Optional[tuple[datetime, datetime]]:
    s = _start(a)
    return (s, s + timedelta(seconds=a.get("duration_s") or 0)) if s else None


def drop_double_recordings(activities: list[dict]) -> list[dict]:
    """Wearing the watch while the bike computer records gives two copies of one
    ride. Where two same-sport activities overlap by more than half of the shorter
    one, keep the copy with more distance."""
    kept: list[dict] = []
    for a in sorted(activities, key=lambda x: -(x.get("distance_m") or 0)):
        sa = _span(a)
        clash = False
        for b in kept:
            sb = _span(b)
            if not sa or not sb or sport(a.get("activity_type")) != sport(b.get("activity_type")):
                continue
            overlap = (min(sa[1], sb[1]) - max(sa[0], sb[0])).total_seconds()
            shorter = min(a.get("duration_s") or 0, b.get("duration_s") or 0)
            if shorter > 0 and overlap > shorter / 2:
                clash = True
                break
        if not clash:
            kept.append(a)
    return sorted(kept, key=lambda x: str(x.get("start_time_local") or x.get("date")))


def commute_ids(activities: list[dict], usual: list[int]) -> set:
    """Rides that were the way to work or home: short, outdoors, on a weekday at commuting
    time, and either on a usual commuting day or one of a pair."""
    found: dict[str, list[dict]] = {}
    for a in activities:
        at = _start(a)
        if (at and at.weekday() < 5 and (5 <= at.hour < 10 or 15 <= at.hour < 21) and sport(a.get("activity_type")) == "ride"
                and a.get("activity_type") not in INDOOR_RIDE_TYPES and (a.get("distance_m") or 0) <= 16000 and (a.get("duration_s") or 0) <= 3900):
            found.setdefault(str(a["date"])[:10], []).append(a)
    return {a.get("activity_id") for iso, rides in found.items() for a in rides
            if _d(iso).weekday() in usual or {_start(r).hour < 12 for r in rides} == {True, False}}


# ── Season shape ─────────────────────────────────────────────────────────────

PHASES: dict[str, dict[str, Any]] = {
    "foundation": {
        "label": "Foundation",
        "focus": "Make running a habit your legs can absorb. Nearly everything easy.",
        "targets": {"run": 3, "ride": 2, "brick": 0, "strength": 2},
    },
    "build": {
        "label": "Build",
        "focus": "One hard run, one hard ride, one long day. Bricks begin.",
        "targets": {"run": 3, "ride": 2, "brick": 1, "strength": 1},
    },
    "sharpen": {
        "label": "Sharpen",
        "focus": "Race-pace work and rehearsals: full kit, transitions, breakfast.",
        "targets": {"run": 2, "ride": 2, "brick": 1, "strength": 1},
    },
    "taper": {
        "label": "Race week",
        "focus": "Less volume, a few short quick efforts. Fitness is banked; arrive fresh.",
        "targets": {"run": 2, "ride": 1, "brick": 0, "strength": 0},
    },
    "recover": {
        "label": "Recover",
        "focus": "Easy movement only until your legs feel normal on the stairs.",
        "targets": {"run": 1, "ride": 2, "brick": 0, "strength": 0},
    },
    "race_season": {
        "label": "Race season",
        "focus": "Hold fitness between races. Quality over quantity.",
        "targets": {"run": 2, "ride": 2, "brick": 1, "strength": 1},
    },
    "off": {
        "label": "Off-season",
        "focus": "Rest, then move for fun. Decide what next year looks like.",
        "targets": {"run": 1, "ride": 1, "brick": 0, "strength": 2},
    },
}
TAPER_DAYS = 10
RECOVER_DAYS = 4
SHARPEN_DAYS = 35
BUILD_DAYS = 84


def season_window(today: date) -> tuple[date, date]:
    """May to end of August; rolls to next year once this year's is over."""
    year = today.year if today <= date(today.year, 9, 30) else today.year + 1
    return date(year, 5, 1), date(year, 8, 31)


def next_race(today: date, races: list[dict]) -> Optional[dict]:
    upcoming = [r for r in races if _d(r["date"]) >= today]
    return min(upcoming, key=lambda r: r["date"]) if upcoming else None


def race_legs(race: dict) -> list[str]:
    """The legs a race really has, in order. A bike-then-run has no first run and a
    sportive has no runs; 200 m or less is someone filling in a required box."""
    return [k for k in ("run1", "bike", "run2") if float(race.get(f"{k}_km") or 0) > 0.2]


def phase_for(day: date, races: list[dict], window: tuple[date, date]) -> str:
    """Which block a day falls in. Before the season it counts back from the first
    A or B race (or 1 May if none is entered). Only those get a taper; C races are
    trained through."""
    opens, closes = window
    this_year = [r for r in races if opens.year == _d(r["date"]).year]
    dates = sorted(_d(r["date"]) for r in this_year)
    matter = [_d(r["date"]) for r in this_year if r.get("priority", "B") in ("A", "B")]
    first = min(matter or dates or [opens])
    last = max([closes] + dates)
    if day > last:
        return "off"
    if any(0 < (day - _d(r["date"])).days <= RECOVER_DAYS for r in races):
        return "recover"
    if day <= first:
        gap = (first - day).days
        if gap <= TAPER_DAYS:
            return "taper"
        if gap <= SHARPEN_DAYS:
            return "sharpen"
        return "build" if gap <= BUILD_DAYS else "foundation"
    if any(0 <= (_d(r["date"]) - day).days <= 7 and r.get("priority", "B") in ("A", "B") for r in races):
        return "taper"
    return "race_season"


def timeline(today: date, races: list[dict], window: tuple[date, date]) -> list[dict]:
    """Contiguous blocks from today to season end, for the season strip."""
    end = max([window[1]] + [_d(r["date"]) for r in races])
    blocks: list[dict] = []
    day = today
    while day <= end:
        ph = phase_for(day, races, window)
        if blocks and blocks[-1]["phase"] == ph:
            blocks[-1]["end"] = day.isoformat()
            blocks[-1]["days"] += 1
        else:
            blocks.append({"phase": ph, "label": PHASES[ph]["label"],
                           "start": day.isoformat(), "end": day.isoformat(), "days": 1})
        day += timedelta(days=1)
    return blocks


# ── Bricks and race stitching ────────────────────────────────────────────────

BRICK_GAP_MIN = 45


def find_bricks(activities: list[dict]) -> list[dict]:
    """Ride followed by a run inside 45 minutes. `slowdown_pct` compares that run's
    pace with the median of the ordinary runs supplied."""
    acts = sorted((a for a in activities if _span(a)), key=lambda a: _span(a)[0])
    pairs = []
    for ride, run in zip(acts, acts[1:]):
        if sport(ride["activity_type"]) != "ride" or sport(run["activity_type"]) != "run":
            continue
        gap = (_span(run)[0] - _span(ride)[1]).total_seconds() / 60
        if -2 <= gap <= BRICK_GAP_MIN:
            pairs.append((ride, run, max(gap, 0)))
    brick_run_ids = {id(run) for _, run, _ in pairs}
    ordinary = [p for a in acts if sport(a["activity_type"]) == "run" and id(a) not in brick_run_ids
                and (p := pace_s_per_km(a))]
    typical = median(ordinary) if len(ordinary) >= 3 else None
    out = []
    for ride, run, gap in pairs:
        pace = pace_s_per_km(run)
        out.append({
            "date": str(ride["date"])[:10],
            "ride_km": round((ride.get("distance_m") or 0) / 1000, 1),
            "run_km": round((run.get("distance_m") or 0) / 1000, 1),
            "gap_min": round(gap),
            "run_pace_s": pace,
            "slowdown_pct": round((pace / typical - 1) * 100) if pace and typical else None,
        })
    return out


def stitch_race(activities: list[dict], legs: Optional[list[str]] = None) -> Optional[dict]:
    """Rebuild a race from separately recorded race-day activities, for a watch with no
    multisport mode. `legs` is race_legs(); the default is run, bike, run. Transitions
    are the gaps between recordings, so they're only as good as the button presses."""
    legs = legs or ["run1", "bike", "run2"]
    acts = sorted((a for a in activities if _span(a) and sport(a["activity_type"]) in ("run", "ride")),
                  key=lambda a: _span(a)[0])
    if len(legs) == 1:  # one leg: the longest effort of the day, not the ride to the start
        acts = sorted((a for a in acts if sport(a["activity_type"]) == ("ride" if legs[0] == "bike" else "run")),
                      key=lambda a: -(a.get("duration_s") or 0))[:1]
    for i in range(len(acts) - len(legs) + 1):
        window = acts[i:i + len(legs)]
        if [sport(a["activity_type"]) for a in window] != ["ride" if k == "bike" else "run" for k in legs]:
            continue
        gaps = [(_span(b)[0] - _span(a)[1]).total_seconds() for a, b in zip(window, window[1:])]
        if any(g > 1200 for g in gaps):
            continue
        out = dict.fromkeys(("run1_s", "t1_s", "bike_s", "t2_s", "run2_s"), 0)
        out.update({f"{k}_s": round(a["duration_s"]) for k, a in zip(legs, window)})
        # The gap after the first run is T1; the one after the bike is T2.
        out.update({"t1_s" if k == "run1" else "t2_s": round(max(g, 0)) for k, g in zip(legs, gaps)})
        return {**out, "total_s": sum(out.values())}
    return None


# ── Race estimate ────────────────────────────────────────────────────────────

RUN1_FACTOR = 1.04  # ASSUMPTION: first run is held back slightly vs a standalone race
RUN2_FACTOR = 1.10  # ASSUMPTION: typical slowdown running off the bike
T1_S, T2_S = 90, 75  # ASSUMPTION: novice transitions
SPREAD = 0.06
BIKE_FADE_FROM_KM, BIKE_FADE = 40, 0.06  # ASSUMPTION: long rides are slower than the short ones they're judged by


def pace_s_per_km(a: dict) -> Optional[float]:
    dist, dur = a.get("distance_m") or 0, a.get("duration_s") or 0
    return round(dur / (dist / 1000), 1) if dist >= 1000 and dur > 0 else None


def riegel(ref_km: float, ref_s: float, km: float) -> float:
    return ref_s * (km / ref_km) ** 1.06


def run_reference(stats: list[dict], runs: list[dict]) -> Optional[dict]:
    """Garmin's own race prediction if it has one, else the best recent run."""
    for row in stats:  # newest first
        for col, km, name in (("race_10k_secs", 10.0, "10K"), ("race_5k_secs", 5.0, "5K")):
            if row.get(col):
                return {"km": km, "secs": float(row[col]), "source": f"Garmin's {name} prediction"}
    usable = [r for r in runs if (r.get("distance_m") or 0) >= 3000 and r.get("duration_s")]
    if not usable:
        return None
    best = min(usable, key=lambda r: riegel(r["distance_m"] / 1000, r["duration_s"], 5))
    return {"km": best["distance_m"] / 1000, "secs": best["duration_s"], "source": "your best recent run"}


def bike_reference(rides: list[dict]) -> Optional[dict]:
    """Average speed of the quickest third of recent outdoor rides over 15 km.
    Indoor speed is a simulation, so it's excluded."""
    speeds = sorted(
        (r["distance_m"] / r["duration_s"] * 3.6 for r in rides
         if r.get("activity_type") not in INDOOR_RIDE_TYPES
         and (r.get("distance_m") or 0) >= 15000 and r.get("duration_s")),
        reverse=True,
    )
    if not speeds:
        return None
    top = speeds[:max(1, len(speeds) // 3)]
    return {"kmh": round(mean(top), 1), "source": f"your quickest {len(top)} of {len(speeds)} outdoor rides"}


def estimate(race: dict, run_ref: Optional[dict], bike_ref: Optional[dict]) -> Optional[dict]:
    has = race_legs(race)
    if not has or ("bike" in has and not bike_ref) or (has != ["bike"] and not run_ref):
        return None
    r1, bk, r2 = (float(race[f"{k}_km"]) if k in has else 0.0 for k in ("run1", "bike", "run2"))
    run = lambda km: riegel(run_ref["km"], run_ref["secs"], km) if km else 0.0
    legs = {
        "run1_s": run(r1) * RUN1_FACTOR,
        "t1_s": T1_S if r1 and bk else 0,
        "bike_s": bk / bike_ref["kmh"] * 3600 * max(bk / BIKE_FADE_FROM_KM, 1) ** BIKE_FADE if bk else 0.0,
        "t2_s": T2_S if bk and r2 else 0,
        "run2_s": run(r2) * (RUN2_FACTOR if bk else 1),
    }
    total = sum(legs.values())
    gains = {
        "Run 5% faster": (legs["run1_s"] + legs["run2_s"]) * 0.05,
        "Ride 5% faster": legs["bike_s"] * (1 - 1 / 1.05),
        "Fade less on the run after the bike": legs["run2_s"] * (1 - 1.05 / RUN2_FACTOR) if bk else 0,
        "Halve your transitions": (legs["t1_s"] + legs["t2_s"]) / 2,
    }
    return {
        **{k: round(v) for k, v in legs.items()},
        "total_s": round(total),
        "low_s": round(total * (1 - SPREAD)),
        "high_s": round(total * (1 + SPREAD)),
        "run1_pace_s": round(legs["run1_s"] / r1) if r1 else None,
        "run2_pace_s": round(legs["run2_s"] / r2) if r2 else None,
        "bike_kmh": bike_ref["kmh"] if bk else None,
        "gains": sorted(({"label": k, "secs": round(v)} for k, v in gains.items() if round(v)), key=lambda g: -g["secs"]),
        "basis": " and ".join(ref["source"] for ref, used in ((run_ref, r1 or r2), (bike_ref, bk)) if used),
    }


def race_gates(race: dict, activities: list[dict], today: date) -> list[dict]:
    """Can-I-finish-this-well checks for one race, from the last eight weeks."""
    recent = [a for a in activities if 0 <= (today - _d(a["date"])).days <= 56]
    runs = [a for a in recent if sport(a["activity_type"]) == "run"]
    rides = [a for a in recent if sport(a["activity_type"]) == "ride"]
    longest_run = max((a.get("distance_m") or 0 for a in runs), default=0) / 1000
    longest_ride = max((a.get("distance_m") or 0 for a in rides), default=0) / 1000
    has = race_legs(race)
    run_total = sum(float(race[f"{k}_km"]) for k in has if k != "bike")
    n_bricks = len(find_bricks(recent))
    weeks = len({_d(a["date"]).isocalendar()[:2] for a in recent
                 if (today - _d(a["date"])).days < 28})
    both = "run1" in has and "run2" in has
    gates = [
        {"label": "Run the combined distance in one go" if both else "Run the distance", "have": f"{longest_run:.1f} km",
         "need": f"{run_total:g} km", "pct": _pct(longest_run, run_total)} if run_total else None,
        {"label": "Ride the bike leg" if run_total else "Ride the distance", "have": f"{longest_ride:.0f} km",
         "need": f"{float(race['bike_km']):g} km", "pct": _pct(longest_ride, float(race["bike_km"]))} if "bike" in has else None,
        {"label": "Bricks in the last 8 weeks", "have": str(n_bricks), "need": "4", "pct": _pct(n_bricks, 4)}
        if "bike" in has and run_total else None,
        {"label": "Weeks active in the last 4", "have": str(min(weeks, 4)), "need": "4", "pct": _pct(weeks, 4)},
    ]
    return [g for g in gates if g]


def _pct(have: float, need: float) -> int:
    return min(100, round(100 * have / need)) if need else 100


# ── Run load guard ───────────────────────────────────────────────────────────

def run_guard(activities: list[dict], today: date) -> dict:
    """Weekly distance against the previous four weeks, and a cap for the next long
    run: no more than 10% beyond the longest of the last 30 days."""
    runs = [a for a in activities if sport(a["activity_type"]) == "run"]
    monday = today - timedelta(days=today.weekday())

    def km_between(a: date, b: date) -> float:
        return sum((r.get("distance_m") or 0) for r in runs if a <= _d(r["date"]) < b) / 1000

    this_week = km_between(monday, monday + timedelta(days=7))
    usual = km_between(monday - timedelta(days=28), monday) / 4
    longest = max((r.get("distance_m") or 0 for r in runs
                   if 0 <= (today - _d(r["date"])).days <= 30), default=0) / 1000
    if usual < 3:
        status, note = "starting", "Not much recent running to compare with. Keep every run short and easy for now."
    elif this_week > usual * 1.3:
        status, note = "high", f"{this_week:.0f} km against a usual {usual:.0f} km. Swap the next run for a ride."
    elif this_week > usual * 1.15:
        status, note = "watch", "Building quickly. Fine for one week, not for three."
    else:
        status, note = "ok", "Within what your legs are used to."
    return {"status": status, "note": note, "this_week_km": round(this_week, 1), "usual_km": round(usual, 1),
            "longest_30d_km": round(longest, 1), "next_long_run_cap_km": round(longest * 1.1, 1) if longest else None}


# ── Readiness ────────────────────────────────────────────────────────────────

def _clamp(x: float) -> float:
    return max(0.0, min(100.0, x))


# ASSUMPTION: cut-offs from general sleep and recovery guidance, checked against five
# months of this user's nights (typical: 7 h, charged to about 80).
SLEEP_REST_H, SLEEP_EASE_H = 4.0, 5.5
CHARGE_REST, CHARGE_EASE = 25, 40


def hm(hours: float) -> str:
    m = round(hours * 60)
    return f"{m // 60} h {m % 60} min" if m % 60 else f"{m // 60} h"


def hrv_vs_usual(latest: dict, history: list[dict]) -> Optional[dict]:
    """Last night's HRV against usual. Until enough single nights are stored, "usual" is
    Garmin's 7-day average; with no single night at all, compare that average to the
    past month and say so."""
    night, week = latest.get("hrv_last_night"), latest.get("hrv_avg")
    nights = [r["hrv_last_night"] for r in history if r.get("hrv_last_night")]
    weeks = [r["hrv_avg"] for r in history if r.get("hrv_avg")]
    if night and (len(nights) >= 7 or week):
        usual = median(nights) if len(nights) >= 7 else week
        return {"value": night, "usual": usual, "ratio": night / usual, "nightly": True}
    if week and len(weeks) >= 7:
        return {"value": week, "usual": median(weeks), "ratio": week / median(weeks), "nightly": False}
    return None


def _because(signals: list[dict], slept: Optional[float], charged: Optional[float],
             cautious: bool) -> str:
    """The reason for the verdict as one sentence. A cautious verdict only ever quotes
    what's low: "you slept well, so take it easy" explains nothing."""
    score = {s["name"]: s["score"] for s in signals}
    value = {s["name"]: s["value"] for s in signals}
    low, good = [], []
    if slept and slept < 6:
        low.append(f"you only slept {hm(slept)}")
    elif score.get("Sleep", 100) < 50:
        low.append(f"your sleep score was only {value['Sleep'].split('/')[0]}")
    elif slept and slept >= 6.5:
        good.append(f"you slept {hm(slept)}")
    if charged and charged < 60:
        low.append(f"your Body Battery only charged to {charged:.0f}")
    elif charged and charged >= 70:
        good.append(f"your Body Battery charged to {charged:.0f}")
    if score.get("HRV", 100) < 50:
        low.append(f"your HRV is {value['HRV'].split('%')[0].lstrip('-')}% below usual")
    if score.get("Resting HR", 100) <= 40:
        low.append(f"your resting heart rate is {value['Resting HR'].split()[0].lstrip('+')} above usual")
    if score.get("Legs", 100) < 50:
        low.append(f"your legs are {value['Legs']}")
    parts = low[:3] if low or cautious else good
    if not parts:
        return ""
    text = parts[0] if len(parts) == 1 else f"{', '.join(parts[:-1])} and {parts[-1]}"
    return text[0].upper() + text[1:] + ". "


def body_facts(stats: list[dict], today: date, evening: bool = False) -> list[dict]:
    """Four numbers for the Goals card, each against this user's own usual."""
    latest = stats[0] if stats and _d(stats[0]["date"]) == today else None
    if not latest:
        return []
    history = [r for r in stats if 0 < (today - _d(r["date"])).days <= 28]
    out: list[dict] = []

    def usual(key: str) -> Optional[float]:
        xs = [r[key] for r in history if r.get(key)]
        return median(xs) if len(xs) >= 7 else None

    def add(label: str, value: str, note: str, bad: bool, warn: bool) -> None:
        out.append({"label": label, "value": value, "note": note, "level": "bad" if bad else "warn" if warn else "ok"})

    slept, high, now = latest.get("sleep_total_hr"), latest.get("body_battery_high"), latest.get("body_battery")
    if slept:
        u = usual("sleep_total_hr")
        add("Sleep", f"{slept:.1f} h", f"usual {u:.1f}" if u else "", slept < SLEEP_EASE_H, slept < 6.5)
    if now:
        # Running down during the day is normal, so the colour follows the overnight charge.
        add("Battery", f"{now:.0f}", f"from {high:.0f}" if high and high > now else "on waking" if high else "",
            bool(slept and high and high < CHARGE_EASE), bool(slept and high and high < 60))
    hrv = hrv_vs_usual(latest, history)
    if hrv:
        add("HRV" if hrv["nightly"] else "HRV 7-day", f"{hrv['value']:.0f} ms", f"usual {hrv['usual']:.0f}",
            hrv["ratio"] < 0.85, hrv["ratio"] < 0.93)
    stress, rhr = latest.get("avg_stress"), latest.get("rhr")
    if evening and stress:
        u = usual("avg_stress")
        add("Stress", f"{stress:.0f}", f"usual {u:.0f}" if u else "", False, bool(u and stress >= u + 10))
    elif rhr:
        u = usual("rhr")
        add("Resting", f"{rhr:.0f} bpm", f"usual {u:.0f}" if u else "", bool(u and rhr >= u + 7), bool(u and rhr >= u + 4))
    return out


def readiness(stats: list[dict], body: Optional[dict], body_log: dict[str, dict], today: date) -> dict:
    """Green/amber/red for today, with the reasons. `stats` is newest first.

    Missing data lowers confidence instead of counting against the user, and pain
    or illness overrides whatever the watch thinks."""
    latest = stats[0] if stats and str(stats[0]["date"])[:10] == today.isoformat() else None
    history = [r for r in stats if 0 < (today - _d(r["date"])).days <= 28]
    signals: list[dict] = []

    def add(name: str, value: str, score: float, weight: float) -> None:
        signals.append({"name": name, "value": value, "score": round(_clamp(score)), "weight": weight})

    slept = (latest or {}).get("sleep_total_hr")
    # Until the night has synced, Body Battery is still charging and reads too low.
    charged = latest.get("body_battery_high") if latest and (slept or latest.get("sleep_score")) else None
    if latest:
        if latest.get("sleep_score"):
            add("Sleep", f"{latest['sleep_score']:.0f}/100", (latest["sleep_score"] - 40) * 2, 25)
        elif latest.get("sleep_total_hr"):
            add("Sleep", f"{latest['sleep_total_hr']:.1f} h", (latest["sleep_total_hr"] - 4.5) * 33, 25)
        hrv = hrv_vs_usual(latest, history)
        if hrv:
            # A 7-day average can't say much about one night, so it counts for less.
            add("HRV" if hrv["nightly"] else "HRV, last 7 days", f"{(hrv['ratio'] - 1) * 100:+.0f}% vs usual",
                80 + (hrv["ratio"] - 1) * 300, 25 if hrv["nightly"] else 10)
        rhrs = [r["rhr"] for r in history if r.get("rhr")]
        if latest.get("rhr") and len(rhrs) >= 7:
            diff = latest["rhr"] - median(rhrs)
            add("Resting HR", f"{diff:+.0f} bpm vs usual", 80 - diff * 10, 20)
        if charged:
            add("Body Battery", f"charged to {charged:.0f}", (charged - 20) * 1.35, 10)
    if body and body.get("legs"):
        add("Legs", {1: "wrecked", 2: "heavy", 3: "okay", 4: "good", 5: "springy"}[body["legs"]],
            (body["legs"] - 1) * 25, 20)

    score = None
    if len(signals) >= 2:
        score = round(sum(s["score"] * s["weight"] for s in signals) / sum(s["weight"] for s in signals))

    # The average can hide one terrible number behind three good ones, so these cap it.
    capped = score
    if score is not None:
        if (slept and slept < SLEEP_REST_H) or (charged and charged < CHARGE_REST):
            capped = min(score, 40)
        elif (slept and slept < SLEEP_EASE_H) or (charged and charged < CHARGE_EASE):
            capped = min(score, 60)
    score = capped
    because = _because(signals, slept, charged, cautious=score is not None and score < 65)

    niggles = (body or {}).get("niggles") or []
    worst = max(niggles, key=lambda n: n["pain"], default=None)
    leg_pain = max((n["pain"] for n in niggles if n["area"] in LOWER_LIMB), default=0)
    recurring = []
    for area in {n["area"] for n in niggles}:
        days = sum(1 for i in range(7)
                   if any(n["area"] == area for n in
                          (body_log.get((today - timedelta(days=i)).isoformat()) or {}).get("niggles") or []))
        if days >= 3:
            recurring.append(area)

    avoid = (body or {}).get("avoid") or []  # see injuries.py
    can_run = "run" not in avoid
    if (body or {}).get("ill"):
        verdict, headline = "rest", "You're ill, so rest today"
        advice, can_run = "Nothing you do today makes you fitter. Restart easy once you feel normal.", False
    elif worst and worst["pain"] >= 6:
        verdict, headline = "rest", f"Don't train on that {worst['area']}"
        advice, can_run = "Pain at this level needs rest, and a physio if it hasn't eased in a couple of days.", False
        if worst["area"] in LOWER_LIMB:
            advice += " Core work is fine if it doesn't hurt."
    elif "run" in avoid and "ride" in avoid:
        verdict, headline, can_run = "rest", "Rest today", False
        advice = "You're leaving out running and riding while your injury settles."
    elif leg_pain >= 4 or (not can_run and (score is None or score >= 65)):  # a bad night still matters more
        verdict, headline, can_run = "swap", "No running today", False
        advice = "Swap to an easy ride if it's pain-free on the bike. Otherwise rest."
    elif score is None:
        verdict, headline = "unknown", "Not enough data yet"
        advice = "Sync your watch or do the body check, and this will fill in."
    elif score >= 65:
        verdict, headline, advice = "go", "Good to go", f"{because}Do today's session as planned."
    elif score >= 45:
        verdict, headline = "ease", "Take the edge off"
        advice = f"{because}Keep the session but make it easy. Move anything hard by a day."
    else:
        verdict, headline = "rest", "Rest today"
        advice = f"{because}A walk, a stretch and an early night will do more for you than training."
    if recurring:
        advice += f" Your {' and '.join(sorted(recurring))} has come up at least 3 times this week. Worth seeing a physio."
    sore = {"strength"} if leg_pain >= 4 else set()
    for n in niggles:
        if n["pain"] >= 4:
            sore |= UPPER.get(n["area"], {"strength", "core"} if n["area"] not in LOWER_LIMB and n["pain"] >= 6 else set())
    return {"verdict": verdict, "headline": headline, "advice": advice, "score": score, "can_run": can_run, "avoid": avoid,
            "strength_avoid": sorted(sore | {"strength", "core"} & set(avoid)), "ill": bool((body or {}).get("ill")), "tired": score is not None and score < 45, "because": because.strip(),
            "signals": signals, "synced_today": latest is not None}


# ── The week: what's needed and where it goes ─────────────────────────────────────

SUGGESTIONS = {
    "run": ("Easy run", 30, "Slow enough to chat. If you can't, walk for a minute."),
    "ride": ("Easy ride", 50, "Comfortable gear, light pedalling. Commuting counts."),
    "brick": ("Brick: ride then run", 65, "50 min ride, shoes on, straight into 15 min easy running. It will feel odd. That's the point."),
    "strength": ("Strength, 20 min", 20, "Split squats, single-leg deadlifts, calf raises, side plank. 3 rounds."),
}
# Strength takes turns between legs and core. An injury changes which one is safe rather
# than cancelling it: "strength" in an avoid list means no leg work, "core" no core or arms.
ROUTINES = {
    "legs": SUGGESTIONS["strength"],
    "core": ("Core strength", 20, "Dead bugs, bird dogs, side plank, press-ups. 3 rounds."),
    "core_only": ("Core strength", 20, "Dead bugs, slow crunches, seated overhead press with dumbbells or water bottles. 3 rounds, lying or sitting, so your legs rest. Skip any that hurt."),
    "legs_only": ("Strength, 20 min", 20, "Split squats, single-leg deadlifts, calf raises. 3 rounds. No planks or press-ups for now."),
}
UPPER = {"back": {"strength", "core"}, "neck": {"core"}, "shoulder": {"core"}}  # what a sore one rules out


def strength(n: int, target: int, monday: date) -> dict:
    """The nth strength session of a week. With only one a week, the weeks take turns."""
    focus = "core" if (n if target > 1 else monday.toordinal() // 7) % 2 else "legs"
    title, minutes, how = ROUTINES[focus]
    return {"title": title, "minutes": minutes, "how": how, "focus": focus}


def safe_strength(s: dict, avoid: Any) -> Optional[dict]:
    """The version of a strength session an injury allows, or None if there isn't one."""
    legs, core = "strength" not in avoid, "core" not in avoid
    if not legs and not core:
        return None
    focus = s.get("focus") or "legs"
    want = "core_only" if not legs else "legs_only" if not core else focus
    if want == focus:
        return s
    title, _, how = ROUTINES[want]
    note = "" if focus.startswith("core") and want == "core_only" else f"{'Core' if want == 'core_only' else 'Legs only'} for now, to rest what's sore."
    out = {**s, "title": title, "how": how, "focus": want, **({"description": how} if "description" in s else {})}
    return {**out, "note": note} if note else out


PLAN_SPORT = {
    "easy_run": "run", "recovery_run": "run", "tempo_run": "run", "long_run": "run",
    "race_pace_long_run": "run", "short_run": "run", "cross_train": "strength",
}


def session_sport(s: dict) -> str:
    if s.get("session_type") == "cross_train":
        return "strength"
    if s.get("discipline"):
        return "run" if s["discipline"] == "running" else "ride"
    return PLAN_SPORT.get(s.get("session_type"), "ride")


def adapt_sessions(sessions: list[dict], ready: dict) -> list[dict]:
    """Make today's list agree with today's verdict, so the page never says "no
    running" above a run. Only changes what's shown: the saved plan is untouched."""
    out = []
    for s in sessions:
        kind = s.get("kind") or session_sport(s)
        if s.get("status") == "completed":
            out.append(s)
        elif kind == "rehab":  # it's for the injury, so a sore leg or a bad night doesn't stop it
            if not ready.get("ill"):
                out.append(s)
        elif kind == "strength":
            # A sore leg changes the routine. Being ill stops it, and a bad night does too
            # unless they put it there themselves.
            asked = str(s.get("id") or "").startswith("you-")
            s = None if ready.get("ill") or ready.get("tired") and not asked else safe_strength(s, ready.get("strength_avoid") or ())
            if s:
                out.append({**s, "note": "You're low on recovery, so keep it light or skip it."} if ready.get("tired") else s)
        elif ready["verdict"] == "rest":
            continue
        elif "ride" in ready.get("avoid", ()) and (kind in ("ride", "brick") or not ready["can_run"]):
            continue
        elif not ready["can_run"] and kind in ("run", "brick"):
            s = {k: v for k, v in s.items() if k != "work"}
            title, _, how = SUGGESTIONS["ride"]
            mins = s.get("target_duration_min") or s.get("minutes") or 30
            if any(x.get("session_type") == "swapped" for x in out):
                continue
            out.append({**s, "kind": "ride", "session_type": "swapped", "discipline": "cycling", "title": title,
                        "description": how, "how": how, "note": f"Instead of: {s['title']}. Only if it's pain-free.",
                        "target_duration_min": mins, "minutes": mins})
        elif ready["verdict"] == "ease" and s.get("session_type") in HARD_SESSIONS:
            title, mins, how = SUGGESTIONS[kind]
            planned = s.get("target_duration_min") or s.get("minutes") or mins
            s = {k: v for k, v in s.items() if k != "work"}
            out.append({**s, "session_type": "eased", "title": title, "description": how, "how": how, "minutes": min(planned, mins),
                        "note": f"Instead of: {s['title']}. Move that to a day you feel fresher.",
                        "target_duration_min": min(planned, mins)})
        else:
            out.append(s)
    return out


def rest_days_chosen(plan_sessions: list[dict]) -> set[str]:
    """Days the user turned into rest. Nothing is suggested on them."""
    return {s["date"] for s in plan_sessions if s.get("session_type") == "rest" and s.get("adjusted")}


def fill_week(today: date, phase: str, plan_sessions: list[dict], activities: list[dict],
              races: list[dict], can_run: bool = True, commute: set[str] = frozenset(),
              blocked: set[str] = frozenset(), work_rides: set = frozenset()) -> dict:
    """Garmin Coach covers one sport. Work out what this week still needs and place
    it on free days. These are all easy sessions: the hard ones come from a Garmin plan, or
    from quality.py when there isn't one. At least one day of the week stays empty.

    commute: days they cycle to work. All of a week's commuting counts as one ride, so it
    never replaces the proper one, and a run can still go on the same day. blocked: days
    with no time to train. work_rides: ids of recorded commutes."""
    monday = today - timedelta(days=today.weekday())
    days = [monday + timedelta(days=i) for i in range(7)]
    week = {d.isoformat() for d in days}
    week_acts = [a for a in activities if str(a["date"])[:10] in week]
    done_acts = [a for a in week_acts if a.get("activity_id") not in work_rides]
    to_work = {d for d in commute if d in week and d >= today.isoformat()}
    commuted = len(done_acts) < len(week_acts)
    done = {k: sum(1 for a in done_acts if sport(a["activity_type"]) == k) for k in ("run", "ride", "strength")}
    done["ride"] += commuted
    done["brick"] = len(find_bricks(done_acts))
    trained = {str(a["date"])[:10] for a in done_acts}
    moved = {str(a["date"])[:10] for a in week_acts}
    planned = [s for s in plan_sessions if s["date"] in week and s["date"] >= today.isoformat()
               and s.get("status") == "pending" and s.get("session_type") != "rest"]
    race_days = {r["date"] for r in races}
    targets = dict(PHASES[phase]["targets"])
    # Step up from what the legs are used to: one more run a week than the recent
    # average, not straight to the stage's full number.
    recent_runs = sum(1 for a in activities if sport(a["activity_type"]) == "run"
                      and monday - timedelta(days=28) <= _d(a["date"]) < monday)
    targets["run"] = min(targets["run"], round(recent_runs / 4) + 1)
    run_days = {str(a["date"])[:10] for a in activities if sport(a["activity_type"]) == "run"}
    run_days |= {s["date"] for s in planned if session_sport(s) == "run"} | race_days

    hard_days = {s["date"] for s in planned if s["session_type"] in HARD_SESSIONS} | race_days
    chosen_rest = (rest_days_chosen(plan_sessions) | set(blocked)) & week
    busy = {s["date"] for s in planned} | trained | race_days | chosen_rest
    left = {k: targets[k] - done[k] - sum(1 for s in planned if session_sport(s) == k)
            for k in ("run", "ride", "strength")}
    left["ride"] -= bool(to_work) and not commuted
    long_ride = any(sport(a["activity_type"]) == "ride" and (a.get("duration_s") or 0) >= 4500 for a in done_acts) or any(
        session_sport(s) == "ride" and ((s.get("target_duration_min") or 0) >= 75 or s["session_type"] in HARD_SESSIONS) for s in planned)
    if (to_work or commuted) and targets["ride"] >= 2 and not long_ride:
        left["ride"] = max(left["ride"], 1)  # there's always room for one proper ride
    left["brick"] = targets["brick"] - done["brick"]

    free = [d for d in days if d >= today and d.isoformat() not in busy]
    # Leave a rest day unless one has already gone by.
    could_rest = [d for d in free if d.isoformat() not in to_work]
    if not chosen_rest and not any(d < today and d.isoformat() not in moved for d in days) and could_rest:
        rest = next((d for d in could_rest if (d + timedelta(days=1)).isoformat() in hard_days), could_rest[0])
        free.remove(rest)

    out: list[dict] = []

    def place(kind: str, day: date, **extra: Any) -> None:
        title, mins, how = SUGGESTIONS[kind]
        out.append({"date": day.isoformat(), "kind": kind, "title": title, "minutes": mins, "how": how} | extra)

    # A brick is cheapest bolted onto a ride that's already planned.
    if left["brick"] > 0 and can_run:
        ride = next((s for s in planned if session_sport(s) == "ride" and s["date"] not in race_days), None)
        if ride:
            place("brick", _d(ride["date"]))
            run_days.add(ride["date"])
            out[-1].update(title="Run off the bike", minutes=15,
                           how=f"Straight after “{ride['title']}”: 15 min easy running.")
        else:
            weekend = [d for d in free if d.weekday() >= 5] or [d for d in free if d.isoformat() not in to_work]
            if weekend:
                place("brick", weekend[0])
                run_days.add(weekend[0].isoformat())
                free.remove(weekend[0])
                left["ride"] -= 1
        left["run"] -= 1
    for kind in ("ride", "run"):
        while left[kind] > 0 and free:
            use = "ride" if kind == "run" and not can_run else kind
            # Prefer days that don't sit next to a hard one.
            options = free
            if use == "run":  # never on back-to-back days
                options = [d for d in free if not any(
                    (d + timedelta(days=o)).isoformat() in run_days for o in (-1, 1))]
            else:
                options = [d for d in free if d.isoformat() not in to_work]
            if not options:
                break
            # With a commute in the week the one proper ride is the long one: weekends first.
            day = min(options, key=lambda d: (d.isoformat() in to_work, use == "ride" and bool(to_work or commuted) and d.weekday() < 5,
                                              sum((d + timedelta(days=o)).isoformat() in hard_days for o in (-1, 1)), d))
            place(use, day)
            if use == "run":
                run_days.add(day.isoformat())
            free.remove(day)
            left[kind] -= 1
    # Strength stacks onto an existing day, never the day before something hard.
    for day in (d for d in days if d >= today):
        iso = day.isoformat()
        if left["strength"] <= 0:
            break
        if iso in race_days | chosen_rest or (day + timedelta(days=1)).isoformat() in hard_days:
            continue
        if any(x["kind"] == "strength" and abs((_d(x["date"]) - day).days) < 2 for x in out):
            continue
        place("strength", day, **strength(done["strength"] + sum(x["kind"] == "strength" for x in out), targets["strength"], monday))
        left["strength"] -= 1
    return {"targets": targets, "done": done, "suggestions": sorted(out, key=lambda s: s["date"])}


def week_days(today: date, plan_sessions: list[dict], activities: list[dict], suggestions: list[dict],
              today_sessions: list[dict], commute: set[str] = frozenset(), work_rides: set = frozenset()) -> list[dict]:
    """Monday to Sunday as one list: what happened, what's planned and what the app
    suggests adding. today_sessions is today's list after the verdict adjusted it.
    commute: days with cycling to work still to come."""
    monday = today - timedelta(days=today.weekday())
    out = []
    for i in range(7):
        d = monday + timedelta(days=i)
        iso = d.isoformat()
        acts = [a for a in activities if str(a["date"])[:10] == iso]
        items = [{"state": "done", "sport": sport(a["activity_type"]), "title": a.get("title") or "Activity",
                  "km": round((a.get("distance_m") or 0) / 1000, 1),
                  "minutes": round((a.get("duration_s") or 0) / 60), "how": ""} for a in acts]
        if iso in commute and d >= today and not any(a.get("activity_id") in work_rides for a in acts):
            items.append({"state": "commute", "sport": "ride", "title": "Cycle to work and back", "km": None, "minutes": None, "how": ""})
        todo = today_sessions if d == today else [
            s for s in plan_sessions if s["date"] == iso and s.get("session_type") != "rest"
        ] + [s for s in suggestions if s["date"] == iso]
        for s in todo:
            if s.get("status") == "completed":
                continue  # already listed as the activity that completed it
            items.append({
                "id": s.get("id"), "state": "missed" if s.get("status") == "missed" or d < today else "suggested" if "status" not in s else "planned",
                "sport": s.get("kind") or session_sport(s), "title": s["title"], "km": None,
                "minutes": s.get("target_duration_min") or s.get("minutes"),
                "how": " ".join(x for x in (s.get("description") or s.get("how"), s.get("note")) if x),
                "weather": s["note"] if s.get("weather") else "", "indoors": s.get("where") == "indoors",
                "hard": s.get("session_type") in HARD_SESSIONS and s.get("session_type") not in ("long_endurance", "long_run"),
            })
        out.append({"date": iso, "items": items})
    return out


# ── Fuelling ─────────────────────────────────────────────────────────────────

# ASSUMPTION: carbs g/kg from general endurance-sport ranges.
FUEL = {
    "rest": {"label": "Rest day", "carbs": 3.0, "why": "The easiest day to eat a bit less. Fill up on protein and veg."},
    "easy": {"label": "Easy day", "carbs": 4.0, "why": "Eat most of today's carbs around the session."},
    "hard": {"label": "Big day", "carbs": 6.0, "why": "Eat for the work. Skimping on big days costs you fitness and tends to end in a raid on the fridge."},
    "eve": {"label": "Day before a race", "carbs": 7.0, "why": "Top up: familiar food, more carbs, less fibre."},
    "race": {"label": "Race day", "carbs": 7.0, "why": "Breakfast 3 hours before. Nothing you haven't tried in training."},
}
# Daily deficit by stage. Most of the weight should come off in Foundation, when
# sessions are easy; it shrinks as training gets harder. A Foundation week of one
# rest, four easy and two big days is about 3,000 kcal, or 0.4 kg.
DEFICIT = {
    "foundation": {"rest": 600, "easy": 500, "hard": 200},
    "build": {"rest": 500, "easy": 400, "hard": 0},
    "sharpen": {"rest": 350, "easy": 250, "hard": 0},
    "race_season": {"rest": 300, "easy": 200, "hard": 0},
    "off": {"rest": 300, "easy": 300, "hard": 0},
}  # taper and recover: none
PROTEIN_G_PER_KG = 1.8  # upper half of the usual range, to protect muscle in a deficit
KCAL_PER_KG = 7700
MAX_LOSS_PCT_WEEK = 0.8  # faster than this and the food target goes up
DEFAULT_KCAL_PER_MIN = {"run": 11.0, "ride": 8.5, "strength": 5.0, "rehab": 3.0}  # ASSUMPTION until history exists


def day_type(today: date, sessions: list[dict], races: list[dict]) -> str:
    dates = {r["date"] for r in races}
    if today.isoformat() in dates:
        return "race"
    if (today + timedelta(days=1)).isoformat() in dates:
        return "eve"
    real = [s for s in sessions if s.get("session_type") != "rest" and s.get("kind") != "rehab"]
    if not real:
        return "rest"
    # Gym time doesn't burn enough to turn an easy day into a big one, nor does the way to work.
    minutes = sum(s.get("target_duration_min") or s.get("minutes") or 0 for s in real
                  if s.get("session_type") != "commute" and (s.get("kind") or session_sport(s)) != "strength")
    return "hard" if minutes >= 75 or any(s.get("session_type") in HARD_SESSIONS for s in real) else "easy"


def fuel_target(kind: str, weight_kg: float, stats: list[dict], activities: list[dict],
                sessions: list[dict], phase: str, today: date, weight: Optional[dict] = None,
                big_meal: str = "", drift: int = 0) -> Optional[dict]:
    """Today's food target: usual non-training burn + today's session − a deficit
    that shrinks to zero on days that matter. Never below resting burn. big_meal is the
    name of a dinner out: no deficit that day, because a week is what counts. drift is
    from food_drift, and only ever adjusts a deficit that's already there."""
    full_days = [r for r in stats if 0 < (today - _d(r["date"])).days <= 21
                 and r.get("cals_total") and r.get("cals_active") is not None]
    if len(full_days) < 5:
        return None
    burned_training: dict[str, float] = {}
    rates: dict[str, list[float]] = {}
    for a in activities:
        kcal, mins = a.get("calories") or 0, (a.get("duration_s") or 0) / 60
        iso = str(a["date"])[:10]
        burned_training[iso] = burned_training.get(iso, 0) + kcal
        if kcal and mins >= 10:
            rates.setdefault(sport(a["activity_type"]), []).append(kcal / mins)
    everyday = median(r["cals_total"] - min(burned_training.get(str(r["date"])[:10], 0), r["cals_active"])
                      for r in full_days)
    resting = median(r["cals_total"] - r["cals_active"] for r in full_days)

    session_kcal = 0.0
    for s in sessions:
        if s.get("session_type") == "rest":
            continue
        if s.get("kcal"):  # already done, so the watch knows
            session_kcal += s["kcal"]
            continue
        k = s.get("kind") or session_sport(s)
        k = "run" if k == "brick" else k
        rate = median(rates[k]) if len(rates.get(k, [])) >= 3 else DEFAULT_KCAL_PER_MIN.get(k, 8.0)
        session_kcal += rate * (s.get("target_duration_min") or s.get("minutes") or 0)

    f = FUEL[kind]
    status = (weight or {}).get("status")
    gap = 0 if status in ("reached", "too_fast") or big_meal else DEFICIT.get(phase, {}).get(kind, 0)
    drift = max(drift, -gap) if gap else 0
    gap += drift
    # Never below resting burn: training on less than that isn't health.
    kcal = max(everyday + session_kcal - gap, resting)
    why = f["why"]
    if status == "too_fast":
        why = "You're losing weight too quickly, so there's no deficit until it steadies."
    elif big_meal and kind in ("rest", "easy", "hard"):
        why = f"{big_meal} today, so there's no deficit. Eat normally before it, with protein at each meal, and enjoy it."
    elif phase in ("taper", "recover") and kind in ("rest", "easy", "hard"):
        why = "No deficit this week. Let your body absorb the work."
    return {
        "kind": kind, "label": f["label"], "why": why,
        "kcal": int(round(kcal, -1)), "carbs_g": round(f["carbs"] * weight_kg),
        "protein_g": round(PROTEIN_G_PER_KG * weight_kg),
        "everyday_kcal": int(round(everyday, -1)), "session_kcal": int(round(session_kcal, -1)),
        "deficit_kcal": int(round(max(everyday + session_kcal - kcal, 0), -1)), "drift_kcal": drift,
    }


# ── Weight and everyday health ───────────────────────────────────────────────

DRIFT_DAYS = 42


def food_drift(stats: list[dict], food: list[dict], today: date) -> int:
    """What the scales say about the food log, in kcal a day. Positive: weight is coming
    off slower than the log says it should, as when portions run bigger than they look.

    Weight is noisy, so this wants six weeks of both, ignores anything the scatter in the
    weigh-ins could explain, and then corrects only half of it, at most 200."""
    age = lambda r: (today - _d(r["date"])).days
    kg = [(-age(r), r["weight_lbs"] / 2.20462) for r in stats if r.get("weight_lbs") and 0 <= age(r) <= DRIFT_DAYS]
    burned = {str(r["date"])[:10]: r["cals_total"] for r in stats if r.get("cals_total")}
    gaps = [burned[d] - r["calories_eaten"] for r in food if r.get("calories_eaten") and 0 < age(r) <= DRIFT_DAYS
            and (d := str(r["date"])[:10]) in burned]
    if len(kg) < 8 or max(x for x, _ in kg) - min(x for x, _ in kg) < 28 or len(gaps) < 21:
        return 0
    mx, my = mean(x for x, _ in kg), mean(y for _, y in kg)
    sxx = sum((x - mx) ** 2 for x, _ in kg)
    slope = sum((x - mx) * (y - my) for x, y in kg) / sxx
    scatter = (sum((y - my - slope * (x - mx)) ** 2 for x, y in kg) / (len(kg) - 2) / sxx) ** 0.5
    off = mean(gaps) + slope * KCAL_PER_KG
    if abs(off) < max(150, 2 * scatter * KCAL_PER_KG):
        return 0
    return int(round(max(-200, min(200, off / 2)), -1))


def weight_path(stats: list[dict], target_kg: float, today: date) -> Optional[dict]:
    """Seven-day average against the goal, and the trend over the last four weeks.
    Single weigh-ins are never shown: daily swings of a kilo or two are water."""
    pts = [((today - _d(r["date"])).days, r["weight_lbs"] / 2.20462) for r in stats if r.get("weight_lbs")]
    now = [kg for age, kg in pts if 0 <= age < 7]
    before = [kg for age, kg in pts if 21 <= age < 28]
    if not now:
        return None
    kg = mean(now)
    rate = (kg - mean(before)) / 3 if len(before) >= 2 and len(now) >= 2 else None  # kg/week over 3 weeks
    to_go = kg - target_kg
    weeks = None
    if to_go <= 0.3:
        status, note = "reached", "You're at your goal. The job now is staying here."
    elif rate is None:
        status, note = "learning", "Weigh in a few mornings a week and the trend appears after about a month."
    elif rate < -kg * MAX_LOSS_PCT_WEEK / 100:
        status, note = "too_fast", "Dropping too quickly. That costs muscle and invites injury, so eat more this week."
    elif rate <= -0.15:
        status, weeks = "on_track", round(to_go / -rate)
        note = "Steady, and slow enough to keep your muscle."
    elif rate < 0.15:
        status, note = "flat", "Level for now. Hitting protein and logging honestly on rest days is the best lever."
    else:
        status, note = "up", "Drifting up. One small change this week beats a big one: start with alcohol or evening snacks."
    return {"kg": round(kg, 1), "target_kg": round(target_kg, 1), "to_go_kg": round(max(to_go, 0), 1),
            "rate_kg_week": round(rate, 2) if rate is not None else None,
            "goal_date": (today + timedelta(weeks=weeks)).isoformat() if weeks else None,
            "status": status, "note": note}


def health_basics(stats: list[dict], activities: list[dict], food: list[dict], drinks: list[dict],
                  weight_kg: float, today: date) -> list[dict]:
    """The habits that carry both the weight and the racing, over the last seven full
    days. Days nobody logged are left out, never counted as failures."""
    def recent(rows: list[dict], key: str) -> list[float]:
        return [float(r[key]) for r in rows if r.get(key) is not None and 1 <= (today - _d(r["date"])).days <= 7]

    out = []

    def add(label: str, have: Optional[float], need: float, text: str, goal: str) -> None:
        out.append({"label": label, "have": text if have is not None else "not logged", "goal": goal,
                    "pct": _pct(have, need) if have is not None else None})

    sleep = [r["sleep_total_hr"] for r in stats if r.get("sleep_total_hr") and 0 <= (today - _d(r["date"])).days < 7]
    add("Sleep", mean(sleep) if sleep else None, 7, f"{mean(sleep):.1f} h" if sleep else "", "7 h a night")
    steps = recent(stats, "steps")
    add("Steps", mean(steps) if steps else None, 8000, f"{mean(steps):,.0f}" if steps else "", "8,000 a day")
    strength = sum(1 for a in activities if sport(a["activity_type"]) == "strength" and 0 <= (today - _d(a["date"])).days < 7)
    add("Strength", strength, 2, str(strength), "2 a week")
    protein, goal_g = recent(food, "protein_g"), round(PROTEIN_G_PER_KG * weight_kg)
    add("Protein", mean(protein) if protein else None, goal_g, f"{mean(protein):.0f} g" if protein else "", f"{goal_g} g a day")
    dr = recent(drinks, "alcohol_drinks")
    dry = sum(1 for x in dr if x == 0)
    add("Alcohol-free days", dry if dr else None, min(5, len(dr)) or 1, f"{dry} of {len(dr)} logged", "5 a week")
    return out
