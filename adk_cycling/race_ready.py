"""
Getting to the start line: how long this week's long run and ride should be, whether
each race is on course (red, amber, green), and a plan for the day itself. Pure.

One rule runs through it: no long session more than 10% beyond the longest of the last
month. A race is at risk when even that isn't quick enough to be ready in time.
"""
from __future__ import annotations

from datetime import date, timedelta
from statistics import mean, median
from typing import Any, Optional

import duathlon as du

STEP = 1.10
COMFY = 1.05                        # weekly growth that leaves room for a missed week or two
FLOOR = {"run": 2.0, "ride": 10.0}  # where to start from with nothing recorded
LONG = {"run": 10.0, "ride": 60.0}  # beyond this, 85% of the distance in training is enough
MINUTES = {"run": 6.75, "ride": 2.6}  # per km, until there are recordings to go by
NAMES = {"run": "Running", "ride": "Riding"}


def _monday(d: date) -> date:
    return d - timedelta(days=d.weekday())


def distance(race: dict, kind: str) -> float:
    return sum(float(race[f"{k}_km"]) for k in du.race_legs(race) if (k == "bike") == (kind == "ride"))


def need(race: dict, kind: str) -> float:
    """The longest single session worth having done before the race."""
    km = distance(race, kind)
    return km if km <= LONG[kind] else max(LONG[kind], km * 0.85)


def longest(acts: list[dict], kind: str, before: date, days: int = 30) -> float:
    return max(((a.get("distance_m") or 0) / 1000 for a in acts if du.sport(a["activity_type"]) == kind
                and 0 < (before - du._d(a["date"])).days <= days), default=0.0)


def week_kind(monday: date, races: list[dict]) -> str:
    """Two weeks building and one easy would be cautious; this is three and one, counted
    back from the next A or B race so the week before it is always light."""
    key = sorted(_monday(du._d(r["date"])) for r in races if r.get("priority", "B") in ("A", "B"))
    if monday in key:
        return "race"
    ahead = [(k - monday).days // 7 for k in key if k > monday]
    if ahead and ahead[0] == 1:
        return "taper"
    if monday - timedelta(days=7) in key:
        return "recover"
    return "easy" if ahead and ahead[0] % 4 == 1 else "build"


SHARE = {"easy": 0.7, "taper": 0.6, "recover": 0.5}


def _growth(level: float, target: float, steps: int) -> float:
    """Weekly growth needed to get from level to target. Infinite if there's no time."""
    if level >= target:
        return 1.0
    return (target / level) ** (1 / steps) if steps else float("inf")


def _steps(start: date, race: dict, races: list[dict]) -> int:
    end, n = _monday(du._d(race["date"])), 0
    while start < end:
        n += week_kind(start, races) == "build"
        start += timedelta(days=7)
    return n


def build_up(acts: list[dict], races: list[dict], today: date) -> list[dict]:
    """Long run and long ride for every week from now to the last race. Recomputed from
    what was actually done, so a missed week reshapes the rest instead of piling up."""
    ahead = sorted((r for r in races if du._d(r["date"]) >= today), key=lambda r: r["date"])
    if not ahead:
        return []
    monday, last = _monday(today), _monday(du._d(ahead[-1]["date"]))
    level = {k: max(longest(acts, k, monday), FLOOR[k]) for k in FLOOR}
    out = []
    while monday <= last:
        kind = week_kind(monday, ahead)
        here = [r for r in ahead if _monday(du._d(r["date"])) == monday]
        later = [r for r in ahead if _monday(du._d(r["date"])) > monday]
        row: dict[str, Any] = {"week": monday.isoformat(), "kind": kind, "races": [r["name"] for r in here]}
        for k in FLOOR:
            wants = [need(r, k) for r in later if need(r, k)]
            if here:  # the race is the long day
                km = max(distance(r, k) for r in here)
                level[k] = max(level[k], min(km, level[k] * STEP))
                row[k] = round(km, 1) or None
            elif not wants:
                row[k] = None
            elif kind == "build":
                grow = max(_growth(level[k], need(r, k), _steps(monday, r, ahead)) for r in later if need(r, k))
                level[k] = min(level[k] * min(grow, STEP), max(max(wants), FLOOR[k]))
                row[k] = level[k]
            else:
                row[k] = min(level[k], max(wants)) * SHARE[kind]
            if row[k] and not here:
                row[k] = round(row[k], 1) if k == "run" else round(row[k])
        out.append(row)
        monday += timedelta(days=7)
    return out


def minutes(acts: list[dict], kind: str, km: float) -> int:
    rates = [a["duration_s"] / 60 / (a["distance_m"] / 1000) for a in acts if du.sport(a["activity_type"]) == kind
             and a["activity_type"] not in du.INDOOR_RIDE_TYPES and (a.get("distance_m") or 0) >= (3000 if kind == "run" else 15000)
             and a.get("duration_s")]
    return int(round(km * (median(rates) if rates else MINUTES[kind]) / 5) * 5)


def this_week(acts: list[dict], races: list[dict], today: date) -> Optional[dict]:
    rows = build_up(acts, races, today)
    if not rows:
        return None
    monday, out = _monday(today), {"kind": rows[0]["kind"], "races": rows[0]["races"]}
    for k in FLOOR:
        km = rows[0][k]
        did = longest(acts, k, today + timedelta(days=1), (today - monday).days + 1)
        out[k] = {"km": km, "minutes": minutes(acts, k, km), "did_km": round(did, 1), "done": did >= km * 0.95} if km else None
    return out


def stretch(suggestions: list[dict], long: Optional[dict], today: date, taken: set[str]) -> list[dict]:
    """Turn one of the week's easy runs and rides into the long one. Only the app's own
    add-ons change, never a Garmin session, and a ride over 90 minutes goes on a weekend."""
    if not long or long["races"]:
        return suggestions
    out = [dict(s) for s in suggestions]
    for k in FLOOR:
        t = long[k]
        mine = [s for s in out if s["kind"] == k]
        if not t or t["done"] or not mine:
            continue
        s = max(mine, key=lambda s: s["date"])
        if t["minutes"] <= s["minutes"]:
            continue
        if k == "ride" and t["minutes"] > 90 and du._d(s["date"]).weekday() < 5:
            busy = taken | {x["date"] for x in out if x is not s}
            weekend = [d for i in (5, 6) if (d := _monday(today) + timedelta(days=i)) >= today and d.isoformat() not in busy]
            if not weekend:
                continue
            s["date"] = weekend[0].isoformat()
        km = f"{t['km']:g}"
        s.update(title=f"Long {k}, {km} km", minutes=t["minutes"],
                 how="All easy. Walk breaks are fine; the distance is the point." if k == "run"
                 else "All easy. Eat and drink every half hour from the start, as you will on race day.")
    return sorted(out, key=lambda s: s["date"])


# ── Red, amber, green ────────────────────────────────────────────────────────

RANK = {"green": 0, "amber": 1, "red": 2}
LABEL = {"green": "On track", "amber": "Needs work", "red": "At risk"}


def _distance_part(k: str, race: dict, acts: list[dict], races: list[dict], today: date) -> dict:
    target, have = need(race, k), longest(acts, k, today + timedelta(days=1))
    days = (du._d(race["date"]) - today).days
    goal = f"{target:.1f}".removesuffix(".0") if target < 10 else f"{target:.0f}"
    word = "run" if k == "run" else "ride"
    facts = f"Longest {word} this month {have:.1f} km, needs {goal} km." if have else f"No {word}s this month, needs {goal} km."
    if have >= target * 0.97:
        return {"name": NAMES[k], "rag": "green", "text": f"{facts} You could cover it now."}
    monday = _monday(today) if today.weekday() < 5 else _monday(today) + timedelta(days=7)
    grow = _growth(max(have, FLOOR[k]), target, _steps(monday, race, races))
    if grow > STEP + 1e-9:
        return {"name": NAMES[k], "rag": "red" if have < target * 0.8 else "amber",
                "text": f"{facts} " + ("Too close now to build further, so start gently." if days < 14 else "That's more than 10% a week, quicker than is safe.")}
    pct = max(round((grow - 1) * 100), 1)
    return {"name": NAMES[k], "rag": "green" if grow <= COMFY else "amber",
            "text": f"{facts} Adding about {pct}% in each building week gets you there" + (", with room to spare." if grow <= COMFY else ", without much slack.")}


def _habit_part(race: dict, acts: list[dict], today: date) -> dict:
    kinds = [k for k in FLOOR if distance(race, k)]
    goal = {"run": 2.0, "ride": 1.0} if len(kinds) == 2 else {k: 2.0 for k in kinds}
    rate = {k: sum(1 for a in acts if du.sport(a["activity_type"]) == k and (a.get("duration_s") or 0) >= 900
                   and 0 <= (today - du._d(a["date"])).days < 28) / 4 for k in kinds}
    short = min(rate[k] / goal[k] for k in kinds)
    far = (du._d(race["date"]) - today).days > 112
    rag = "green" if short >= 0.95 else "amber" if short >= 0.5 or far else "red"
    text = " and ".join(f"{round(rate[k], 1):g} {k}{'s' if rate[k] != 1 else ''}" for k in kinds)
    aim = " and ".join(f"{goal[k]:g} {k}{'s' if goal[k] != 1 else ''}" for k in kinds if rate[k] < goal[k])
    return {"name": "Consistency", "rag": rag, "text": f"You average {text} a week." + ("" if rag == "green" else f" Aim for {aim}.")}


def _health_part(race: dict, stats: list[dict], body_log: dict, today: date) -> dict:
    ago = lambda r: (today - du._d(r["date"])).days
    found: list[tuple[str, str]] = []
    slept = [r["sleep_total_hr"] for r in stats if r.get("sleep_total_hr") and 0 <= ago(r) < 14]
    if len(slept) >= 5:
        s = mean(slept)
        found.append(("green" if s >= 6.9 else "amber" if s >= 6 else "red", f"You've averaged {du.hm(s)} of sleep over two weeks."))
    now = [r["rhr"] for r in stats if r.get("rhr") and 0 <= ago(r) < 7]
    was = [r["rhr"] for r in stats if r.get("rhr") and 7 <= ago(r) < 35]
    if len(now) >= 3 and len(was) >= 7:
        up = mean(now) - mean(was)
        if up >= 3:
            found.append(("red" if up >= 6 else "amber", f"Your resting heart rate is up {up:.0f} on the month before."))
    sore: dict[str, list[int]] = {}
    for i in range(10):
        for n in (body_log.get((today - timedelta(days=i)).isoformat()) or {}).get("niggles") or []:
            sore.setdefault(n["area"], []).append(n["pain"])
    for area, pain in sore.items():
        if area in du.LOWER_LIMB and (max(pain) >= 5 or len(pain) >= 3):
            found.append(("red" if max(pain) >= 5 else "amber", f"Your {area} has been sore on {len(pain)} of the last 10 days."))
    if not found:
        return {"name": "Health", "rag": "grey", "text": "Not enough watch data yet to judge."}
    rag = max((f[0] for f in found), key=RANK.get)
    # Health today says little about a race months off, so it can only warn.
    shown = "amber" if rag == "red" and (du._d(race["date"]) - today).days > 42 else rag
    return {"name": "Health", "rag": shown, "text": " ".join(t for r, t in found if r != "green") or found[0][1]}


def rate(race: dict, races: list[dict], acts: list[dict], stats: list[dict], body_log: dict, today: date) -> dict:
    """Is this race on course? Being able to cover the distance decides it; consistency
    and health can pull it down but can't rescue it."""
    far = [_distance_part(k, race, acts, races, today) for k in FLOOR if distance(race, k)]
    rest = [_habit_part(race, acts, today), _health_part(race, stats, body_log, today)]
    worst = max((p["rag"] for p in far), key=RANK.get)
    reds, ambers = (sum(1 for p in rest if p["rag"] == c) for c in ("red", "amber"))
    if worst == "red" or reds == 2:
        rag = "red"
    elif worst == "amber" or reds or ambers == 2:
        rag = "amber"
    else:
        rag = "green"
    parts = far + rest
    weak = max(parts, key=lambda p: RANK.get(p["rag"], -1))
    return {"rag": rag, "label": LABEL[rag], "parts": parts, "weakest": weak["name"] if RANK.get(weak["rag"], 0) else None}


# ── The day itself ───────────────────────────────────────────────────────────

def _range(lo: float, hi: float, step: int) -> str:
    a, b = (int(round(x / step) * step) for x in (lo, hi))
    return f"{a}" if a == b else f"{a} to {b}"


def day_plan(race: dict, est: Optional[dict], kg: float) -> dict:
    legs = du.race_legs(race)
    # Without a time estimate, a cautious pace is close enough to plan food by.
    hours = est["total_s"] / 3600 if est else (distance(race, "run") * 7 + distance(race, "ride") * 2.5) / 60
    bike_h = (est["bike_s"] / 3600 if est else distance(race, "ride") * 2.5 / 60)
    start = None
    if race.get("start"):
        h, m = map(int, race["start"].split(":"))
        start = h * 60 + m

    def when(before: int) -> str:
        if start is not None:
            t = (start - before) % 1440
            return f"{t // 60:02d}:{t % 60:02d}"
        return "Start" if not before else f"{before // 60} h before" if before % 60 == 0 else f"{before} min before"

    timeline = [
        ("The day before", f"Familiar food with more carbs, about {round(7 * kg, -1):.0f} g over the day. Pack your kit, charge your watch and bike computer, and get to bed."
         if hours >= 1.5 else "Eat normally, pack your kit and charge your watch and bike computer."),
        (when(180), f"A meal you've eaten before training, with about {round(1.5 * kg, -1):.0f} g of carbs. Porridge with banana and honey, plus toast, is close."),
        (when(75), "Arrive, collect your number" + (", rack your bike and walk the way in and out of transition." if len(legs) > 1 else " and check your tyres.")),
        (when(20), "Ten minutes of easy jogging with a few quick strides." if legs[0] != "bike" else "Spin your legs for ten minutes in an easy gear."),
        (when(0), "Start slower than feels right."),
    ]

    pacing = []
    for k in legs:
        if k == "bike":
            text = ("Hold an effort you could still talk in short sentences at. If your legs burn on a hill, change down."
                    if bike_h > 1.5 else "Strong but steady. Settle for the first 5 minutes before you push.")
            if "run2" in legs:
                text += " Ease off and spin for the last kilometre to get ready to run."
            aim = f"about {race['bike_km'] / (est['bike_s'] / 3600):.0f} km/h" if est else ""
        elif k == "run1":
            text, aim = "Let people go. The first kilometre should feel too easy; you have a bike and a run to come.", ""
        else:
            text = "Your legs will feel odd for the first ten minutes. Take short, quick steps and let it pass." if len(legs) > 1 else "Start easy and finish faster."
            if race["run2_km"] > 15:
                text += " Walk through every drinks station."
            aim = ""
        if k != "bike" and est:
            aim = f"about {est[f'{k}_pace_s'] // 60}:{est[f'{k}_pace_s'] % 60:02d} per km"
        pacing.append({"leg": "Bike" if k == "bike" else "Run", "km": race[f"{k}_km"], "aim": aim, "text": text, "sport": "ride" if k == "bike" else "run"})

    if hours < 1.25:
        fuel = ["The meal beforehand is enough. Sip water if you're thirsty."]
    elif hours < 2.5:
        fuel = ["30 to 60 g of carbs an hour. A gel is usually 20 to 30 g, so one every 30 to 40 minutes.",
                "A 500 ml bottle an hour, more if it's hot." + (" Take most of it on the bike." if bike_h else "")]
    else:
        fuel = ["60 to 90 g of carbs an hour on the bike, starting in the first 20 minutes. Set your bike computer to remind you."]
        if "run2" in legs:
            fuel.append("30 to 60 g an hour on the run, where your stomach will take less.")
        grams = bike_h * 60, bike_h * 90
        if "run2" in legs:
            grams = grams[0] + (hours - bike_h) * 30, grams[1] + (hours - bike_h) * 60
        fuel += [f"That's {_range(*grams, 10)} g in all. Aim for the low end unless you've practised more.",
                 "500 to 750 ml an hour, with salt in some of it. Drink to thirst rather than forcing it."]
    if hours >= 1.25:
        fuel.append("Practise with the same food on your long rides. Nothing new on the day.")

    kit = []
    if "bike" in legs:
        kit.append(("Bike", ["Bike, serviced and tyres pumped", "Helmet", "Bottles filled", "Bike computer, charged", "Spare tube, levers and pump"]
                    + (["Cycling shoes and glasses", "Gloves and a light jacket"] if legs == ["bike"] else ["Cycling shoes, if you use them", "Glasses"])))
    if legs != ["bike"]:
        kit.append(("Run", ["Running shoes you've already worn in", "Socks, plus a spare pair", "Cap"] + (["Elastic laces"] if "bike" in legs else [])))
    kit.append(("Everything else", ["Watch, charged", "Race number and pins" + (" or belt" if legs != ["bike"] else ""), "Photo ID and entry email", "Suncream"]
                + (["Gels and snacks"] if hours >= 1.25 else []) + ["Warm top for afterwards", "Food and drink for the finish"]))

    tips = []
    if "bike" in legs and len(legs) > 1:
        tips = ["Fasten your helmet before you touch the bike, and leave it fastened until the bike is racked. It's the most common penalty.",
                "Number on your back for the bike and on your front for the run. A belt lets you spin it round.",
                "Check the race rules on riding close behind others. Most amateur races don't allow it."]
    return {"hours": round(hours, 1), "timeline": [{"when": w, "text": t} for w, t in timeline], "pacing": pacing, "fuel": fuel,
            "kit": [{"group": g, "items": i} for g, i in kit], "tips": tips}
