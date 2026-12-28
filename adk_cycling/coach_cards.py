"""
Cards the coach can put in a conversation. The model picks which one to show; every
number on it is read here, from the same data as the rest of the app, so a card can't
disagree with the page it links to.

One card shape covers everything, so there's one renderer in chat.html:
  {type: "card", title, sub, badge: {text, tone}, big: {value, unit, sub, tone}, facts: [{label, value, note, tone}],
   segments: [{label, value, sport}], meters: [{label, have, need, unit}], days: [{label, today, items}],
   rows: [{title, text, value, tone, sport}], why, do: [str], note, link: {href, text}}
Every card and chart says what, why and how: the title and numbers, `why` they matter, and
`do`, a few short steps.
tone is green, amber, red or grey. Charts are {type: "chart"}, see chart().
"""
from __future__ import annotations

from datetime import date, timedelta
from statistics import mean, median
from typing import Any, Callable, Optional
from uuid import uuid4

import advice
import duathlon as du
import insights
import season_data as sd

VERDICT_TONE = {"go": "green", "ease": "amber", "swap": "amber", "rest": "red"}


def _new(kind: str, **fields: Any) -> dict:
    return {"id": uuid4().hex, "type": kind, **{k: v for k, v in fields.items() if v not in (None, "", [])}}


def _hm(seconds: float) -> str:
    m = round(seconds / 60)
    return f"{m // 60} h {m % 60:02d}" if m >= 60 else f"{m} min"


def _clock(seconds: float) -> str:
    s = round(seconds)
    return f"{s // 3600}:{s % 3600 // 60:02d}:{s % 60:02d}" if s >= 3600 else f"{s // 60}:{s % 60:02d}"


def _day(d: str, fmt: str = "%a %-d %b") -> str:
    return du._d(d).strftime(fmt)


# ── Charts ───────────────────────────────────────────────────────────────────

# key: (name, unit, decimals, source, column, how a week adds up)
METRICS: dict[str, tuple[str, str, int, str, str, str]] = {
    "sleep": ("Sleep", "h", 1, "stats", "sleep_total_hr", "mean"),
    "sleep_score": ("Sleep score", "", 0, "stats", "sleep_score", "mean"),
    "weight": ("Weight", "kg", 1, "stats", "weight_kg", "mean"),
    "resting_heart_rate": ("Resting heart rate", "bpm", 0, "stats", "rhr", "mean"),
    "hrv": ("HRV, 7-day", "ms", 0, "stats", "hrv_avg", "mean"),
    "body_battery": ("Body Battery on waking", "", 0, "stats", "body_battery_high", "mean"),
    "stress": ("Stress", "", 0, "stats", "avg_stress", "mean"),
    "steps": ("Steps", "", 0, "stats", "steps", "mean"),
    "calories_burned": ("Calories burned", "kcal", 0, "stats", "cals_total", "mean"),
    "calories_eaten": ("Calories eaten", "kcal", 0, "food", "calories_eaten", "mean"),
    "protein": ("Protein", "g", 0, "food", "protein_g", "mean"),
    "run_km": ("Running", "km", 1, "acts", "run", "sum"),
    "ride_km": ("Riding", "km", 0, "acts", "ride", "sum"),
    "training_hours": ("Training", "h", 1, "acts", "hours", "sum"),
    "mood": ("Mood", "out of 5", 1, "mood", "mood_score", "mean"),
}


def _daily(source: str, column: str, since: str, today: str) -> dict[str, float]:
    g = f"{sd.PROJECT_ID}.garmin"
    if source == "acts":
        out: dict[str, float] = {}
        for a in sd.load_activities((du._d(today) - du._d(since)).days):
            kind = du.sport(a["activity_type"])
            v = (a.get("duration_s") or 0) / 3600 if column == "hours" else (a.get("distance_m") or 0) / 1000 if kind == column else 0
            if v and (column != "hours" or kind != "other"):
                iso = str(a["date"])[:10]
                out[iso] = out.get(iso, 0) + v
        return out
    if source == "food":
        rows = sd._query(f"SELECT date, {column} AS v FROM {sd.food_days()} WHERE date >= '{since}' AND logged")
    elif source == "mood":
        rows = sd._query(f"""
            SELECT date, AVG(mood_score) AS v FROM (
              SELECT date, mood_score FROM `{g}.morning_checkin` WHERE date >= '{since}'
              UNION ALL SELECT date, mood_score FROM `{g}.evening_checkin` WHERE date >= '{since}')
            GROUP BY date""")
    else:
        # Some past nights have filled-in scores and HRV. They're guesses, so leave them out.
        col = "weight_lbs / 2.20462" if column == "weight_kg" else column
        guess = "AND NOT IFNULL(is_estimated_biometrics, FALSE)" if column in ("sleep_score", "hrv_avg") else ""
        rows = sd._query(f"""
            SELECT date, IF(TRUE {guess}, {col}, NULL) AS v FROM `{g}.garmin_stats` WHERE date >= '{since}'
            QUALIFY ROW_NUMBER() OVER (PARTITION BY date ORDER BY run_date DESC, timestamp DESC) = 1""")
    out = {str(r["date"])[:10]: float(r["v"]) for r in rows if r.get("v")}
    if column in ("steps", "cals_total"):
        out.pop(today, None)  # the day isn't over, so it would look like a slump
    return out


def _story(values: dict[str, float], days: int, how: str, today: date) -> dict:
    """The average, and the latest stretch against the one before it."""
    span = 28 if days > 62 else 7
    def part(back: int) -> list[float]:
        return [v for d, v in values.items() if back <= (today - du._d(d)).days < back + span]
    now, before = part(0), part(span)
    out: dict[str, Any] = {"span": f"last {span} days"}
    if how == "sum":
        out["now"], out["before"] = sum(now), sum(before) if values and min(values) <= (today - timedelta(days=span)).isoformat() else None
    else:
        out["now"] = mean(now) if len(now) >= 3 else None
        out["before"] = mean(before) if len(before) >= 3 else None
    return out


def chart(metrics: list[str], days: int = 30) -> dict:
    """One or two measures over time. Up to two months is daily; beyond that, and for
    distance from four weeks, each point is a week."""
    keys = list(dict.fromkeys(k for k in metrics if k in METRICS))[:2]
    if not keys:
        raise ValueError(f"Choose from: {', '.join(METRICS)}")
    days = max(7, min(int(days), 365))
    today = sd.today_local()
    start = today - timedelta(days=days - 1)
    weekly = days > 62 or (days >= 28 and any(METRICS[k][5] == "sum" for k in keys))
    if weekly:
        start -= timedelta(days=start.weekday())
    points = [start + timedelta(days=i) for i in range(0, (today - start).days + 1, 7 if weekly else 1)]

    series = []
    for k in keys:
        name, unit, dp, source, column, how = METRICS[k]
        # Read far enough back that "against the time before" works on short charts too.
        values = _daily(source, column, min(start, today - timedelta(days=62)).isoformat(), today.isoformat())
        data: list[Optional[float]] = []
        for p in points:
            got = [values[iso] for i in range(7 if weekly else 1) if (iso := (p + timedelta(days=i)).isoformat()) in values]
            data.append(round(sum(got) if how == "sum" else mean(got), dp) if got else (0 if how == "sum" else None))
        story = _story(values, days, how, today)
        shown = [v for v in data if v is not None]
        if story["now"] is None and shown and values:  # too few lately to average, so give the last one
            story = {"now": values[max(values)], "before": None, "span": f"on {_day(max(values), '%-d %b')}"}
        series.append({"key": k, "label": name, "unit": unit, "dp": dp, "bars": how == "sum" or k in ("steps", "calories_eaten"), "data": data,
                       "average": round(mean(shown), dp) if shown and how == "mean" else None,
                       **{x: round(story[x], dp) if story[x] is not None else None for x in ("now", "before")}, "span": story["span"]})
    if not any(v for s in series for v in s["data"]):
        raise ValueError("There's nothing recorded for that in this period.")
    return _new("chart", title=" and ".join(s["label"] if i == 0 else s["label"][0].lower() + s["label"][1:] if not s["label"].isupper() and s["key"] not in ("hrv", "body_battery") else s["label"]
                                            for i, s in enumerate(series)),
                **dict(zip(("why", "do"), _reading(series))), metrics=keys, days=days, weekly=weekly, labels=[p.isoformat() for p in points], series=series)


# (which way is better, why it matters, what to do if it's off, what to do if it's fine)
READING: dict[str, tuple[int, str, list[str], list[str]]] = {
    "sleep": (1, "Sleep is when training turns into fitness.", ["Go to bed half an hour earlier tonight", "Leave your phone outside the bedroom"], ["Keep the same bedtime this week"]),
    "sleep_score": (1, "It shows how restful your nights are, not just how long.", ["Keep the same bedtime all week", "Have your last coffee before lunch"], ["Keep your evenings as they are"]),
    "weight": (0, "The trend matters, not any one day. Water alone moves it by a kilo or two.", [], ["Weigh in once a week, before breakfast", "Keep protein at every meal"]),
    "resting_heart_rate": (-1, "A rise can mean tiredness, stress or a cold coming on. A slow fall usually means you're getting fitter.", ["Keep easy days properly easy", "Get to bed early for the next two nights"], ["Carry on as you are"]),
    "hrv": (1, "It shows how well you're recovering. Compare it with your own usual, not anyone else's.", ["Keep easy days properly easy", "Get to bed early for the next two nights"], ["Carry on as you are"]),
    "body_battery": (1, "It's how much you've recharged overnight.", ["Put sleep first for the next few nights", "Keep hard sessions for the mornings it's high"], ["Do your hard sessions on the mornings it's high"]),
    "stress": (-1, "Stress uses up the same recovery as training.", ["Take ten minutes a day to switch off", "Go easier on days it's high"], ["Keep doing what helps you switch off"]),
    "steps": (1, "Everyday walking burns energy without tiring your legs for training.", ["Add a 20-minute walk to your day", "Take calls on your feet"], ["Keep it up"]),
    "calories_burned": (0, "It sets how much you can eat, so big days need more food.", [], ["Eat more on your big training days", "Trim on rest days, not training days"]),
    "calories_eaten": (0, "Too much slows your weight loss. Too little slows your training.", [], ["Log every day, even roughly", "Keep any cutting back for rest days"]),
    "protein": (1, "It protects your muscle while you lose weight.", ["Add a pot of skyr or two eggs to breakfast", "Have a palm-sized portion at lunch and dinner"], ["Spread it over your meals"]),
    "run_km": (1, "Regular running toughens your legs. Big jumps are what injure them.", ["If nothing hurts, build back up a little each week", "Keep most of it easy"], ["Add no more than about 10% a week", "Keep most of it easy"]),
    "ride_km": (1, "Riding builds endurance while your legs get a rest from running.", ["Fit in one more easy ride this week", "Ride indoors if the weather's poor"], ["Make your long ride a little longer"]),
    "training_hours": (1, "Turning up week after week is what makes you fitter.", ["Do a short session rather than none", "Put this week's sessions in your calendar"], ["Build up a little at a time", "Take the easier weeks as they come"]),
    "mood": (1, "How you feel affects how you sleep, eat and train.", ["Get outside in daylight today", "Tell someone you trust if it stays low"], ["Notice what's been helping, and keep it in"]),
}
ENOUGH = {"sleep": 7, "steps": 8000, "mood": 3}  # below this it needs work, whichever way it's going


def _reading(series: list[dict]) -> tuple[str, list[str]]:
    """Why these measures matter, and what to do given which way they're going."""
    why, off, fine = [], [], []
    for s in series:
        better, reason, fix, keep = READING[s["key"]]
        why.append(reason)
        now, before = s["now"], s["before"]
        if s["key"] == "weight":
            w = sd.get_today().get("weight") or {}
            fine += insights.WEIGHT_DO.get(w.get("status"), keep)
        elif now is not None and (now < ENOUGH.get(s["key"], 0) or before and better * (now - before) / before < -0.05):
            off += fix
        else:
            fine += keep
    return " ".join(why), list(dict.fromkeys(off + fine))[:4]


def _avoid() -> list[str]:
    """What an injury rules out today."""
    return sd.get_today()["readiness"].get("avoid") or []


def _said(x: tuple[str, list[str]]) -> dict:
    return {"why": x[0], "do": x[1]}


def _after(kind: str, zones: list[float], today: bool) -> tuple[str, list[str]]:
    """What a finished session did for them, and what comes next."""
    hard = sum(zones) > 120 and sum(zones[3:]) / sum(zones) >= 0.25
    why = "Stronger legs protect your knees and shins, and help on hills." if kind == "strength" else \
          "That was a hard one. Hard efforts raise the pace you can hold, once you've recovered from them." if hard else \
          "Easy miles are where most of your endurance comes from." if sum(zones) > 120 else "Every session you finish adds to your endurance."
    eat = ["Eat something with protein and carbs", "Have a good drink of water"] if today else []
    return why, eat + (["Keep the next day easy"] if hard else ["Leave a day before your next strength session"] if kind == "strength" else ["Carry on with the plan"])


# ── Cards ────────────────────────────────────────────────────────────────────

def _sessions(d: dict) -> list[dict]:
    rows = [{"title": x["title"], "value": f"{x['km']:g} km" if x["km"] else f"{x['minutes']} min", "sport": x["sport"], "done": True} for x in d["done"]]
    for s in d["sessions"] + d["extras"]:
        if s.get("status") == "completed":
            continue
        mins = s.get("target_duration_min") or s.get("minutes")
        rows.append({"title": s["title"], "text": s.get("note") or s.get("how") or "", "sport": s.get("sport") or s.get("kind"),
                     "value": f"{mins} min" if mins and " min" not in s["title"] else ""})
    return rows


def today_card(_: str) -> dict:
    d = sd.get_today()
    ready = d["readiness"]
    why, do = advice.readiness(d) if ready["verdict"] != "unknown" else ("Nothing has come through from your watch yet, so go by how you feel.", ["Sync your watch", "Do your morning check-in"])
    tones = {"ok": "", "warn": "amber", "bad": "red"}
    facts = [{"label": f["label"], "value": f["value"], "note": f["note"], "tone": tones[f["level"]]}
             for f in du.body_facts(sd.load_stats(), du._d(d["date"]))]
    return _new("card", title=ready["headline"], why=why, do=do, badge={"text": "Today", "tone": VERDICT_TONE.get(ready["verdict"], "grey")},
                facts=facts, rows=_sessions(d) or [{"title": "Nothing planned", "text": "Rest counts as training."}],
                link={"href": "/training", "text": "This week"})


def week_card(_: str) -> dict:
    d = sd.get_today()
    days = [{"label": du._d(x["date"]).strftime("%a"), "date": x["date"], "today": x["date"] == d["date"],
             "items": [{"sport": i["sport"], "state": i["state"], "title": i["title"]} for i in x["items"]]} for x in d["week"]["days"]]
    rows = []
    for x in d["week"]["days"]:
        if x["event"] and x["date"] >= d["date"]:
            rows.append({"title": x["event"]["label"], "text": _day(x["date"], "%A"), "sport": "other"})
        for i in x["items"]:
            if i["state"] in ("planned", "suggested"):
                rows.append({"title": i["title"], "text": _day(x["date"], "%A") + (f". {i['weather']}" if i["weather"] else ""), "sport": i["sport"], "value": f"{i['minutes']} min" if i.get("minutes") else ""})
    left = sum(1 for x in days for i in x["items"] if i["state"] in ("planned", "suggested"))
    done = sum(1 for x in days for i in x["items"] if i["state"] == "done")
    planned = [(x["date"], i) for x in d["week"]["days"] for i in x["items"] if i["state"] in ("planned", "suggested") and x["date"] >= d["date"]]
    if planned:
        on, first = planned[0]
        why = advice.purpose(first)
        do = [f"Next up: {advice.in_title(first)}, {'today' if on == d['date'] else _day(on, '%A')}", "Move one now if a day won't work"]
    elif done:
        why, do = "You've done everything planned. Resting now is what makes it count.", ["Rest, or go for a walk", "Have a look at next week"]
    else:
        why, do = "There's nothing planned for the rest of this week.", ["Tell me which days you're free, and I'll plan around them"]
    return _new("card", title="Your week", sub=f"{done} done, {left} to go", days=days, rows=rows, why=why, do=do, link={"href": "/training", "text": "Open the week"})


def race_card(name: str) -> dict:
    races = [r for r in sd.get_season()["races"] if r.get("rating")]
    if not races:
        raise ValueError("There are no races coming up.")
    words = [w for w in name.lower().split() if len(w) > 1]
    score = lambda r: sum(w in f"{r['name']} {_day(r['date'], '%-d %B')}".lower() for w in words)
    r = max(races, key=lambda r: (score(r), -r["days"]))
    e, x = r.get("estimate"), r["rating"]
    legs = {"run1": ("Run", "run"), "bike": ("Bike", "ride"), "run2": ("Run", "run")}
    return _new("card", title=r["name"], sub=f"{_day(r['date'], '%a %-d %B')} · " + ", ".join(f"{r[k + '_km']:g} km {'bike' if k == 'bike' else 'run'}" for k in r["legs"]),
                badge={"text": x["label"], "tone": x["rag"]}, big={"value": str(r["days"]), "unit": "day" if r["days"] == 1 else "days"},
                segments=[{"label": legs[k][0], "value": _clock(e[f"{k}_s"]), "size": e[f"{k}_s"], "sport": legs[k][1]} for k in r["legs"]] if e else None,
                **_said(advice.race_advice(r, _avoid())), note=f"Estimate today: {_clock(e['low_s'])} to {_clock(e['high_s'])}" if e else None,
                rows=[{"title": p["name"], "text": p["text"], "tone": p["rag"]} for p in x["parts"]],
                link={"href": f"/race?id={r['id']}", "text": "Race plan"})


def races_card(_: str) -> dict:
    races = [r for r in sd.get_season()["races"] if r.get("rating")]
    if not races:
        raise ValueError("There are no races coming up.")
    return _new("card", title="Your races", rows=[
        {"title": r["name"], "text": f"{_day(r['date'], '%-d %B')}, {r['rating']['label'].lower()}" + (f". Weakest: {r['rating']['weakest'].lower()}" if r["rating"]["weakest"] else ""),
         "value": f"{r['days']} days", "tone": r["rating"]["rag"], "href": f"/race?id={r['id']}"} for r in races],
                why=f"{(near := min(races, key=lambda r: r['days']))['name']} comes first. {advice.race_advice(near)[0]}", do=advice.race_advice(near, _avoid())[1], link={"href": "/season", "text": "Races"})


def build_up_card(_: str) -> dict:
    rows = sd.get_season()["build_up"]
    if not rows:
        raise ValueError("The build-up needs a race to aim at.")
    series = [{"key": k, "label": name, "unit": "km", "dp": dp, "bars": True, "data": [w[k] or 0 for w in rows]}
              for k, name, dp in (("run", "Long run", 1), ("ride", "Long ride", 0)) if any(w[k] for w in rows)]
    return _new("chart", title="Your longest run and ride each week", weekly=True, ahead=True, labels=[w["week"] for w in rows], series=series,
                why="Your longest session sets how far you can comfortably race. Building it slowly keeps you uninjured.",
                do=["Get back to pain-free before building up again", "Build back from where you are, not where you were"] if "run" in _avoid() else ["Do this week's long one, however slowly", "Don't skip ahead, even if it feels easy", "Take the lighter weeks as they come"],
                races=[i for i, w in enumerate(rows) if w["races"]], link={"href": "/season", "text": "Every week"})


def food_card(_: str) -> dict:
    d = sd.get_today()
    f = d["fuel"]
    if not f:
        raise ValueError("The food target needs five full days of watch data.")
    rows = sd._query(f"SELECT calories_eaten, protein_g, from_garmin FROM {sd.food_days()} WHERE date = '{d['date']}'")
    eaten = rows[0] if rows else {}
    kcal, protein = eaten.get("calories_eaten") or 0, eaten.get("protein_g") or 0
    left, short = f["kcal"] - kcal, f["protein_g"] - protein
    do = ["Carry on as normal tomorrow: don't skip meals to make up for it"] if left < 0 else [f"You have {left:,.0f} kcal left to eat today"] if left else []
    if eaten.get("from_garmin"):
        do.append(f"Aim for {f['protein_g']} g of protein over the day")
    else:
        do.append(f"Get {short:.0f} g more protein: a chicken breast is about 30 g, a pot of skyr about 15 g" if short > 5 else "Protein is sorted for today")
    return _new("card", title=f["label"], why=f["why"], do=do, big={"value": f"{abs(left):,.0f}", "unit": "kcal left" if left >= 0 else "kcal over"},
                meters=[{"label": "Calories", "have": round(kcal), "need": f["kcal"], "unit": ""}, {"label": "Protein", "have": round(protein), "need": f["protein_g"], "unit": " g"}],
                note="Calories so far are from MyFitnessPal, which doesn't pass on protein. Meals logged here have both." if eaten.get("from_garmin") else None,
                link={"href": "/calories", "text": "Food"})


def session_card(which: str) -> dict:
    acts = sorted((a for a in sd.load_activities(120) if du.sport(a["activity_type"]) != "other"), key=lambda a: str(a.get("start_time_local") or a["date"]), reverse=True)
    kind = next((k for k, words in (("run", ("run", "jog")), ("ride", ("rid", "bik", "cycl", "zwift")), ("strength", ("strength", "gym"))) if any(w in which.lower() for w in words)), None)
    acts = [a for a in acts if not kind or du.sport(a["activity_type"]) == kind]
    if which[:4].isdigit():
        acts = [a for a in acts if str(a["date"])[:10] == which[:10]]
    if not acts:
        raise ValueError("There's no session like that in the last four months.")
    a = acts[0]
    kind, km, secs = du.sport(a["activity_type"]), (a.get("distance_m") or 0) / 1000, a.get("duration_s") or 0
    pace = (lambda x: x["duration_s"] / (x["distance_m"] / 1000)) if kind == "run" else (lambda x: x["distance_m"] / x["duration_s"] * 3.6)
    facts = [{"label": "Time", "value": _hm(secs)}]
    if km >= 0.5 and secs:
        like = [pace(b) for b in acts[1:] if b.get("distance_m") and b.get("duration_s") and b["activity_type"] == a["activity_type"]
                and 0.7 <= b["distance_m"] / a["distance_m"] <= 1.4]
        usual = median(like) if len(like) >= 3 else None
        show = (lambda v: f"{_clock(v)}/km") if kind == "run" else (lambda v: f"{v:.1f} km/h")
        better = usual and (pace(a) < usual * 0.98 if kind == "run" else pace(a) > usual * 1.02)
        facts.append({"label": "Pace" if kind == "run" else "Speed", "value": show(pace(a)), "note": f"usual {show(usual)}" if usual else "", "tone": "green" if better else ""})
    if a.get("avg_hr"):
        facts.append({"label": "Heart rate", "value": f"{a['avg_hr']:.0f} bpm", "note": f"max {a['max_hr']:.0f}" if a.get("max_hr") else ""})
    if (a.get("elevation_gain_m") or 0) >= 20:
        facts.append({"label": "Climbing", "value": f"{a['elevation_gain_m']:.0f} m"})
    zones = [a.get(f"hr_zone_{i}_secs") or 0 for i in range(1, 6)]
    names = ("Very easy", "Easy", "Steady", "Hard", "Flat out")
    return _new("card", title=a["title"] or kind.title(), sub=_day(str(a["date"])[:10], "%A %-d %B"), sport=kind, **_said(_after(kind, zones, str(a["date"])[:10] == sd.today_local().isoformat())),
                big={"value": f"{km:.1f}", "unit": "km"} if km >= 0.5 else None, facts=facts,
                segments=[{"label": n, "value": _hm(z), "size": z, "zone": i} for i, (n, z) in enumerate(zip(names, zones), 1) if z >= 30] if sum(zones) > 120 else None,
                link={"href": {"run": "/running", "ride": "/cycling", "strength": "/strength"}.get(kind, "/training"), "text": "All " + {"run": "runs", "ride": "rides", "strength": "strength"}.get(kind, "training")})


def night_card(_: str) -> dict:
    rows = sd._query(f"""
        SELECT date, sleep_total_hr, sleep_deep_hr, sleep_rem_hr, sleep_light_hr, sleep_score, is_estimated_biometrics
        FROM `{sd.PROJECT_ID}.garmin.garmin_stats` WHERE date >= '{(sd.today_local() - timedelta(days=28)).isoformat()}'
        QUALIFY ROW_NUMBER() OVER (PARTITION BY date ORDER BY run_date DESC, timestamp DESC) = 1 ORDER BY date DESC""")
    rows = [r for r in rows if r.get("sleep_total_hr")]
    if not rows:
        raise ValueError("No night has synced lately.")
    n, before = rows[0], rows[1:]
    slept = n["sleep_total_hr"]
    usual = lambda k: median(x) if len(x := [r[k] for r in before if r.get(k)]) >= 7 else None
    fact = lambda label, k: {"label": label, "value": du.hm(n[k]), "note": f"usual {du.hm(u)}" if (u := usual(k)) else ""} if n.get(k) else None
    last = str(n["date"])[:10] == sd.today_local().isoformat()
    stages = [("Deep", "sleep_deep_hr", 1), ("Dreaming", "sleep_rem_hr", 2), ("Light", "sleep_light_hr", 3)]  # sleep_awake_hr holds the whole night, so it is no use
    return _new("card", title="Last night" if last else f"Night before {_day(str(n['date'])[:10])}",
                sub="" if last else "Last night hasn't synced yet.", big={"value": du.hm(slept), "unit": f"usual {du.hm(u)}" if (u := usual("sleep_total_hr")) else ""},
                badge={"text": "Good" if slept >= 7 else "Short" if slept >= du.SLEEP_EASE_H else "Very short", "tone": "green" if slept >= 7 else "amber" if slept >= du.SLEEP_EASE_H else "red"},
                segments=[{"label": name, "value": du.hm(n[k]), "size": n[k], "stage": i} for name, k, i in stages if n.get(k)],
                facts=[f for f in (fact("Deep", "sleep_deep_hr"), fact("Dreaming", "sleep_rem_hr"),
                                   {"label": "Score", "value": f"{n['sleep_score']:.0f}"} if n.get("sleep_score") and not n.get("is_estimated_biometrics") else None) if f],
                **_said(("Sleep is when training turns into fitness, and you got enough for it to work.", ["Go by today's plan", "Keep the same bedtime tonight"]) if slept >= 7
                        else ("Sleep is when training turns into fitness, so a short night means less to work with.", ["Keep today easy" if last else "Keep the next session easy if you're still tired", "Go to bed half an hour earlier tonight", "Leave your phone outside the bedroom"])),
                link={"href": "/health", "text": "Body"})


def review_card(_: str) -> dict:
    r = sd.get_review()
    return _new("card", title="Your week in review", sub=f"{_day(r['week'], '%-d %b')} to {_day(r['end'], '%-d %b')}",
                rows=[{"title": x, "tone": "green"} for x in r["good"][:4]] + [{"title": x, "tone": "amber"} for x in r["slipped"][:3]],
                why=r["change"]["why"], do=[f"Next week: {r['change']['title'][0].lower()}{r['change']['title'][1:]}"], link={"href": "/review", "text": "Full review"})


def patterns_card(_: str) -> dict:
    p = sd.get_patterns()
    rows = []
    for h in p["habits"]:
        text = ". ".join(x["text"][0].upper() + x["text"][1:] for x in h["links"]) if h["links"] else "No clear difference" if h["state"] == "none" else f"Needs about {h['need']} more evening check-ins"
        rows.append({"title": h["label"], "text": text, "tone": ("green" if h["links"][0]["good"] else "amber") if h["links"] else "grey"})
    linked = [h for h in p["habits"] if h["links"]]
    if linked:
        h = next((h for h in linked if not h["links"][0]["good"]), linked[0])  # one that costs them sleep is the one to act on
        best = ("These go together in your data, which isn't proof that one causes the other. Changing one thing at a time tells you more.",
                insights.PATTERN_DO.get(h.get("key"), (["Change one thing for a week and compare"], ["Keep it up"]))[bool(h["links"][0]["good"])])
    else:
        best = "Nothing stands out yet. More evenings logged will show what helps.", ["Do your evening check-in each day", "Look again in a couple of weeks"]
    return _new("card", title="What goes with a good night", rows=rows, **_said(best), link={"href": "/mind", "text": "Mind"})


def weather_card(_: str) -> dict:
    """The next week, judged for riding in the hours they have free."""
    import profile as profile_store
    outlook, _trainer = sd._outlook()
    if not outlook:
        raise ValueError("The forecast isn't available right now. Check there's a location in Settings.")
    tones = {"good": "green", "window": "amber", "grim": "red"}
    rows = [{"title": f"{w['icon']} {_day(d, '%A')}", "tone": tones[w["state"]],
             "text": w["text"], "value": f"{w['low']:.0f} to {w['high']:.0f}°" if w["low"] is not None else ""} for d, w in list(outlook.items())[:5]]
    days = lambda *states: [_day(d, "%A") for d, w in list(outlook.items())[:5] if w["state"] in states]
    names = lambda xs: " and ".join([", ".join(xs[:-1]), xs[-1]] if xs[1:] else xs)
    good, window, grim = days("good"), days("window"), days("grim")
    do = [f"Best for riding outside: {names(good)}" if good else "", f"Pick your time: {names(window)}" if window else "", f"Stay indoors: {names(grim)}" if grim else ""]
    why = ("Dry, calm hours make for a safer ride, and one you'll want to repeat." if good else "There's no clear day, so timing matters." if window else "It's not much fun, and less safe, on a bike in this.")
    return _new("card", title="Riding weather", why=why, do=[x for x in do if x], sub=(profile_store.load().get("location") or {}).get("place_name", ""), rows=rows,
                note="Work days only count before and after work.")


def injuries_card(_: str) -> dict:
    d = sd.get_injuries()
    rows = [{"title": i["name"], "text": " ".join(x for x in (f"{i['stage_label']}, day {i['days'] + 1}.", f"{i['trend'].capitalize()}." if i["trend"] else "", i["effect"]) if x), "value": f"{i['pain']}/10",
             "tone": "red" if i["pain"] >= 6 else "amber" if i["pain"] >= 4 or i["avoid"] else "green"} for i in d["active"]]
    rows += [{"title": t["title"], "text": t["text"], "tone": "amber"} for t in d["trends"][:2]]
    todo = [a["title"] for i in d["active"] for a in i["actions"]][:4]
    said = ("Scoring it each day lets your plan ease off, or bring things back, at the right time.", todo or ["Keep scoring it each day", "Stop if a session makes it hurt more"]) if d["active"] else \
           ("Nothing is holding your training back.", ["Say so at the first twinge: two easy days early can save weeks"])
    return _new("card", title="Injuries", rows=rows or [{"title": "Nothing being tracked", "text": "Tell me if something hurts and your plan will work around it."}],
                **_said(said), link={"href": "/injuries", "text": "History"})


CARDS: dict[str, Callable[[str], dict]] = {
    "today": today_card, "week": week_card, "race": race_card, "all_races": races_card, "race_build_up": build_up_card, "food": food_card,
    "session": session_card, "last_night": night_card, "week_review": review_card, "sleep_patterns": patterns_card, "weather": weather_card,
    "injuries": injuries_card,
}


def as_text(card: dict) -> str:
    """One line, for reminding the model what an earlier reply showed."""
    if card["type"] == "action":
        return f"[Offered: {card['title']}. {card.get('result') or ('Not tapped yet' if card['state'] == 'open' else 'Turned down')}]"
    return f"[Showed a {card['type']}: {card['title']}]"
