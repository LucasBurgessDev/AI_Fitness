"""
Cards the coach can put in a conversation. The model picks which one to show; every
number on it is read here, from the same data as the rest of the app, so a card can't
disagree with the page it links to.

One card shape covers everything, so there's one renderer in chat.html:
  {type: "card", title, sub, badge: {text, tone}, big: {value, unit, sub, tone}, facts: [{label, value, note, tone}],
   segments: [{label, value, sport}], meters: [{label, have, need, unit}], days: [{label, today, items}],
   rows: [{title, text, value, tone, sport}], note, link: {href, text}}
tone is green, amber, red or grey. Charts are {type: "chart"}, see chart().
"""
from __future__ import annotations

from datetime import date, timedelta
from statistics import mean, median
from typing import Any, Callable, Optional
from uuid import uuid4

import duathlon as du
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
                metrics=keys, days=days, weekly=weekly, labels=[p.isoformat() for p in points], series=series)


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
    tones = {"ok": "", "warn": "amber", "bad": "red"}
    facts = [{"label": f["label"], "value": f["value"], "note": f["note"], "tone": tones[f["level"]]}
             for f in du.body_facts(sd.load_stats(), du._d(d["date"]))]
    return _new("card", title=ready["headline"], sub=ready["advice"], badge={"text": "Today", "tone": VERDICT_TONE.get(ready["verdict"], "grey")},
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
    return _new("card", title="Your week", sub=f"{done} done, {left} to go", days=days, rows=rows, link={"href": "/training", "text": "Open the week"})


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
                note=f"Estimate today: {_clock(e['low_s'])} to {_clock(e['high_s'])}" if e else None,
                rows=[{"title": p["name"], "text": p["text"], "tone": p["rag"]} for p in x["parts"]],
                link={"href": f"/race?id={r['id']}", "text": "Race plan"})


def races_card(_: str) -> dict:
    races = [r for r in sd.get_season()["races"] if r.get("rating")]
    if not races:
        raise ValueError("There are no races coming up.")
    return _new("card", title="Your races", rows=[
        {"title": r["name"], "text": f"{_day(r['date'], '%-d %B')}, {r['rating']['label'].lower()}" + (f". Weakest: {r['rating']['weakest'].lower()}" if r["rating"]["weakest"] else ""),
         "value": f"{r['days']} days", "tone": r["rating"]["rag"], "href": f"/race?id={r['id']}"} for r in races], link={"href": "/season", "text": "Races"})


def build_up_card(_: str) -> dict:
    rows = sd.get_season()["build_up"]
    if not rows:
        raise ValueError("The build-up needs a race to aim at.")
    series = [{"key": k, "label": name, "unit": "km", "dp": dp, "bars": True, "data": [w[k] or 0 for w in rows]}
              for k, name, dp in (("run", "Long run", 1), ("ride", "Long ride", 0)) if any(w[k] for w in rows)]
    return _new("chart", title="Your longest run and ride each week", weekly=True, ahead=True, labels=[w["week"] for w in rows], series=series,
                races=[i for i, w in enumerate(rows) if w["races"]], link={"href": "/season", "text": "Every week"})


def food_card(_: str) -> dict:
    d = sd.get_today()
    f = d["fuel"]
    if not f:
        raise ValueError("The food target needs five full days of watch data.")
    rows = sd._query(f"SELECT calories_eaten, protein_g, from_garmin FROM {sd.food_days()} WHERE date = '{d['date']}'")
    eaten = rows[0] if rows else {}
    kcal, protein = eaten.get("calories_eaten") or 0, eaten.get("protein_g") or 0
    left = f["kcal"] - kcal
    return _new("card", title=f["label"], sub=f["why"], big={"value": f"{abs(left):,.0f}", "unit": "kcal left" if left >= 0 else "kcal over"},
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
    return _new("card", title=a["title"] or kind.title(), sub=_day(str(a["date"])[:10], "%A %-d %B"), sport=kind,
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
                link={"href": "/health", "text": "Body"})


def review_card(_: str) -> dict:
    r = sd.get_review()
    return _new("card", title="Your week in review", sub=f"{_day(r['week'], '%-d %b')} to {_day(r['end'], '%-d %b')}",
                rows=[{"title": x, "tone": "green"} for x in r["good"][:4]] + [{"title": x, "tone": "amber"} for x in r["slipped"][:3]],
                note=f"Next week: {r['change']['title']}", link={"href": "/review", "text": "Full review"})


def patterns_card(_: str) -> dict:
    p = sd.get_patterns()
    rows = []
    for h in p["habits"]:
        text = ". ".join(x["text"][0].upper() + x["text"][1:] for x in h["links"]) if h["links"] else "No clear difference" if h["state"] == "none" else f"Needs about {h['need']} more evening check-ins"
        rows.append({"title": h["label"], "text": text, "tone": ("green" if h["links"][0]["good"] else "amber") if h["links"] else "grey"})
    return _new("card", title="What goes with a good night", rows=rows, note="Links, not proof of cause.", link={"href": "/mind", "text": "Mind"})


def weather_card(_: str) -> dict:
    """The next week, judged for riding in the hours they have free."""
    import profile as profile_store
    outlook, _trainer = sd._outlook()
    if not outlook:
        raise ValueError("The forecast isn't available right now. Check there's a location in Settings.")
    tones = {"good": "green", "window": "amber", "grim": "red"}
    rows = [{"title": f"{w['icon']} {_day(d, '%A')}", "tone": tones[w["state"]],
             "text": w["text"], "value": f"{w['low']:.0f} to {w['high']:.0f}°" if w["low"] is not None else ""} for d, w in list(outlook.items())[:5]]
    return _new("card", title="Riding weather", sub=(profile_store.load().get("location") or {}).get("place_name", ""), rows=rows,
                note="Work days only count before and after work.")


def injuries_card(_: str) -> dict:
    d = sd.get_injuries()
    rows = [{"title": i["name"], "text": " ".join(x for x in (f"{i['stage_label']}, day {i['days'] + 1}.", f"{i['trend'].capitalize()}." if i["trend"] else "", i["effect"]) if x), "value": f"{i['pain']}/10",
             "tone": "red" if i["pain"] >= 6 else "amber" if i["pain"] >= 4 or i["avoid"] else "green"} for i in d["active"]]
    rows += [{"title": t["title"], "text": t["text"], "tone": "amber"} for t in d["trends"][:2]]
    return _new("card", title="Injuries", rows=rows or [{"title": "Nothing being tracked", "text": "Tell me if something hurts and your plan will work around it."}],
                link={"href": "/injuries", "text": "History"})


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
