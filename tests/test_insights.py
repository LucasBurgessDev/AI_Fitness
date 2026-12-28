import os
import sys
from datetime import date, datetime, timedelta

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "adk_cycling"))
import insights  # noqa: E402
import wear  # noqa: E402

NOW = datetime(2026, 12, 24, 7, 55)


def stats(n=30, **today):
    rows = [{"date": (NOW.date() - timedelta(days=i)).isoformat(), "sleep_total_hr": 7.0, "rhr": 50, "hrv_avg": 60, "weight_lbs": 198} for i in range(n)]
    rows[0].update(today)
    return rows


def day(**k):
    monday = date(2026, 12, 21)
    days = lambda m: [{"date": (m + timedelta(days=i)).isoformat(), "items": []} for i in range(7)]
    return {"date": "2026-12-24", "readiness": {"verdict": "ease", "headline": "Take the edge off", "advice": "You only slept 5 h."}, "sessions": [], "extras": [], "done": [],
            "week": {"targets": {"run": 3, "ride": 2, "brick": 0, "strength": 2}, "done": {"run": 1, "ride": 2, "brick": 0, "strength": 1}, "days": days(monday)},
            "next_week": {"days": days(monday + timedelta(days=7))}, "forecast": [], "fuel": None, "weight": None, "next_race": None, "basics": [], **k}


def build(d=None, s=None, food=(), habits=(), old=(), now=NOW):
    return insights.build(now, d or day(), s if s is not None else stats(), list(food), list(habits), list(old))


def shift(rows, days):
    return [{**r, "date": (date.fromisoformat(r["date"]) + timedelta(days=days)).isoformat()} for r in rows]


def by(cards):
    return {c["key"]: c for c in cards}


def test_last_night_leads_with_its_own_usual():
    c = build(s=stats(sleep_total_hr=5.0))[0]
    assert c["key"] == "ready" and c["tone"] == "warn" and c["usual"] == 7.0 and len(c["spark"]) == 14 and c["spark"][-1] == 5.0
    assert "usual night" in c["why"]


def test_a_new_phone_with_no_data_gets_no_blank_cards():
    d = day(readiness={"verdict": "unknown", "headline": "", "advice": ""})
    assert all(c["title"] for c in build(d, [])) and "ready" not in by(build(d, []))


def test_a_changed_session_says_so():
    s = {"title": "Easy ride", "minutes": 40, "how": "Light.", "note": "Instead of: Hard ride. Move that to a day you feel fresher."}
    c = by(build(day(extras=[s])))["training"]
    assert "changed" in c["label"] and c["why"].startswith("Instead of: Hard ride") and c["do"] == ["Light"] and c["value"] == "40"


def test_a_rising_resting_heart_rate_is_raised():
    s = stats()
    for r in s[:7]:
        r["rhr"] = 55
    decks = [by(build(s=shift(s, i), now=NOW + timedelta(days=i))) for i in range(2)]
    assert [d["rhr"]["tone"] for d in decks if "rhr" in d] == ["warn"] and "rhr" not in by(build())  # every other day


def test_protein_is_compared_with_the_goal():
    fuel = {"protein_g": 162, "kcal": 2100, "label": "Easy day", "why": "Light."}
    ate = {"date": "2026-12-23", "calories_eaten": 1900, "protein_g": 100}
    c = by(build(day(fuel=fuel), food=[ate]))["ate"]
    assert c["tone"] == "warn" and "62 g more" in c["do"][0]
    assert "ate" not in by(build(day(fuel=fuel), food=[{**ate, "date": "2026-12-22"}]))


def full_day(i, verdict="go"):
    """Nothing going wrong and nothing changing: the hardest morning to say something new."""
    now = NOW + timedelta(days=i)
    race = {"name": "Lake 62", "days": 146 - i, "rating": {"rag": "amber", "weakest": "Run distance", "parts": [{"name": "Run distance", "text": "Longest is 5.8 km."}]}}
    hurt = {"id": "k", "name": "Left knee", "days": 9 + i, "pain": 2, "trend": "easing", "stage_label": "Build strength", "effect": "Running waits.", "readings": [{"pain": 3}, {"pain": 2}],
            "actions": [{"kind": "score", "title": "How's your left knee?", "why": "It was 2."}]}
    d = day(readiness={"verdict": verdict, "headline": "Good to go", "advice": "Do today's session as planned."}, extras=[{"title": "Easy ride", "minutes": 40, "how": "Light."}], next_race=race, injuries=[hurt],
            injury_trends=[{"key": "side", "fresh": False, "tone": "info", "title": "Mostly the left", "text": "3 of 4."}], weight={"kg": 90.1, "to_go_kg": 8.1, "rate_kg_week": -0.3, "status": "on_track", "note": "Steady."},
            basics=[{"label": "Steps", "have": "5,900", "goal": "8,000 a day", "pct": 74}, {"label": "Sleep", "have": "6 h 30", "goal": "7 h", "pct": 80}], fuel={"protein_g": 162, "kcal": 2100, "label": "Easy", "why": "Light."})
    acts = [{"activity_type": k, "date": (now.date() - timedelta(days=n)).isoformat(), "distance_m": 5000 + n, "duration_s": 3600} for n in range(1, 56, 4) for k in ("running", "road_biking")]
    return insights.build(now, {**d, "date": now.date().isoformat()}, shift(stats(), i), [{"date": (now.date() - timedelta(days=1)).isoformat(), "calories_eaten": 1900, "protein_g": 155}],
                          [{"label": "Screens off", "links": [{"good": True, "text": "slept longer", "days": 9, "note": ""}]}], [{"date": "2026-12-01", "text": "Coffee"}], acts)


def test_the_deck_is_never_yesterdays():
    decks = [full_day(i) for i in range(30)]
    assert all(5 <= len(d) <= insights.MOST and "training" in by(d) for d in decks)
    for a, b in zip(decks, decks[1:]):
        same = {(c["key"], c["title"]) for c in a} & {(c["key"], c["title"]) for c in b}
        assert {k for k, _ in same} == {"training"}  # which is about a different day's session
    seen = {k for d in decks for k in by(d) if not k.startswith("tip-")}
    assert {"ready", "race", "weight", "habit", "week", "fuel", "ate", "pattern", "grateful", "month", "longest", "sleep-week", "injury-k", "injury-side"} <= seen  # everyone gets a turn
    assert full_day(3) == full_day(3)


def test_what_cannot_wait_is_there_every_day():
    race = {"name": "Lake 62", "days": 5, "rating": {}}
    for i in range(6):
        now = NOW + timedelta(days=i)
        assert {"ready", "race"} <= set(by(build(day(next_race=race), shift(stats(sleep_total_hr=5.0), i), now=now)))


def test_every_card_says_what_why_and_how():
    decks = [full_day(i, v) for i in range(40) for v in ("go", "ease", "swap", "rest")] + [build(day(), shift(stats(rhr=60), i), now=NOW + timedelta(days=i)) for i in range(4)]
    for c in (c for d in decks for c in d):
        assert c["title"] and c["why"] and 1 <= len(c["do"]) <= 5 and all(x and not x.endswith(".") for x in c["do"]), c


# ── What to wear ──

def weather_hours(**over):
    base = {"temp": 7, "feels": 3, "mm": 0, "pct": 10, "gust": 20, "code": 3, "day": 1, "uv": 0}
    return [{"hour": h, **base, "day": int(8 <= h < 16), **over} for h in range(24)]


def cal(at, on="2026-12-24", kind="run", title="Easy run", **k):
    h, m = map(int, at.split(":"))
    return {"session": "", "kind": kind, "date": on, "at": h * 60 + m, "minutes": 30, "title": title, "ours": False, "sure": True, "work": False, "indoors": False, **k}


def with_run(on, now, starts=(), hours=None, **item):
    d = day()
    s = {"id": "app-1", "state": "suggested", "sport": "run", "title": "Easy run", "minutes": 30, "how": "Slow.", **item}
    next(x for x in d["week"]["days"] if x["date"] == on)["items"].append(s)
    return next((c for c in build_at(d, now, starts, hours) if c["key"].startswith("kit-")), None)


def build_at(d, now, starts, hours):
    return insights.build(now, d, stats(), [], [], [], (), {f"2026-12-{n}": hours or weather_hours() for n in range(21, 28)}, starts)


def test_kit_is_for_the_next_time_out():
    c = with_run("2026-12-24", NOW)
    assert c["label"] == "Kit for today" and c["title"] == "What to wear for your easy run" and (c["value"], c["unit"]) == ("3°", "feels like")
    assert "5:30 pm" in c["why"] and "thermometer will say 7°" in c["why"] and "Legs: tights" in c["do"] and any("reflective" in x for x in c["do"])
    assert "Your calendar has it at 12:15 pm" in (noon := with_run("2026-12-24", NOW, [cal("12:15", session="app-1")]))["why"] and not any("reflective" in x for x in noon["do"])
    c = with_run("2026-12-25", NOW)
    assert c["label"] == "Kit for tomorrow" and c["title"].startswith("Lay your kit out for tomorrow's easy run") and "10 am" in c["why"]  # Christmas Day is a day off
    assert with_run("2026-12-24", NOW.replace(hour=21)) is None and with_run("2026-12-24", NOW.replace(hour=13), [cal("12:15")]) is None
    assert with_run("2026-12-24", NOW, sport="ride", title="Easy ride", indoors=True) is None and with_run("2026-12-24", NOW, sport="strength", title="Core strength") is None


def test_no_forecast_means_no_guess():
    d = day()
    d["week"]["days"][3]["items"].append({"id": "a", "state": "suggested", "sport": "run", "title": "Easy run", "minutes": 30, "how": ""})
    assert not any(c["key"].startswith("kit-") for c in insights.build(NOW, d, stats(), [], [], []))


def test_what_to_wear():
    on = lambda sport, **k: wear.kit(sport, wear.during(weather_hours(**k), 600, 60))
    assert "Legs: shorts" in on("run", temp=20, feels=20, uv=5)["do"] and "Also: sun cream, water" in on("run", temp=20, feels=20, uv=5)["do"]
    assert any("winter jacket" in x for x in on("ride")["do"]) and any("overshoes" in x for x in on("ride")["do"])
    assert any("waterproof jacket" in x for x in on("ride", mm=1, pct=90, code=63)["do"]) and "Rain is likely" in on("ride", mm=1, pct=90, code=63)["why"]
    ice = on("ride", temp=-1, feels=-6)
    assert ice["risk"] and "indoors" in ice["do"][0]
    assert on("run", feels=None)["feels"] == 7 and wear.kit("run", []) is None
    assert [h["hour"] for h in wear.during(weather_hours(), 17 * 60 + 30, 45)] == [17, 18]


def test_running_warm_drops_a_layer_but_keeps_the_gloves():
    out = wear.during(weather_hours(feels=6), 600, 60)
    usual, warm, cold = (wear.kit("ride", out, r) for r in ("", "warm", "cold"))
    top = lambda k: next(x for x in k["do"] if x.startswith("Top"))
    hands = lambda k: next(x for x in k["do"] if x.startswith("Hands"))
    assert "windproof" in top(wear.kit("ride", wear.during(weather_hours(feels=7), 600, 60))) and "windproof" not in top(wear.kit("ride", wear.during(weather_hours(feels=7), 600, 60), "warm"))
    assert "winter jacket" in top(cold) and top(usual) != top(cold)
    assert hands(warm) == hands(usual) and usual["feels"] == warm["feels"] == 6 and "You run warm" in warm["why"]


def test_the_calendar_decides_the_time():
    eve, on = NOW.replace(hour=19), "2026-12-25"
    kit = lambda agenda, **k: with_run(on, eve, agenda, **{"sport": "ride", "title": "Easy ride", **k})
    ride = lambda at, **k: cal(at, on, "ride", **{"title": "Cycle", **k})
    # However it got there: theirs, vaguely named, or the app's own with another session behind it
    for e in (ride("07:15", sure=False), ride("07:15", ours=True, session="app-old"), ride("07:15", session="app-1")):
        assert "Your calendar has it at 7:15 am" in kit([e])["why"]
    assert "7:15 am" in kit([ride("06:00", sure=False), ride("07:15", session="app-1", ours=True)])["why"]
    assert "isn't in your calendar" in kit([])["why"] and "couldn't be checked" in kit(None)["why"]
    assert kit([ride("07:15", title="Zwift", indoors=True)]) is None
    assert kit([ride("07:15")])["key"] != kit([ride("09:15")])["key"]  # a new time is a new card


def test_the_temperature_is_for_that_time():
    hours = [{**h, "feels": -2 if h["hour"] < 9 else 12, "temp": -1 if h["hour"] < 9 else 12} for h in weather_hours()]
    at = lambda t: with_run("2026-12-25", NOW.replace(hour=19), [cal(t, "2026-12-25")], hours)["value"]
    assert (at("07:30"), at("13:00")) == ("-2°", "12°")


def test_the_ride_to_work_goes_by_the_calendar_too():
    d = lambda: {"state": "commute", "sport": "ride", "title": "Cycle to work and back", "minutes": None, "how": "", "id": None}
    to = lambda agenda: with_run("2026-12-25", NOW.replace(hour=19), agenda, **d())["why"]
    ride = lambda at, **k: cal(at, "2026-12-25", "ride", **{"title": "Cycle to work", "work": True, "sure": False, **k})
    assert "has it at 6:45 am" in to([ride("06:45"), ride("16:20", title="Cycle home")]) and "home around 4:20 pm" in to([ride("06:45"), ride("16:20")])
    assert "has it at 7 am" in to([ride("07:00", title="Cycle", work=False)]) and "assumes 8 am" in to([])


def test_calendar_rides_the_plan_does_not_know_about():
    eve, on = NOW.replace(hour=19), "2026-12-25"
    c = lambda *e: next((c for c in build_at(day(), eve, list(e), None) if c["key"].startswith("kit-")), None)
    assert "long ride" in c(cal("08:30", on, "ride", title="Long ride"))["title"]
    assert c(cal("08:30", on, "ride", title="Bike with Tom", sure=False)) is None  # not clearly theirs, and nothing planned
    moved = [cal("20:30", "2026-12-24", "run", session="app-1", ours=True)]
    assert "8:30 pm" in with_run("2026-12-25", eve, moved)["why"]  # tomorrow's run, moved to tonight
