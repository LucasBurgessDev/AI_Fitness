import os
import sys
from datetime import datetime, timedelta

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "adk_cycling"))
from next_up import bedtime, clock, evening_starts, next_up  # noqa: E402

DAY = datetime(2027, 3, 10)
ISO = DAY.date().isoformat()
RUN = {"title": "Easy run", "description": "Easy.", "target_duration_min": 35, "note": "", "status": "pending", "sport": "run"}


def go(at, sessions=(), extras=(), done=(), acts=(), verdict="go", body=True, race=None, weighed=2, steps=5000,
       synced=True, skin=0, reminder="21:00", tomorrow=(), because="", watch=None, wake="06:30", **log):
    h, m = map(int, at.split(":"))
    day = {"readiness": {"verdict": verdict, "headline": "Recovery day", "advice": "Walk.", "because": because}, "sessions": list(sessions),
           "extras": list(extras), "done": list(done), "fuel": {"kcal": 2300}, "body": {"legs": 4} if body else None,
           "next_race": race, "week": {"days": [{"date": (DAY + timedelta(days=1)).date().isoformat(), "items": list(tomorrow)}]}}
    stats = [{"date": ISO, "steps": steps, "step_goal": 7390, **(watch or {})}] if synced else []
    if weighed is not None:
        stats.append({"date": (DAY - timedelta(days=weighed)).date().isoformat(), "weight_lbs": 198})
    log = {"morning": True, "evening": False, "food_today": False, "food_yesterday": True, **log}
    return next_up(DAY.replace(hour=h, minute=m), day, log, stats, list(acts), reminder, skin, wake)


def keys(*a, **k):
    return [t["key"] for t in go(*a, **k)["tasks"]]


RACE = {"name": "Sprint", "days": 100}


def test_morning_order():
    assert keys("06:40", sessions=[RUN], morning=False, body=False, weighed=9, food_yesterday=False, race=RACE) == [
        "morning", "weigh", "session-0", "food-yesterday"]
    assert keys("08:00", body=False, race=RACE) == ["legs"]


def test_morning_things_expire():
    assert keys("14:00", morning=False, body=False, weighed=30, food_yesterday=False, race=RACE) == []


def test_session_until_evening_then_dropped():
    assert keys("18:00", sessions=[RUN], race=RACE, steps=8000) == ["session-0"]
    assert keys("20:00", sessions=[RUN], race=RACE, steps=8000) == ["evening"]
    assert keys("11:00", sessions=[{**RUN, "status": "completed"}], race=RACE) == []


def test_refuel_only_just_after_real_training():
    act = {"activity_type": "running", "date": ISO, "start_time_local": f"{ISO} 12:00:00", "duration_s": 2400}
    assert keys("13:30", acts=[act], race=RACE) == ["refuel"]
    assert keys("15:00", acts=[act], race=RACE) == []
    assert keys("13:30", acts=[{**act, "activity_type": "walking"}], race=RACE) == []


def test_evening_covers_food_in_one_go():
    r = go("21:00", race=RACE, steps=8000)
    assert [t["key"] for t in r["tasks"]] == ["evening"] and any("what you ate" in x for x in r["tasks"][0]["do"])
    assert keys("21:00", evening=True, race=RACE, steps=8000) == ["food"]


def test_all_done_looks_to_tomorrow():
    r = go("22:00", evening=True, food_today=True, race=RACE, steps=8000, tomorrow=[{"title": "Long run"}])
    assert r["tasks"] == [] and any("long run" in x for x in r["clear"]["do"])
    assert r["done"] == ["Morning check-in", "Food", "Evening check-in", "8,000 steps"]


def test_after_midnight_says_sleep():
    r = go("00:30", morning=False)
    assert r["tasks"] == [] and r["clear"]["title"] == "Get some sleep"


def test_rest_beats_steps_and_never_nags():
    assert keys("16:30", verdict="rest", race=RACE) == ["rest"]


def test_race_day_comes_first():
    assert keys("07:00", race={"name": "Sprint", "days": 0}, morning=False, sessions=[RUN])[0] == "race"
    assert keys("17:30", race={"name": "Sprint", "days": 1}, sessions=[RUN], steps=8000)[0] == "race-eve"


def test_quiet_nudges_come_last():
    assert keys("11:00", synced=False, skin=2) == ["sync", "skin", "first-race"]
    assert keys("17:00", race=RACE) == ["steps"]


def test_minutes_are_not_repeated():
    assert go("12:00", extras=[{"title": "Strength, 20 min", "minutes": 20, "how": ""}])["tasks"][0]["title"] == "Strength, 20 min"


def test_steps_stop_at_evening():
    assert keys("20:30", evening=True, food_today=True, race=RACE) == []


def test_reasons_come_from_the_data():
    r = go("08:00", morning=False, because="You only slept 4 h.", race=RACE)["tasks"][0]
    assert r["why"].startswith("You only slept 4 h. Now add")
    assert go("10:00", sessions=[RUN], because="You slept 7 h.", race=RACE)["tasks"][0]["why"] == "You slept 7 h. Easy running builds endurance and tougher legs without wearing you out."
    assert "down to 18" in go("17:30", sessions=[RUN], watch={"body_battery": 18}, race=RACE)["tasks"][0]["why"]


def test_nap_and_stress():
    assert keys("13:00", watch={"sleep_total_hr": 4.6}, race=RACE) == ["nap"]
    assert keys("16:00", watch={"sleep_total_hr": 4.6}, steps=8000, race=RACE) == []


def test_bedtime():
    assert bedtime(21, "06:30", [7.4, 7, 7]) == "Lights out by 11 pm gives you 7 h 30 min before your 6:30 am check-in."
    assert bedtime(21, "06:30", [5, 6, 6]).startswith("You've averaged 5 h 40 min over the last 3 nights. Lights out by 10:30 pm")
    assert "Bed now still gives you about 6 h" in bedtime(0.5, "06:30", [])
    assert "seven hours" in bedtime(21, None, [])


def test_evening_follows_the_reminder():
    assert evening_starts("21:30") == 20.5 and clock(20.5) == "8:30 pm" and evening_starts(None) == 20
    assert go("12:00")["later"] == {"title": "Evening check-in", "when": "from 8 pm"}


def test_every_card_says_what_why_and_how():
    act = {"activity_type": "running", "date": ISO, "start_time_local": f"{ISO} 12:00:00", "duration_s": 2400}
    hurt = [{"id": "k", "actions": [{"kind": k, "title": "Knee", "why": "Because."}]} for k in ("score", "stage", "check", "todo", "physio")]
    seen = set()
    for hour in range(4, 24):
        for verdict in ("go", "ease", "swap", "rest"):
            for days in (None, 0, 1, 30):
                for filled in (True, False):
                    now = DAY.replace(hour=hour) + timedelta(days=4 if filled else 0)  # Sunday brings the weekly ones
                    day = {"readiness": {"verdict": verdict, "headline": "Today", "advice": "You slept 5 h. Walk.", "because": "You slept 5 h."}, "sessions": [RUN], "extras": [], "done": [],
                           "fuel": {"kcal": 2300}, "body": None, "next_race": {"name": "Sprint", "days": days} if days is not None else None, "week": {"days": []}, "week_planned": False, "injuries": hurt}
                    log = {"morning": filled, "evening": filled, "food_today": False, "food_yesterday": False}
                    stats = [{"date": now.date().isoformat(), "steps": 5000, "step_goal": 7390, "body_battery": 20, "sleep_total_hr": 5, "avg_stress": 60}] if hour % 2 else []
                    stats += [{"date": (now.date() - timedelta(days=i)).isoformat(), "avg_stress": 30} for i in range(1, 9)]
                    for t in next_up(now, day, log, stats, [act], "21:00", 1, "06:30")["tasks"]:
                        seen.add(t["key"].split("-k")[0])
                        assert t["title"] and t["why"] and 1 <= len(t["do"]) <= 5 and all(x and not x.endswith(".") for x in t["do"]), t
    assert len(seen) >= 22, seen


def test_a_flat_battery_changes_what_to_do():
    assert go("17:30", sessions=[RUN], watch={"body_battery": 18}, verdict="ease", race=RACE)["tasks"][0]["do"] == ["Keep it gentle, or move it to tomorrow", "Easy"]
