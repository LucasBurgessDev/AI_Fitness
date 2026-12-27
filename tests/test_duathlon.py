import os
import sys
from datetime import date, timedelta

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "adk_cycling"))
import duathlon as du  # noqa: E402

TODAY = date(2027, 3, 10)  # a Wednesday
WINDOW = du.season_window(TODAY)


def act(kind, day, start="08:00", km=5.0, mins=30.0, **kw):
    return {"activity_id": f"{kind}{day}{start}", "activity_type": kind, "date": day.isoformat(),
            "start_time_local": f"{day.isoformat()} {start}:00", "distance_m": km * 1000,
            "duration_s": mins * 60, "calories": mins * 10, "title": kind, **kw}


def race(day, priority="A", **kw):
    return {"id": "r", "name": "R", "date": day.isoformat(), "priority": priority,
            "run1_km": 5, "bike_km": 20, "run2_km": 2.5, **kw}


def stat(day, **kw):
    return {"date": day.isoformat(), "sleep_score": 80, "hrv_avg": 50, "rhr": 50, "body_battery_high": 80,
            "cals_total": 2600, "cals_active": 600, **kw}


def stats(**latest):
    return [stat(TODAY, **latest)] + [stat(TODAY - timedelta(days=i)) for i in range(1, 25)]


def test_season_rolls_to_next_year():
    assert du.season_window(date(2026, 12, 22)) == (date(2027, 5, 1), date(2027, 8, 31))


def test_phases_count_back_from_first_race():
    r = [race(date(2027, 5, 9))]
    phase = lambda d: du.phase_for(d, r, WINDOW)
    assert phase(date(2027, 1, 10)) == "foundation"
    assert phase(date(2027, 3, 10)) == "build"
    assert phase(date(2027, 4, 15)) == "sharpen"
    assert phase(date(2027, 5, 5)) == phase(date(2027, 5, 9)) == "taper"
    assert phase(date(2027, 5, 11)) == "recover"
    assert phase(date(2027, 6, 1)) == "race_season"
    assert phase(date(2027, 9, 5)) == "off"


def test_only_c_races_skip_the_taper():
    first = race(date(2027, 5, 9))
    d = date(2027, 6, 18)
    assert du.phase_for(d, [first, race(date(2027, 6, 20), "C")], WINDOW) == "race_season"
    assert du.phase_for(d, [first, race(date(2027, 6, 20), "B")], WINDOW) == "taper"


def test_timeline_is_contiguous():
    t = du.timeline(TODAY, [race(date(2027, 5, 9))], WINDOW)
    assert t[0]["start"] == TODAY.isoformat() and t[-1]["end"] == "2027-08-31"
    assert sum(b["days"] for b in t) == (date(2027, 8, 31) - TODAY).days + 1


def test_watch_and_bike_computer_copies_collapse():
    a = act("road_biking", TODAY, "08:00", km=30, mins=70)
    b = act("cycling", TODAY, "08:01", km=29.7, mins=69)
    later = act("road_biking", TODAY, "18:00", km=10, mins=30)
    assert du.drop_double_recordings([a, b, later]) == [a, later]


def test_brick_needs_a_short_gap():
    ride = act("road_biking", TODAY, "08:00", km=20, mins=50)
    assert len(du.find_bricks([ride, act("running", TODAY, "08:55", km=3, mins=18)])) == 1
    assert du.find_bricks([ride, act("running", TODAY, "18:00")]) == []


def test_race_stitched_from_separate_recordings():
    legs = [act("running", TODAY, "09:00", mins=25), act("road_biking", TODAY, "09:27", km=20, mins=40),
            act("running", TODAY, "10:08", km=2.5, mins=14)]
    r = du.stitch_race(legs)
    assert (r["t1_s"], r["t2_s"], r["total_s"]) == (120, 60, 82 * 60)
    assert du.stitch_race(legs[:2]) is None


def test_estimate_adds_up_and_needs_both_sports():
    e = du.estimate(race(TODAY), {"km": 5, "secs": 1500, "source": "x"}, {"kmh": 30, "source": "y"})
    assert abs(sum(e[k] for k in ("run1_s", "t1_s", "bike_s", "t2_s", "run2_s")) - e["total_s"]) <= 2
    assert e["bike_s"] == 2400 and e["low_s"] < e["total_s"] < e["high_s"]
    assert du.estimate(race(TODAY), None, {"kmh": 30, "source": "y"}) is None


def test_indoor_speed_ignored():
    assert du.bike_reference([act("virtual_ride", TODAY, km=40, mins=60)]) is None


def test_readiness_good_bad_and_unknown():
    assert du.readiness(stats(), {"legs": 4}, {}, TODAY)["verdict"] == "go"
    assert du.readiness(stats(sleep_score=40, hrv_avg=35, rhr=60, body_battery_high=30), None, {}, TODAY)["verdict"] == "rest"
    assert du.readiness([], None, {}, TODAY)["verdict"] == "unknown"


def test_yesterdays_sleep_is_not_todays():
    r = du.readiness(stats()[1:], None, {}, TODAY)
    assert not r["synced_today"] and r["signals"] == []


def test_pain_and_illness_override_the_watch():
    pain = lambda area, p: {"legs": 5, "niggles": [{"area": area, "pain": p}]}
    assert du.readiness(stats(), pain("calf", 4), {}, TODAY)["verdict"] == "swap"
    assert du.readiness(stats(), pain("calf", 3), {}, TODAY)["can_run"] is True
    assert du.readiness(stats(), pain("neck", 4), {}, TODAY)["verdict"] == "go"
    assert du.readiness(stats(), pain("knee", 7), {}, TODAY)["verdict"] == "rest"
    assert du.readiness(stats(), {"legs": 5, "ill": True}, {}, TODAY)["verdict"] == "rest"


def test_recurring_pain_is_flagged():
    entry = {"legs": 4, "niggles": [{"area": "shin", "pain": 2}]}
    log = {(TODAY - timedelta(days=i)).isoformat(): entry for i in (0, 2, 4)}
    assert "physio" in du.readiness(stats(), entry, log, TODAY)["advice"]


def session(day, kind="long_run", discipline="running", mins=60):
    return {"date": day.isoformat(), "session_type": kind, "discipline": discipline, "status": "pending",
            "title": kind, "target_duration_min": mins}


def test_cycling_intervals_are_not_a_run():
    assert du.session_sport(session(TODAY, "intervals", "cycling")) == "ride"


def test_week_fills_the_sport_garmin_leaves_out():
    monday = TODAY - timedelta(days=2)
    plan = [session(monday + timedelta(days=i), k) for i, k in ((0, "easy_run"), (2, "tempo_run"), (5, "long_run"))]
    w = du.fill_week(monday, "foundation", plan, [], [])
    kinds = [s["kind"] for s in w["suggestions"]]
    assert kinds.count("ride") == 2 and "run" not in kinds
    used = {s["date"] for s in w["suggestions"] if s["kind"] != "strength"} | {s["date"] for s in plan}
    assert len(used) <= 6


def test_brick_attaches_to_planned_ride_and_sore_legs_stop_runs():
    monday = TODAY - timedelta(days=2)
    plan = [session(monday + timedelta(days=5), "long_endurance", "cycling", 90)]
    w = du.fill_week(monday, "build", plan, [], [])
    assert next(s for s in w["suggestions"] if s["kind"] == "brick")["title"] == "Run off the bike"
    w = du.fill_week(monday, "build", plan, [], [], can_run=False)
    assert not {"run", "brick"} & {s["kind"] for s in w["suggestions"]}


def test_runs_build_up_gradually_and_never_back_to_back():
    monday = TODAY - timedelta(days=2)
    once_a_week = [act("running", monday - timedelta(days=7 * i - 1)) for i in range(1, 5)]
    three_a_week = [act("running", monday - timedelta(days=7 * i - o)) for i in range(1, 5) for o in (0, 2, 4)]
    for history, today, most in ((once_a_week, monday, 2), (three_a_week, monday, 3), (three_a_week, monday + timedelta(days=4), 2)):
        w = du.fill_week(today, "foundation", [], history, [])
        days = [date.fromisoformat(s["date"]) for s in w["suggestions"] if s["kind"] == "run"]
        assert 1 <= len(days) <= most
        assert all((b - a).days >= 2 for a, b in zip(days, days[1:]))


def test_strength_does_not_make_a_big_day_and_real_calories_win():
    done = [{"session_type": "done", "kind": "ride", "minutes": 62, "kcal": 600},
            {"kind": "strength", "minutes": 20}]
    assert du.day_type(TODAY, done, []) == "easy"
    assert du.fuel_target("easy", 90, stats(), [], done, "build", TODAY)["session_kcal"] == 700


def test_todays_list_agrees_with_the_verdict():
    plan = [session(TODAY), session(TODAY, "cross_train", "strength", 20)]
    adapt = lambda verdict, can_run: du.adapt_sessions(plan, {"verdict": verdict, "can_run": can_run, "tired": verdict == "rest", "strength_avoid": [] if can_run else ["strength"]})
    assert adapt("go", True) == plan
    assert adapt("rest", False) == []
    swapped = adapt("swap", False)
    assert swapped[0]["kind"] == "ride" and swapped[1]["title"] == "Core strength" and len(swapped) == 2 and plan[0]["title"] == "long_run"
    eased = adapt("ease", True)[0]
    assert eased["title"] == "Easy run" and eased["target_duration_min"] == 30
    done = [{**plan[0], "status": "completed"}]
    assert du.adapt_sessions(done, {"verdict": "rest", "can_run": False}) == done


def test_nothing_suggested_on_race_day():
    r = [race(TODAY + timedelta(days=2))]
    assert r[0]["date"] not in {s["date"] for s in du.fill_week(TODAY, "taper", [], [], r)["suggestions"]}


def test_run_guard_flags_a_jump():
    base = [act("running", TODAY - timedelta(days=7 * i), km=15) for i in range(1, 5)]
    assert du.run_guard(base + [act("running", TODAY, km=15)], TODAY)["status"] == "ok"
    g = du.run_guard(base + [act("running", TODAY, km=25)], TODAY)
    assert g["status"] == "high" and g["next_long_run_cap_km"] == 27.5
    assert du.run_guard([], TODAY)["status"] == "starting"


def test_fuel_deficit_shrinks_as_training_gets_harder():
    fuel = lambda kind, ph, s=(), w=None: du.fuel_target(kind, 90, stats(), [], list(s), ph, TODAY, w)
    assert fuel("easy", "foundation")["kcal"] == 2100
    assert fuel("easy", "foundation")["kcal"] < fuel("easy", "build")["kcal"] < fuel("easy", "race_season")["kcal"]
    assert fuel("hard", "build")["deficit_kcal"] == fuel("rest", "taper")["deficit_kcal"] == fuel("eve", "foundation")["deficit_kcal"] == 0
    assert fuel("rest", "foundation", w={"status": "too_fast"})["deficit_kcal"] == 0
    assert fuel("rest", "foundation", w={"status": "reached"})["deficit_kcal"] == 0
    assert fuel("hard", "build", [session(TODAY, mins=60)])["session_kcal"] == 660
    assert du.fuel_target("rest", 90, stats()[:3], [], [], "build", TODAY) is None


def weights(now, before):
    return [stat(TODAY - timedelta(days=d), weight_lbs=kg * 2.20462) for kg, ds in ((now, (0, 3)), (before, (22, 26))) for d in ds]


def test_weight_trend():
    status = lambda now, before: du.weight_path(weights(now, before), 82, TODAY)["status"]
    assert (status(88.8, 90), status(86, 90), status(90, 90), status(91, 90), status(82, 83)) == (
        "on_track", "too_fast", "flat", "up", "reached")
    w = du.weight_path(weights(88.8, 90), 82, TODAY)
    assert w["rate_kg_week"] == -0.4 and w["goal_date"] == (TODAY + timedelta(weeks=17)).isoformat()
    assert du.weight_path([], 82, TODAY) is None


def test_unlogged_habits_are_not_failures():
    b = {x["label"]: x for x in du.health_basics(stats(), [], [], [], 90, TODAY)}
    assert b["Protein"]["pct"] is None and b["Alcohol-free days"]["have"] == "not logged"


def test_fuel_never_below_resting():
    sedentary = [stat(TODAY - timedelta(days=i), cals_active=100) for i in range(1, 10)]
    assert du.fuel_target("rest", 85, sedentary, [], [], "build", TODAY)["kcal"] == 2500


def test_day_type():
    assert du.day_type(TODAY, [], []) == "rest"
    assert du.day_type(TODAY, [session(TODAY, "easy_run", mins=30)], []) == "easy"
    assert du.day_type(TODAY, [session(TODAY)], []) == "hard"
    assert du.day_type(TODAY, [], [race(TODAY + timedelta(days=1))]) == "eve"


def test_week_days_lists_each_session_once():
    today = date(2027, 3, 3)  # a Wednesday
    plan = [
        {"id": "a", "date": "2027-03-02", "session_type": "easy_run", "discipline": "running", "title": "Easy run",
         "status": "completed", "target_duration_min": 30, "description": "Chatty pace."},
        {"id": "b", "date": "2027-03-01", "session_type": "easy_run", "discipline": "running", "title": "Skipped run",
         "status": "missed", "target_duration_min": 30, "description": ""},
        {"id": "c", "date": "2027-03-05", "session_type": "long_run", "discipline": "running", "title": "Long run",
         "status": "pending", "target_duration_min": 60, "description": ""},
        {"id": "d", "date": "2027-03-06", "session_type": "rest", "discipline": "running", "title": "Rest", "status": "pending"},
    ]
    acts = [{"activity_id": "1", "activity_type": "running", "date": "2027-03-02", "title": "Morning Run",
             "distance_m": 5000, "duration_s": 1800}]
    ride = {"date": "2027-03-03", "kind": "ride", "title": "Easy ride", "minutes": 45, "how": "Spin."}
    days = du.week_days(today, plan, acts, [ride], [ride])
    assert [d["date"] for d in days][::6] == ["2027-03-01", "2027-03-07"]
    assert [[(i["state"], i["title"]) for i in d["items"]] for d in days] == [
        [("missed", "Skipped run")], [("done", "Morning Run")], [("suggested", "Easy ride")], [],
        [("planned", "Long run")], [], []]


def test_week_days_shows_todays_adjusted_list_not_the_original():
    today = date(2027, 3, 3)
    plan = [{"id": "a", "date": "2027-03-03", "session_type": "tempo_run", "discipline": "running", "title": "Tempo",
             "status": "pending", "target_duration_min": 40, "description": ""}]
    days = du.week_days(today, plan, [], [], [])  # verdict was rest, so today's list is empty
    assert days[2]["items"] == []


def test_one_terrible_night_is_not_averaged_away():
    # 4 December 2026: 1.6 h of sleep, normal resting heart rate and 7-day HRV.
    r = du.readiness(stats(sleep_score=18, sleep_total_hr=1.63, body_battery_high=20), None, {}, TODAY)
    assert r["verdict"] == "rest" and r["advice"].startswith("You only slept 1 h 38 min and your Body Battery only charged to 20.")
    assert du.readiness(stats(sleep_score=63, sleep_total_hr=5.13, body_battery_high=55), None, {}, TODAY)["verdict"] == "ease"


def test_last_nights_hrv_beats_the_weekly_average():
    names = lambda r: {s["name"]: s for s in r["signals"]}
    week = names(du.readiness(stats(), None, {}, TODAY))
    assert week["HRV, last 7 days"]["weight"] == 10 and "HRV" not in week
    r = du.readiness(stats(hrv_last_night=38), None, {}, TODAY)
    assert names(r)["HRV"]["value"] == "-24% vs usual" and "HRV is 24% below usual" in r["because"]


def test_body_battery_ignored_until_the_night_has_synced():
    r = du.readiness(stats(sleep_score=None, body_battery_high=20), None, {}, TODAY)
    assert "Body Battery" not in [s["name"] for s in r["signals"]] and r["verdict"] == "go"


def test_body_facts_compare_with_usual():
    f = {x["label"]: x for x in du.body_facts(stats(sleep_total_hr=5.0, body_battery=40, rhr=57), TODAY)}
    assert f["Sleep"]["level"] == "bad" and f["Resting"] == {"label": "Resting", "value": "57 bpm", "note": "usual 50", "level": "bad"}
    assert f["Battery"]["note"] == "from 80" and du.body_facts(stats()[1:], TODAY) == []
