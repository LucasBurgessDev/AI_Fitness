import os
import random
import sys
from datetime import date, timedelta

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "adk_cycling"))
import duathlon as du  # noqa: E402
import patterns  # noqa: E402
import review  # noqa: E402

MON = date(2027, 3, 8)
iso = lambda n: (MON + timedelta(days=n)).isoformat()


def data(sleep=7.4, food_days=6, run_days=(0, 2, 4), strength=True, eaten=2200, drinks=0):
    acts = [{"date": iso(d), "activity_type": "running", "duration_s": 2400, "distance_m": 6000} for w in range(5) for d in (x - 7 * w for x in run_days)]
    if strength:
        acts += [{"date": iso(1 - 7 * w), "activity_type": "strength_training", "duration_s": 1500} for w in range(5)]
    days = range(-28, 7)
    return dict(acts=acts, stats=[{"date": iso(d), "sleep_total_hr": sleep, "steps": 9000, "weight_lbs": 198, "cals_total": 2700} for d in days],
                food=[{"date": iso(d), "calories_eaten": eaten} for d in days if d % 7 < food_days],
                mornings=[{"date": iso(d), "mood_score": 4} for d in days],
                evenings=[{"date": iso(d), "mood_score": 4, "alcohol_drinks": drinks} for d in days])


def go(**k):
    return review.build(MON, date(2027, 3, 16), 82, **data(**k))


def test_which_week():
    assert review.week_of(date(2027, 3, 14)) == MON            # Sunday reviews itself
    assert review.week_of(date(2027, 3, 15)) == MON            # Monday looks back
    assert review.week_of(date(2027, 3, 13)) == MON - timedelta(days=7)


def test_one_change_in_order_of_importance():
    assert go(sleep=5.8, food_days=2)["change"]["key"] == "sleep"
    assert go(food_days=2)["change"]["key"] == "food"
    assert go(run_days=(0,), strength=False)["change"]["key"] == "move"
    assert go(eaten=2700)["change"]["key"] == "gap"
    assert go(strength=False)["change"]["key"] == "strength"
    assert go(drinks=2)["change"]["key"] == "drinks"
    assert go()["change"]["key"] == "same"


def test_last_change_is_checked_against_the_data():
    d = data(food_days=2)
    d["food"] += [{"date": iso(n), "calories_eaten": 2200} for n in (3, 4, 5)]
    last = review.build(MON, date(2027, 3, 16), 82, **d)["last_change"]
    assert last == {"title": "Log food on 5 days", "result": "You logged 5.", "met": True}


def test_empty_history_does_not_break():
    r = review.build(MON, MON, 82, acts=[], stats=[], food=[], mornings=[], evenings=[])
    assert r["slipped"][0] == "There was no training this week." and review.notification(r)[2] == "/review"


def nights(effect):
    rng, start = random.Random(3), date(2026, 9, 1)
    days = [start + timedelta(days=i) for i in range(120)]
    ev = [{"date": d.isoformat(), "alcohol_drinks": i % 3 == 0 and 2 or 0, "worked_late": None, "chocolate": "None"} for i, d in enumerate(days)]
    st = [{"date": (d + timedelta(days=1)).isoformat(), "sleep_total_hr": 7 + rng.gauss(0, .5), "body_battery_high": 80 + rng.gauss(0, 6),
           "rhr": 50 + rng.gauss(0, 1.5) + (effect if i % 3 == 0 else 0)} for i, d in enumerate(days)]
    return {h["key"]: h for h in patterns.find(ev, st, [], [])["habits"]}


def test_a_real_link_is_found_and_noise_is_not():
    hit = nights(4)["drinks"]
    assert hit["state"] == "link" and [x["text"] for x in hit["links"]] == ["resting heart rate 4 bpm higher"]
    assert nights(0)["drinks"]["state"] == "none"
    assert nights(0)["late"]["state"] == "waiting" and nights(0)["late"]["need"] == 10


def test_race_formats():
    run, bike = {"km": 10, "secs": 3400, "source": "a"}, {"kmh": 28, "source": "b"}
    ride_only = {"run1_km": 0.1, "bike_km": 122, "run2_km": 0.1, "date": iso(0)}
    assert du.race_legs(ride_only) == ["bike"]
    e = du.estimate(ride_only, None, bike)
    assert e["run1_s"] == e["t1_s"] == e["run2_s"] == 0 and e["basis"] == "b"
    assert [g["label"] for g in du.race_gates(ride_only, [], MON)] == ["Ride the distance", "Weeks active in the last 4"]
    bike_run = du.estimate({"run1_km": 0, "bike_km": 90, "run2_km": 21.1}, run, bike)
    assert bike_run["t1_s"] == 0 and bike_run["t2_s"] > 0 and bike_run["run1_pace_s"] is None


def test_stages_count_back_from_the_race_that_matters():
    c, b = ({"date": d, "priority": p, "run1_km": 5, "bike_km": 20, "run2_km": 2} for d, p in (("2027-05-19", "C"), ("2027-06-26", "B")))
    w = du.season_window(MON)
    assert du.phase_for(date(2027, 5, 12), [c, b], w) == "build"
    assert du.phase_for(date(2027, 5, 12), [c], w) == "taper"


def test_results_for_other_formats():
    ride = {"activity_type": "cycling", "start_time_local": "2027-07-11 08:00:00", "duration_s": 10800, "date": "2027-07-11"}
    run = {"activity_type": "running", "start_time_local": "2027-07-11 11:02:00", "duration_s": 7200, "date": "2027-07-11"}
    warm_up = {**ride, "start_time_local": "2027-07-11 07:00:00", "duration_s": 900}
    r = du.stitch_race([ride, run], ["bike", "run2"])
    assert (r["t1_s"], r["t2_s"], r["total_s"]) == (0, 120, 18120)
    assert du.stitch_race([warm_up, ride], ["bike"])["total_s"] == 10800
    assert du.stitch_race([ride, run]) is None
