import os
import sys
from datetime import date, timedelta

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "adk_cycling"))
import race_ready as rr  # noqa: E402

TODAY = date(2026, 12, 23)


def race(day, a, b, c, p="A", **k):
    return {"id": day, "name": day, "date": day, "priority": p, "run1_km": a, "bike_km": b, "run2_km": c, **k}


def act(kind, km, ago, mins=60):
    return {"activity_type": {"run": "running", "ride": "cycling"}[kind], "distance_m": km * 1000, "duration_s": mins * 60,
            "date": (TODAY - timedelta(days=ago)).isoformat()}


RACES = [race("2027-05-19", 1.5, 15.7, 3, "C"), race("2027-06-26", 4.5, 39, 6, "B"), race("2027-07-11", 0.1, 90, 21.1), race("2027-08-21", 0.1, 122, 0.1)]
ACTS = [act("run", 5, 10, 35), act("ride", 60, 5, 150)]
STATS = [{"date": (TODAY - timedelta(days=i)).isoformat(), "sleep_total_hr": 7.3, "rhr": 50} for i in range(35)]


def test_long_days_never_jump_more_than_ten_percent_and_arrive_in_time():
    rows = rr.build_up(ACTS, RACES, TODAY)
    for kind, start in (("run", 5), ("ride", 60)):
        best = start
        for w in rows:
            if w[kind] and not w["races"]:
                assert w[kind] <= best * 1.1 + 0.5
                best = max(best, w[kind])
    before = [w for w in rows if w["week"] < "2027-07-05"]
    assert max(w["run"] for w in before) >= 17.8
    assert max(w["ride"] or 0 for w in rows if w["week"] < "2027-08-16") >= 103
    assert rows[-1]["races"] == ["2027-08-21"]


def test_the_week_before_a_race_is_light():
    assert rr.week_kind(date(2027, 6, 14), RACES) == "taper"
    assert rr.week_kind(date(2027, 5, 10), RACES) != "taper"  # a C race doesn't count
    assert rr.week_kind(date(2027, 8, 2), RACES) == "build" and rr.week_kind(date(2027, 7, 12), RACES) == "recover"


def rag(r, acts=ACTS, stats=STATS, log=None, today=TODAY, races=None):
    return rr.rate(r, races or RACES, acts, stats, log or {}, today)


def test_rating_reflects_time_left():
    parts = {p["name"]: p["rag"] for p in rag(RACES[2])["parts"]}
    assert parts["Running"] == "amber" and parts["Riding"] == "green"
    soon = race("2027-01-31", 0, 90, 21.1)
    assert rag(soon, races=[soon])["rag"] == "red"
    regular = [act("run", 22, 3)] + [act("run", 8, i) for i in range(5, 28, 3)] + [act("ride", 95, 4)] + [act("ride", 40, i) for i in (9, 16, 23)]
    assert rag(soon, regular, races=[soon])["rag"] == "green"


def test_ride_only_race_ignores_running():
    assert [p["name"] for p in rag(RACES[3])["parts"]] == ["Riding", "Consistency", "Health"]


def test_health_pulls_a_rating_down_and_missing_data_does_not():
    r = race("2027-01-20", 0, 40, 0)
    acts = [act("ride", 60, i) for i in (2, 5, 9, 12, 16, 19, 23, 26)]
    assert rag(r, acts, races=[r])["rag"] == "green"
    assert rag(r, acts, [], races=[r])["rag"] == "green"
    pain = {TODAY.isoformat(): {"niggles": [{"area": "knee", "pain": 6}]}}
    out = rag(r, acts, log=pain, races=[r])
    assert out["rag"] == "amber" and out["weakest"] == "Health"


def test_suggestions_become_the_long_ones():
    s = [{"date": "2026-12-24", "kind": "ride", "title": "Easy ride", "minutes": 50, "how": ""},
         {"date": "2026-12-26", "kind": "run", "title": "Easy run", "minutes": 30, "how": ""}]
    long = rr.this_week(ACTS, RACES, TODAY)
    out = {x["kind"]: x for x in rr.stretch(s, long, TODAY, set())}
    assert out["run"]["title"].startswith("Long run, 5") and out["ride"]["date"] == "2026-12-27"
    assert s[0]["title"] == "Easy ride"
    full = rr.stretch(s, long, TODAY, {"2026-12-27"})
    assert next(x for x in full if x["kind"] == "ride")["title"] == "Easy ride"


def test_day_plan_fits_the_event():
    long, ride, short = (rr.day_plan(RACES[i], None, 90) for i in (2, 3, 0))
    assert [p["leg"] for p in long["pacing"]] == ["Bike", "Run"] and not ride["tips"]
    assert [g["group"] for g in ride["kit"]] == ["Bike", "Everything else"]
    assert len(short["fuel"]) <= 3 and any("60 to 90 g" in f for f in long["fuel"])
    timed = rr.day_plan({**RACES[2], "start": "07:30"}, None, 90)
    assert timed["timeline"][1]["when"] == "04:30" and short["timeline"][1]["when"] == "3 h before"


def test_a_lone_run_goes_after_the_bike(monkeypatch):
    import season_store
    stored = {"races": [race("2027-07-11", 21.1, 90, 0.1), race("2027-05-19", 1.5, 15.7, 3), race("2027-08-21", 0.1, 122, 0.1)]}
    monkeypatch.setattr(season_store, "_load", lambda: stored)
    legs = [rr.du.race_legs(r) for r in season_store.load()["races"]]
    assert legs == [["bike", "run2"], ["run1", "bike", "run2"], ["bike"]]
    assert stored["races"][0]["run1_km"] == 21.1
