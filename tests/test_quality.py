import os
import sys
from datetime import date, timedelta

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "adk_cycling"))
import arrange  # noqa: E402
import duathlon as du  # noqa: E402
import quality as q  # noqa: E402

MON = date(2027, 1, 11)
RACES = [{"id": "a", "name": "Race", "date": "2027-06-26", "priority": "B", "run1_km": 4.5, "bike_km": 39, "run2_km": 6}]
LIFE = {"commute_days": [0, 1], "days": {}, "set": {}}


def act(day, kind="road_biking", minutes=60, hard=0, n=0, km=20):
    return {"activity_id": f"{day}-{kind}-{n}", "date": day.isoformat(), "activity_type": kind, "title": "x", "duration_s": minutes * 60, "distance_m": km * 1000,
            "start_time_local": f"{day} 12:00:00", "hr_zone_4_secs": hard * 60, "avg_hr": 140, "calories": 500}


def rides(weeks, monday=MON):
    return [act(monday - timedelta(days=7 * w - 2)) for w in range(1, weeks + 1)]


def runs(weeks, monday=MON):
    return [act(monday - timedelta(days=7 * w - d), "running", 30, km=4) for w in range(1, weeks + 1) for d in (1, 4)]


def week(today=MON, acts=None, life=LIFE, plan=(), can_run=True):
    return arrange.build(today, list(plan), acts if acts is not None else rides(1), RACES, can_run, life)[0]


def hard(w):
    return [s for s in w["suggestions"] if s.get("work")]


def test_a_commuting_week_gets_one_hard_ride_and_keeps_a_rest_day():
    w = week()
    (h,) = hard(w)
    assert h["kind"] == "ride" and h["title"] == "Hard ride, 3 × 10 min"
    day = date.fromisoformat(h["date"])
    long = [s for s in w["suggestions"] if s["title"].startswith("Long ")]
    assert long
    assert day.weekday() not in (0, 1) and all(abs((date.fromisoformat(s["date"]) - day).days) > 1 for s in long)
    assert len({s["date"] for s in w["suggestions"]} | {MON.isoformat(), (MON + timedelta(days=1)).isoformat()}) < 7


def test_doing_a_session_does_not_reshuffle_the_rest():
    first = week()
    (h,) = hard(first)
    done = rides(1) + [act(date.fromisoformat(h["date"]), hard=30, km=15)]
    after = week(date.fromisoformat(h["date"]) + timedelta(days=1), done)
    long = lambda w: [s["date"] for s in w["suggestions"] if s["title"].startswith("Long ride")]
    assert long(first) == long(after) and not [s for s in hard(after) if s["kind"] == "ride"]


def test_finishing_things_in_order_never_moves_what_is_left():
    acts, first = rides(1), week()
    where = {s["title"]: s["date"] for s in first["suggestions"] if s["kind"] != "strength"}
    for i in range(7):
        today = MON + timedelta(days=i)
        now = {s["title"]: s["date"] for s in week(today, acts)["suggestions"] if s["kind"] != "strength"}
        assert all(where[t] == d for t, d in now.items() if t in where), (today, where, now)
        for s in first["suggestions"]:
            if s["date"] == today.isoformat() and s["kind"] != "strength":
                acts = acts + [act(today, "running" if s["kind"] == "run" else "road_biking", s["minutes"], 30 if s.get("work") else 0, km=4 if s["kind"] == "run" else 22 if "Long" in s["title"] else 15)]


def test_none_when_garmin_has_a_plan_or_the_week_is_easy():
    plan = [{"id": "g", "date": (MON + timedelta(days=2)).isoformat(), "session_type": "intervals", "discipline": "cycling", "title": "Intervals", "status": "pending", "target_duration_min": 60}]
    assert not hard(week(plan=plan))
    import race_ready
    easy = next(MON + timedelta(days=7 * i) for i in range(4) if race_ready.week_kind(MON + timedelta(days=7 * i), RACES) == "easy")
    assert not hard(week(easy, rides(3, easy)))


def test_a_hard_ride_already_done_is_enough():
    thursday = MON + timedelta(days=3)
    done = rides(1) + [act(MON + timedelta(days=2), hard=35)]
    assert not [s for s in hard(week(thursday, done)) if s["kind"] == "ride"]


def test_steps_follow_the_weeks_trained_not_the_calendar():
    later = MON + timedelta(days=21)
    titles = lambda n: hard(week(later, rides(n, later)))[0]["title"]
    assert titles(1) == "Hard ride, 3 × 10 min" and titles(3) == "Hard ride, 4 × 6 min"


def test_quicker_runs_wait_until_running_is_a_habit():
    kinds = lambda acts, **k: [s["title"] for s in hard(week(acts=acts, **k)) if s["kind"] == "run"]
    assert kinds(rides(1) + runs(3)) == []
    assert kinds(rides(1) + runs(5)) == ["Easy run with pick-ups, 4 × 20 sec"]
    assert kinds(rides(1) + runs(5), can_run=False) == []


def test_a_tired_day_takes_the_hard_part_out():
    (h,) = hard(week())
    (s,) = du.adapt_sessions([h], {"verdict": "ease", "can_run": True})
    assert "work" not in s and s["title"] == "Easy ride" and s["how"] == du.SUGGESTIONS["ride"][2] and s["minutes"] <= 50


def test_shortening_drops_efforts_then_the_hard_part():
    (h,) = hard(week())
    to = lambda **k: next(s for s in arrange.propose(MON, [], rides(1), RACES, True, LIFE, [{"action": "change", "session_id": h["id"], **k}])["sessions"] if s["id"] == h["id"])
    assert to(minutes=40)["work"]["reps"] == 2 and "2 × 10 min" in to(minutes=40)["title"]
    assert "work" not in to(minutes=25) and to(minutes=25)["title"] == "Easy ride"
    renamed = to(title="Easy ride")
    assert "work" not in renamed and "session_type" not in renamed


def test_every_step_fits_its_session():
    for kind, table in (("ride", q.RIDES), ("run", q.RUNS)):
        for steps in table.values():
            for step in steps:
                need = q.block(dict(zip(("reps", "secs", "rest"), step))) + q.EASY_ENDS[kind]
                assert need <= (75 if kind == "ride" else 35), (kind, step)


SEASON = [RACES[0], {"id": "b", "name": "Long one", "date": "2027-07-11", "priority": "A", "run1_km": 21.1, "bike_km": 90, "run2_km": 0},
          {"id": "c", "name": "Sportive", "date": "2027-08-21", "priority": "A", "run1_km": 0, "bike_km": 122, "run2_km": 0}]


def test_every_week_of_the_season_keeps_its_promises():
    """Trained exactly as planned, from New Year to the end of August."""
    for commute in ([0, 1], [], [0, 1, 2, 3]):
        acts, m, seen = rides(3) + runs(5), date(2026, 12, 28), set()
        while m < date(2027, 8, 30):
            w = arrange.build(m, [], acts, SEASON, True, {**LIFE, "commute_days": commute})[0]
            ss, races = w["suggestions"], {r["date"] for r in SEASON}
            busy = {s["date"] for s in ss} | races | {(m + timedelta(days=c)).isoformat() for c in commute}
            feet = {s["date"] for s in ss if s["kind"] in ("run", "brick")}
            nxt = lambda d: (date.fromisoformat(d) + timedelta(days=1)).isoformat()
            assert len([s for s in hard(w) if s["kind"] != "run"]) <= 1 and len([s for s in hard(w) if s["kind"] == "run"]) <= 1, m
            assert len(busy & {(m + timedelta(days=i)).isoformat() for i in range(7)}) < 7, m
            assert not {nxt(d) for d in feet} & feet, m
            assert not {nxt(s["date"]) for s in hard(w) if s["title"].startswith(("Hard", "Quicker")) and "1 min" not in s["title"]} & races, m
            if w["phase"] in ("foundation", "build", "sharpen") and q.race_ready.week_kind(m, SEASON) == "build":
                assert any(s["title"].startswith("Long ride") for s in ss), m
            seen |= {s["title"] for s in hard(w)}
            for i, s in enumerate(ss):
                for kind, mins in {"ride": [("road_biking", s["minutes"])], "run": [("running", s["minutes"])], "strength": [],
                                   "brick": [("road_biking", s["minutes"] - 15), ("running", 15)]}[s["kind"]]:
                    acts.append(act(date.fromisoformat(s["date"]), kind, mins, n=i, km=mins / (6.75 if kind == "running" else 2.6)))
            m += timedelta(days=7)
        assert len(seen) >= 8
