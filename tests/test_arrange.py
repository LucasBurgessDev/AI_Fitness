import os
import sys
from datetime import date, datetime, timedelta

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "adk_cycling"))
import arrange as ar  # noqa: E402
import coach_actions as ca  # noqa: E402
import duathlon as du  # noqa: E402
import plan_progress  # noqa: E402
import plan_store  # noqa: E402
import season_data as sd  # noqa: E402
import season_store  # noqa: E402
import weather  # noqa: E402

MON = date(2027, 1, 11)  # an ordinary Monday
RACES = [{"id": "a", "name": "Big one", "date": "2027-06-26", "priority": "A", "run1_km": 5.0, "bike_km": 60.0, "run2_km": 5.0}]
_n = 0


def act(kind, day, km, mins, hour=10):
    global _n
    _n += 1
    return {"activity_id": _n, "activity_type": kind, "date": day.isoformat(), "start_time_local": f"{day} {hour:02d}:00:00", "title": kind,
            "distance_m": km * 1000, "duration_s": mins * 60, "calories": mins * 9}


ACTS = [act("running", MON - timedelta(days=d), 5, 33) for d in (3, 5, 9, 12, 17, 19, 24)] + [act("road_biking", MON - timedelta(days=d), 40, 100) for d in (1, 8, 15)]
LIFE = {"commute_days": [0, 1], "days": {}, "set": {}}


def garmin(day, kind="long_endurance", mins=120, title="Long ride"):
    return {"id": f"garmin-1-{day}", "date": day.isoformat(), "session_type": kind, "discipline": "cycling", "status": "pending", "title": title,
            "target_duration_min": mins, "target_load": None, "description": "", "note": "", "equipment_hint": ""}


def propose(changes, today=MON, plan=(), life=LIFE, can_run=True, acts=ACTS):
    return ar.propose(today, list(plan), acts, RACES, can_run, life, changes)


def week(today=MON, plan=(), life=LIFE, acts=ACTS):
    return ar.upcoming(today, list(plan), ar.build(today, list(plan), acts, RACES, True, life))


def long_ride(sessions):
    return next(s for s in sessions if s["kind"] == "ride" and s["title"].startswith("Long"))


def test_bank_holidays():
    assert {date(2026, 12, 25), date(2026, 12, 28)} <= ar.bank_holidays(2026) and len(ar.bank_holidays(2026)) == 8
    assert {date(2027, 3, 26), date(2027, 3, 29), date(2027, 5, 3), date(2027, 5, 31), date(2027, 8, 30), date(2027, 12, 27), date(2027, 12, 28)} <= ar.bank_holidays(2027)


def test_commuting_days_can_be_overruled():
    life = {**LIFE, "days": {"2027-01-12": {"commute": False}, "2027-01-14": {"commute": True}, "2027-01-18": {"event": {"kind": "away", "label": "Away"}}}}
    assert [ar.commutes(MON + timedelta(days=i), life) for i in range(8)] == [True, False, False, True, False, False, False, False]
    assert not ar.commutes(date(2026, 12, 28), LIFE)


def test_commuting_never_replaces_the_long_ride():
    rode = [act("cycling", MON + timedelta(days=i), 10, 30, h) for i in (0, 1) for h in (8, 18)]
    for today, acts in ((MON, ACTS), (MON + timedelta(days=2), ACTS + rode)):
        ride = long_ride(week(today, acts=acts))
        assert date.fromisoformat(ride["date"]).weekday() >= 5
        w = ar.build(today, [], acts, RACES, True, LIFE)[0]
        assert not {s["date"] for s in w["suggestions"] if s["kind"] in ("ride", "brick")} & {"2027-01-11", "2027-01-12"}
    assert w["done"]["ride"] == 1
    short = [garmin(MON + timedelta(days=3), "endurance", 60, "Steady ride")]
    assert long_ride([s for s in week(plan=short) if "kind" in s])["date"] >= "2027-01-16"


def test_christmas_day_is_left_alone():
    assert "2026-12-25" not in {s["date"] for s in week(date(2026, 12, 21))}


def test_only_rides_that_look_like_commutes_count_as_them():
    out = act("cycling", MON + timedelta(days=2), 10, 30, 8)
    assert du.commute_ids([out], [0, 1]) == set()
    back = act("cycling", MON + timedelta(days=2), 10, 30, 18)
    assert du.commute_ids([out, back], [0, 1]) == {out["activity_id"], back["activity_id"]}
    assert du.commute_ids([act("virtual_ride", MON, 10, 30, 18), act("cycling", MON, 40, 100, 17), act("running", MON, 5, 30, 8)], [0, 1]) == set()


def test_a_commute_does_not_tick_off_a_session():
    ride, run = act("cycling", MON, 10, 30, 8), {**garmin(MON, "easy_run", 30, "Easy run"), "discipline": "running"}
    assert plan_progress._match_sessions([run], [ride], MON.isoformat(), {ride["activity_id"]})[0]["status"] == "pending"


def test_moving_the_long_ride_moves_only_that():
    before = week()
    ride = long_ride(before)
    other = "2027-01-17" if ride["date"] == "2027-01-16" else "2027-01-16"
    r = propose([{"action": "move", "session_id": ride["id"], "date": other}])
    stay = lambda ss: {(s["id"], s["date"]) for s in ss if s["id"] != ride["id"] and s["date"] < "2027-01-18"}
    assert stay(before) == stay(r["sessions"])
    assert long_ride(r["sessions"])["date"] == other
    assert [x["text"] for x in r["diff"] if x["title"] == ride["title"]][0].endswith(f"to {date.fromisoformat(other):%A}")
    # and it stays that way later in the week, whatever has been done since
    later = week(MON + timedelta(days=3), life=r["life"], acts=ACTS + [act("running", MON + timedelta(days=2), 4, 27)])
    assert long_ride(later)["date"] == other


def test_a_run_off_the_bike_follows_its_ride():
    plan = [garmin(MON + timedelta(days=5))]
    today, races = MON, [{**RACES[0], "date": "2027-03-20"}]
    before = ar.upcoming(today, plan, ar.build(today, plan, ACTS, races, True, LIFE))
    assert any(s["title"] == "Run off the bike" and s["date"] == "2027-01-16" for s in before)
    r = ar.propose(today, plan, ACTS, races, True, LIFE, [{"action": "move", "session_id": plan[0]["id"], "date": "2027-01-17"}])
    assert {s["date"] for s in r["sessions"] if s["title"] in ("Run off the bike", "Long ride") and s["date"] < "2027-01-18"} == {"2027-01-17"}


def test_garmin_sessions_move_and_keep_their_type():
    plan = [garmin(MON + timedelta(days=5))]
    r = propose([{"action": "move", "session_id": plan[0]["id"], "date": "2027-01-17", "minutes": 150}], plan=plan)
    s = r["plan"][0]
    assert (s["date"], s["session_type"], s["target_duration_min"], s["adjusted"]) == ("2027-01-17", "long_endurance", 150, True)
    assert plan[0]["date"] == "2027-01-16" and any("Garmin" in n for n in r["notes"])
    assert propose([{"action": "remove", "session_id": plan[0]["id"]}], plan=plan)["plan"][0]["session_type"] == "rest"


def test_unsafe_or_impossible_changes_are_refused():
    run = next(s for s in week() if s["kind"] == "run")
    for bad in ({"action": "move", "session_id": run["id"], "date": "2027-01-10"}, {"action": "move", "session_id": run["id"], "date": "2027-02-20"},
                {"action": "move", "session_id": "nope", "date": "2027-01-15"}, {"action": "change", "session_id": run["id"], "minutes": 120},
                {"action": "add", "sport": "run", "date": "2027-01-15", "minutes": 90}, {"action": "add", "sport": "swim", "date": "2027-01-15"},
                {"action": "dance"}, {"action": "event", "event": "party", "date": "2027-01-15"}):
        with pytest.raises(ValueError):
            propose([bad])
    with pytest.raises(ValueError, match="No running today"):
        propose([{"action": "add", "sport": "run", "date": MON.isoformat(), "minutes": 20}], can_run=False)
    with pytest.raises(ValueError, match="race day"):
        ar.propose(date(2027, 6, 21), [], ACTS, RACES, True, LIFE, [{"action": "add", "sport": "ride", "date": "2027-06-26"}])


def test_dinner_out_with_a_longer_ride():
    r = propose([{"action": "event", "date": "2027-01-15", "event": "big_meal", "title": "Dinner out"}, {"action": "add", "sport": "ride", "date": "2027-01-15", "minutes": 80}])
    assert ar.event(date(2027, 1, 15), r["life"]) == {"kind": "big_meal", "label": "Dinner out"}
    assert {"Dinner out", "Easy ride"} <= {x["title"] for x in r["diff"]}
    stats = [{"date": (MON - timedelta(days=i)).isoformat(), "cals_total": 2600, "cals_active": 500} for i in range(1, 9)]
    normal, dinner = (du.fuel_target("easy", 90, stats, [], [], "foundation", MON, None, m) for m in ("", "Dinner out"))
    assert normal["deficit_kcal"] > 0 and dinner["deficit_kcal"] == 0 and "Dinner out" in dinner["why"]


def test_a_busy_day_is_left_clear_and_can_be_undone():
    run = next(s for s in week() if s["kind"] == "run")
    r = propose([{"action": "event", "date": run["date"], "event": "busy"}])
    assert not [s for s in r["sessions"] if s["date"] == run["date"]]
    back = propose([{"action": "event", "date": run["date"], "event": "none"}], life=r["life"])
    assert back["life"]["days"] == {} and [s["id"] for s in back["sessions"]] == [s["id"] for s in week()]


def test_warnings_are_only_about_what_changed():
    ride = long_ride(week())
    r = propose([{"action": "add", "sport": "ride", "date": (date.fromisoformat(ride["date"]) - timedelta(days=1)).isoformat(), "minutes": 100}])
    assert any("both big days" in w for w in r["warnings"])
    assert not propose([{"action": "event", "date": "2027-01-15", "event": "other", "title": "Cinema"}])["warnings"]


def test_reset_gives_the_week_back():
    ride = long_ride(week())
    r = propose([{"action": "remove", "session_id": ride["id"]}])
    assert "2027-01-11" in r["life"]["set"] and ride["id"] not in {s["id"] for s in r["sessions"]}
    assert [s["id"] for s in propose([{"action": "reset", "date": "2027-01-13"}], life=r["life"])["sessions"]] == [s["id"] for s in week()]


# ── Weather ──

def hours(**over):
    base = {"temp": 8, "mm": 0, "pct": 10, "gust": 20, "code": 3}
    return [{"hour": h, **base, **(over if h in over.get("at", range(24)) else {})} for h in range(24)]


def test_judging_a_day():
    assert weather.judge(hours(), False)["state"] == "good"
    assert weather.judge(hours(mm=1, pct=90, code=63), False)["state"] == "grim"
    part = weather.judge(hours(mm=1, pct=90, code=63, at=range(12, 24)), False)
    assert part["state"] == "window" and part["text"].endswith("8 am to noon looks fine")
    assert weather.judge(hours(mm=1, pct=90, at=range(9, 17)), True)["state"] == "good"  # rains while they're at work
    ice = weather.judge(hours(temp=-2), False)
    assert ice["state"] == "grim" and "icy" in ice["danger"]
    assert not weather.judge(hours(mm=3, pct=95, code=65), False)["danger"]
    assert weather.judge([], False) is None


GRIM, GOOD = (weather.judge(h, False) for h in (hours(mm=1, pct=90, code=63), hours()))


def test_grim_rides_go_indoors_and_runs_stay_put():
    today = date(2027, 1, 15)
    ride = {"id": "r", "date": "2027-01-16", "kind": "ride", "title": "Long ride, 40 km", "minutes": 100, "how": ""}
    run = {**ride, "id": "x", "kind": "run", "title": "Easy run", "minutes": 30}
    look = {"2027-01-16": GRIM, "2027-01-17": GOOD}
    a, b = ar.with_weather([ride, run], look, today, True)
    assert (a["where"], a["minutes"]) == ("indoors", 80) and "Sunday looks better" in a["note"]
    assert b == run and ride["minutes"] == 100
    assert "minutes" in ride and ar.with_weather([ride], look, today, False)[0]["minutes"] == 100
    assert ar.with_weather([{**ride, "where": "outside"}], look, today, True)[0]["minutes"] == 100
    assert "where" not in ar.with_weather([ride], look, date(2027, 1, 11), True)[0]  # too far off to be sure
    assert ar.with_weather([ride], {}, today, True) == [ride]


def test_the_long_ride_picks_the_better_day_and_the_run_takes_the_rain():
    first = {s["kind"]: s for s in week() if s["date"] in ("2027-01-16", "2027-01-17")}
    grim_day = first["ride"]["date"]
    other = "2027-01-17" if grim_day == "2027-01-16" else "2027-01-16"
    look = {(MON + timedelta(days=i)).isoformat(): GRIM for i in range(7)} | {other: GOOD}
    build = lambda outlook, life=LIFE: ar.upcoming(MON, [], ar.build(MON, [], ACTS, RACES, True, life, outlook))
    new = build(look)
    ride = long_ride(new)
    assert ride["date"] == other and "rather than" in ride["moved"]
    runs = sorted(date.fromisoformat(s["date"]) for s in new if s["kind"] == "run" and s["date"] < "2027-01-18")
    assert all((b - a).days > 1 for a, b in zip(runs, runs[1:]))
    assert len([s for s in new if s["date"] < "2027-01-18"]) == len([s for s in week() if s["date"] < "2027-01-18"])
    assert "rather than" in next(s for s in ar.with_weather(new, look, MON, True) if s["id"] == ride["id"])["note"]
    # nowhere better: it stays, and a week they arranged is never shuffled
    assert long_ride(build({k: GRIM for k in look}))["date"] == grim_day
    kept = propose([{"action": "change", "session_id": long_ride(week())["id"], "minutes": 60}])["life"]
    assert [s["date"] for s in build(look, kept)][:4] == [s["date"] for s in week(life=kept)][:4]


# ── Offering and saving ──

@pytest.fixture
def app(monkeypatch):
    box = {"plan": {"active": True, "sessions": [garmin(MON + timedelta(days=5))]}}
    monkeypatch.setattr(season_store, "_GCS_BUCKET", "")
    monkeypatch.setattr(season_store, "_cache", {"races": RACES, "body_log": {}, "week": {}})
    monkeypatch.setattr(plan_store, "load", lambda: {**box["plan"], "sessions": [dict(s) for s in box["plan"]["sessions"]]})
    monkeypatch.setattr(plan_store, "save", lambda p: box.update(plan=p))
    monkeypatch.setattr(plan_progress, "ensure_garmin_plan_synced", lambda: None)
    monkeypatch.setattr(sd, "now_local", lambda: datetime(2027, 1, 11, 7, 30))
    monkeypatch.setattr(sd, "load_activities", lambda days=84: ACTS)
    monkeypatch.setattr(sd, "load_stats", lambda days=35: [])
    monkeypatch.setattr(sd, "_optional_rows", lambda *a: [])
    monkeypatch.setattr(sd, "_outlook", lambda: ({"2027-01-11": GRIM, "2027-01-12": GRIM}, True))
    return box


MOVE = [{"action": "move", "session_id": "garmin-1-2027-01-16", "date": "2027-01-17"}, {"action": "event", "date": "2027-01-16", "event": "late_night", "title": "Party"}]


def test_nothing_changes_until_the_button_is_tapped(app):
    offer = ca.offer_week_changes("Long ride on Sunday", MOVE)
    assert offer["state"] == "open" and len(offer["days"]) == 7 and {"Long ride", "Party"} <= {r["title"] for r in offer["rows"]}
    assert app["plan"]["sessions"][0]["date"] == "2027-01-16" and not season_store.load()["week"]
    assert ca.run("me@example.com", offer) == "Your week is updated"
    assert app["plan"]["sessions"][0]["date"] == "2027-01-17"
    days = {d["date"]: d for d in sd.get_today()["week"]["days"]}
    assert days["2027-01-16"]["event"]["label"] == "Party" and "Long ride" in [i["title"] for i in days["2027-01-17"]["items"]]


def test_an_old_offer_cannot_undo_a_newer_one(app):
    first, second = (ca.offer_week_changes("Move", MOVE) for _ in range(2))
    ca.run("me@example.com", first)
    with pytest.raises(ValueError, match="changed since"):
        ca.run("me@example.com", second)


def test_a_failed_save_leaves_the_plan_alone(app, monkeypatch):
    offer = ca.offer_week_changes("Move", MOVE)

    def broken(_):
        raise RuntimeError
    monkeypatch.setattr(season_store, "update", broken)
    with pytest.raises(RuntimeError):
        ca.run("me@example.com", offer)
    assert app["plan"]["sessions"][0]["date"] == "2027-01-16"


def test_the_day_knows_about_commuting(app):
    d = sd.get_today()
    commute = next(i for i in d["week"]["days"][0]["items"] if i["state"] == "commute")
    assert "both ways" not in commute["weather"] or commute["weather"].startswith("Rain")
    assert d["fuel"] is None and len(d["next_week"]["days"]) == 7
    w = sd.get_week_plan()
    assert w["days"][0]["cycling_to_work"] and w["days"][-1]["date"] == "2027-01-24" and w["usual_commute_days"] == ["Monday", "Tuesday"]
    assert [s["from"] for s in w["days"][5]["sessions"]][0] == "Garmin"


def test_the_coach_tool_can_be_described_to_the_model():
    from google.adk.tools import FunctionTool

    import coach_tools
    text = str(FunctionTool(func=coach_tools.offer_week_changes)._get_declaration())
    assert "session_id" in text and "no_commute" in text
