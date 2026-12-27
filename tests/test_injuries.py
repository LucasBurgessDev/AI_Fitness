import asyncio
import os
import sys
from datetime import date, datetime, timedelta

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "adk_cycling"))
import arrange as ar  # noqa: E402
import coach_actions as ca  # noqa: E402
import duathlon as du  # noqa: E402
import injuries as inj  # noqa: E402
import plan_progress  # noqa: E402
import plan_store  # noqa: E402
import reminders  # noqa: E402
import season_data as sd  # noqa: E402
import season_store  # noqa: E402

SUN = date(2027, 1, 10)
MON = SUN + timedelta(days=1)
RACES = [{"id": "a", "name": "Big one", "date": "2027-06-26", "priority": "A", "run1_km": 5.0, "bike_km": 60.0, "run2_km": 5.0}]
ACTS = [{"activity_id": f"{k}{d}", "activity_type": k, "date": (MON - timedelta(days=d)).isoformat(), "start_time_local": f"{MON - timedelta(days=d)} 10:00:00", "title": k,
         "distance_m": km * 1000, "duration_s": mins * 60, "calories": 300} for k, km, mins, ds in
        (("running", 5, 33, (3, 5, 9, 12, 17, 19, 24)), ("road_biking", 40, 100, (8, 15))) for d in ds]
LIFE = {"commute_days": [0, 1], "days": {}, "set": {}}


def hurt(pain=5, area="knee", today=SUN, items=(), **k):
    return inj.change(list(items), {"area": area, "pain": pain, **k}, today)[0]


def kinds(avoid=(), life=LIFE):
    return {s["kind"] for s in ar.upcoming(SUN, [], ar.build(SUN, [], ACTS, RACES, True, {**life, "avoid": list(avoid)}))}


# ── The record ──

def test_an_injury_is_updated_not_repeated():
    items = hurt(5, side="left")
    items = hurt(3, today=MON, items=items, note="Fine on stairs")
    items = hurt(2, today=MON, items=items)
    assert len(items) == 1 and [r["pain"] for r in items[0]["readings"]] == [5, 2] and items[0]["readings"][1]["note"] == "Fine on stairs"
    assert len(hurt(4, items=items, side="right")) == 2
    s = inj.summary(items[0], MON)
    assert (s["name"], s["trend"], s["days"]) == ("Left knee", "easing", 1)


def test_two_knees_need_a_side():
    items = hurt(4, items=hurt(5, side="left"), side="right")
    with pytest.raises(ValueError, match="Left knee, Right knee"):
        hurt(1, items=items)


def test_the_last_score_stands_until_there_is_a_new_one():
    items = hurt(5)
    later = SUN + timedelta(days=3)
    log = inj.carried({}, items, later)
    assert [n["pain"] for n in log[later.isoformat()]["niggles"]] == [5] and (SUN - timedelta(days=1)).isoformat() not in log
    assert du.readiness([], log[later.isoformat()], log, later)["can_run"] is False
    items = hurt(2, today=later, items=items)
    checked = {later.isoformat(): {"legs": 4, "ill": False, "niggles": [{"area": "knee", "pain": 6}], "note": ""}}
    day = inj.carried(checked, items, later)[later.isoformat()]
    assert day["niggles"] == [{"area": "knee", "pain": 2}] and day["legs"] == 4
    assert checked[later.isoformat()]["niggles"][0]["pain"] == 6  # the saved log isn't touched
    healed, _, _ = inj.change(items, {"area": "knee", "status": "healed"}, later)
    assert later.isoformat() not in inj.carried({}, healed, later) and inj.avoid(healed) == []


def test_what_an_injury_rules_out():
    assert inj.avoid(hurt(4)) == ["run", "strength"] and inj.avoid(hurt(3)) == [] and inj.avoid(hurt(5, "shoulder")) == ["core"] and inj.avoid(hurt(5, "back")) == ["core", "strength"]
    told = hurt(0, avoid="run")
    assert "run" in inj.avoid(told) and inj.avoid(hurt(-1, items=told, avoid="none")) == []
    log = inj.carried({}, told, SUN)
    assert du.readiness([], log[SUN.isoformat()], log, SUN)["verdict"] == "swap"
    both = inj.carried({}, hurt(3, avoid="both"), SUN)
    assert du.readiness([], both[SUN.isoformat()], both, SUN)["verdict"] == "rest"


# ── The plan ──

def test_both_weeks_leave_out_what_hurts():
    assert {"run", "ride"} <= kinds()
    assert kinds(["run", "strength"]) == {"ride", "strength"} and kinds(["core", "run", "strength"]) == {"ride"}
    assert not kinds(["ride"]) & {"ride", "brick"} and not ar.commutes(MON, {**LIFE, "avoid": ["ride"]})


def test_runs_in_a_week_they_arranged_become_easy_rides():
    kept = {MON.isoformat(): [{"id": "you-1", "date": (MON + timedelta(days=3)).isoformat(), "kind": "run", "title": "Club run", "minutes": 40, "how": ""}]}
    s = next(s for s in ar.build(SUN, [], ACTS, RACES, True, {**LIFE, "set": kept, "avoid": ["run", "strength"]})[1]["suggestions"])
    assert (s["kind"], s["minutes"]) == ("ride", 40) and "Club run" in s["note"]


def test_the_coach_cannot_add_a_run_on_an_injury():
    with pytest.raises(ValueError, match="rules out running"):
        ar.propose(SUN, [], ACTS, RACES, True, {**LIFE, "avoid": ["run", "strength"]}, [{"action": "add", "sport": "run", "date": "2027-01-14"}])


# ── Saving, and the planning page ──

@pytest.fixture
def app(monkeypatch):
    import profile as profile_store
    monkeypatch.setattr(season_store, "_GCS_BUCKET", "")
    monkeypatch.setattr(season_store, "_cache", {"races": RACES, "body_log": {}, "week": {}})
    monkeypatch.setattr(plan_store, "load", lambda: {"active": False, "sessions": []})
    monkeypatch.setattr(profile_store, "load", lambda: {**profile_store.DEFAULTS, "commute_days": [0, 1]})
    monkeypatch.setattr(plan_progress, "ensure_garmin_plan_synced", lambda: None)
    monkeypatch.setattr(sd, "now_local", lambda: datetime(2027, 1, 10, 18, 0))
    monkeypatch.setattr(sd, "load_activities", lambda days=84: ACTS)
    monkeypatch.setattr(sd, "load_stats", lambda days=35: [])
    monkeypatch.setattr(sd, "_optional_rows", lambda *a: [])
    monkeypatch.setattr(sd, "_outlook", lambda: ({}, True))


def test_nothing_is_tracked_until_the_button_is_tapped(app):
    offer = ca.offer_injury(area="knee", pain=5, side="left", what="", note="Sore on stairs", started="2027-01-08", avoid="", status="active")
    assert offer["title"] == "Track Left knee: 5 out of 10" and not sd.get_injuries()["active"]
    assert "out of your plan" in ca.run("me@example.com", offer)
    d = sd.get_today()
    assert d["injuries"][0]["days"] == 2 and d["body"] is None and d["readiness"]["can_run"] is False
    assert not any(i["sport"] == "run" for x in d["next_week"]["days"] for i in x["items"])
    assert sd.get_week_plan()["injuries"][0]["name"] == "Left knee"
    assert ca.run("me@example.com", ca.offer_injury(area="knee", status="healed")) == "Healed"
    assert sd.get_injuries()["healed"] and any(i["sport"] == "run" for x in sd.get_today()["next_week"]["days"] for i in x["items"])


def test_the_planning_page_previews_then_saves(app):
    before = sd.get_week_setup("next", [])
    assert [d["commute"] for d in before["days"]] == [True, True] + [False] * 5 and not before["planned"]
    changes = [{"action": "no_commute", "date": "2027-01-11"}, {"action": "commute", "date": "2027-01-14"}, {"action": "event", "date": "2027-01-16", "event": "away"}]
    seen = sd.get_week_setup("next", changes)
    assert [d["commute"] for d in seen["days"]][:4] == [False, True, False, True] and not seen["days"][5]["sessions"]
    assert not any(s["sport"] == "ride" for s in seen["days"][3]["sessions"])  # riding to work is that day's ride
    assert sd.get_week_setup("next", [])["days"] == before["days"]
    sd.save_week_setup("next", changes, before["base"])
    after = sd.get_week_setup("next", [])
    assert after["days"] == seen["days"] and after["planned"] and sd.get_today()["week_planned"]
    with pytest.raises(ValueError, match="changed since"):
        sd.save_week_setup("next", changes, before["base"])


def test_a_busy_week_drops_a_spare_run_before_a_long_ride_on_a_work_day(app):
    changes = [{"action": "commute", "date": "2027-01-14"}, {"action": "event", "date": "2027-01-16", "event": "away"}]
    days = {d["date"]: [s["title"] for s in d["sessions"]] for d in sd.get_week_setup("next", changes)["days"]}
    assert any(t.startswith("Long ride") for t in days["2027-01-17"]) and sum("run" in t for ts in days.values() for t in ts) == 2


def test_this_week_only_shows_what_is_left_of_it(app):
    assert [d["date"] for d in sd.get_week_setup("this", [])["days"]] == ["2027-01-10"]


def test_telling_the_coach_on_sunday_counts_as_planning(app):
    ca.run("me@example.com", ca.offer_week_changes("Today", [{"action": "event", "date": "2027-01-10", "event": "busy"}]))
    assert not sd.get_today()["week_planned"]
    ca.run("me@example.com", ca.offer_week_changes("Riding in Thursday", [{"action": "commute", "date": "2027-01-14"}]))
    assert sd.get_today()["week_planned"]


# ── The Sunday reminder ──

def test_the_reminder_is_for_sundays_and_on_unless_switched_off():
    on = lambda s, d: reminders.is_on("week_plan", s, datetime(2027, 1, d, 18, 0))
    assert on({}, 10) and not on({}, 11) and not on({"week_plan_enabled": False}, 10)
    assert reminders.time_of("week_plan", {}) == "18:00" and not reminders.is_on("evening_checkin", {}, datetime(2027, 1, 10))


def test_the_reminder_names_the_usual_days_and_stops_once_planned(app):
    title, body, url = reminders.week_plan(sd.get_today(), {})
    assert body.startswith("Cycling to work on Monday and Tuesday?") and url == "/training/week"
    sd.save_week_setup("next", [], "")
    assert reminders.week_plan(sd.get_today(), {}) is None


def test_the_reminder_is_sent_once(app, monkeypatch):
    for name in ("GOOGLE_CLIENT_ID", "GOOGLE_CLIENT_SECRET", "ALLOWED_EMAIL", "SECRET_KEY"):
        monkeypatch.setenv(name, os.environ.get(name, "x"))
    monkeypatch.chdir(os.path.join(os.path.dirname(__file__), "..", "adk_cycling"))
    import app as web
    sent = []
    monkeypatch.setattr(sd, "get_next", lambda email: {**sd.get_today(), "log": {}})
    monkeypatch.setattr(web, "_send_push_to_subs", lambda subs, email, title, *a, **k: sent.append(title) or 1)
    for m in (0, 5, 10):
        asyncio.run(web._send_daily_reminders("me@example.com", [{}], "", {}, datetime.fromisoformat(f"2027-01-10T18:{m:02d}:00+00:00")))
    assert sent == ["Plan your week 🗓️"]


def test_an_old_score_and_an_unplanned_week_come_up_on_goals():
    from next_up import next_up
    day = {"readiness": {"verdict": "go"}, "sessions": [], "extras": [], "done": [], "body": {"legs": 4}, "next_race": {"name": "x", "days": 90}, "week": {"days": []},
           "week_planned": False, "injuries": [inj.summary(hurt(5, side="left")[0], SUN + timedelta(days=7))]}
    log = {"morning": True, "evening": False, "food_today": False, "food_yesterday": True}
    at = lambda d, h: {t["key"]: t for t in next_up(datetime(2027, 1, d, h), day, log, [], [])["tasks"]}
    assert "plan-week" in at(17, 13) and "plan-week" not in at(17, 10) and "plan-week" in at(18, 9) and "plan-week" not in at(19, 9)
    i = day["injuries"][0]["id"]
    assert at(17, 13)[f"injury-score-{i}"]["title"] == "How's your left knee?" and at(17, 13)[f"injury-score-{i}"]["href"] == f"/injuries#{i}"


def test_the_injury_tool_can_be_described_to_the_model():
    from google.adk.tools import FunctionTool

    import agent
    import coach_tools
    import profile as profile_store
    assert "side" in str(FunctionTool(func=coach_tools.offer_injury_log)._get_declaration())
    assert "offer_injury_log" in agent._build_instruction(profile_store.DEFAULTS)
