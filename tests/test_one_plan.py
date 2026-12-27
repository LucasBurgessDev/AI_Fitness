"""The chat, the planning page, today, the watch and the calendar all show the same week."""
import os
import sys
from datetime import timedelta

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "adk_cycling"))
import arrange as ar  # noqa: E402
import calendar_store  # noqa: E402
import calendar_sync as cy  # noqa: E402
import coach_actions as ca  # noqa: E402
import duathlon as du  # noqa: E402
import garmin_send  # noqa: E402
import injuries as inj  # noqa: E402
import season_data as sd  # noqa: E402
import season_store  # noqa: E402
from test_injuries import ACTS, LIFE, MON, RACES, SUN, app, hurt  # noqa: E402,F401

ME = "me@example.com"
DAY = lambda n: (MON + timedelta(days=n)).isoformat()


@pytest.fixture
def world(app, monkeypatch):  # noqa: F811
    """A calendar that remembers what's put in it."""
    cal = {}

    def create(email, s, start_time="", event_id="", calendar_id=""):
        cal[event_id] = {"title": s["title"], "date": s["date"], "start": start_time, "minutes": s["target_duration_min"]}
        return {"ok": True, "event_id": event_id}

    def read(email, known, first, last):
        return [{**known[i], "id": i, **e} for i, e in cal.items() if i in known], [], {}, []
    monkeypatch.setattr(calendar_store, "create_event_for_session", create)
    monkeypatch.setattr(calendar_store, "default_calendar", lambda: dict(calendar_store.MAIN))
    monkeypatch.setattr(calendar_store, "find_calendar", lambda *a: dict(calendar_store.MAIN))
    monkeypatch.setattr(cy, "_read", read)
    monkeypatch.setattr(cy, "_garmin_ended", lambda: False)
    monkeypatch.setattr(garmin_send, "ask", lambda *a, **k: None)
    season_store.update(lambda d: d.setdefault("calendar", {}).setdefault("events", {}))
    return cal


def views():
    """Next week, as each part of the app has it."""
    row = lambda d, sport, title: (d, sport, title)
    chat = {row(d["date"], s["sport"], s["title"]) for d in sd.get_week_plan()["days"] if d["week"] == "next" for s in d["sessions"]}
    page = {row(d["date"], s["sport"], s["title"]) for d in sd.get_week_setup("next", [])["days"] for s in d["sessions"]}
    training = {row(d["date"], i["sport"], i["title"]) for d in sd.get_today()["next_week"]["days"] for i in d["items"] if i["state"] != "commute"}
    watch = {row(s["date"], s["kind"], s["title"]) for s in sd.app_sessions(20)[0] if s["date"] >= DAY(0)}
    assert chat == page == training == watch
    return chat


def free_day():
    lifted = {d for d, k, _ in views() if k == "strength"}
    return next(DAY(n) for n in range(7) if DAY(n) not in lifted)


def test_a_normal_week_has_all_three_sports_and_a_core_day(world):
    week = views()
    assert {"run", "ride"} <= {k for _, k, _ in week}
    assert sorted(t for _, k, t in week if k == "strength") == ["Core strength", "Strength, 20 min"]


def test_a_sore_leg_keeps_riding_and_core(world):
    sd.save_injury({"area": "knee", "pain": 5, "status": "active"})
    week = views()
    assert not any(k in ("run", "brick") for _, k, _ in week) and any(k == "ride" for _, k, _ in week)
    assert [t for _, k, t in week if k == "strength"] == ["Core strength"] * 3


@pytest.mark.parametrize("pain", [0, 5])
def test_strength_added_in_the_chat_stays_everywhere(world, pain):
    if pain:
        sd.save_injury({"area": "calf", "pain": pain, "status": "active"})
    day = free_day()
    ca.run(ME, ca.offer_week_changes("Add strength", [{"action": "add", "sport": "strength", "date": day}]))
    assert (day, "strength", "Core strength" if pain else "Strength") in views()
    assert cy.pending(ME)["rows"] == []


@pytest.mark.parametrize("title,sport", [("Strength session", "strength"), ("Core session", "strength"), ("Gym workout", "strength"), ("Easy ride", "ride")])
def test_training_put_in_the_calendar_goes_in_the_plan_and_is_never_taken_off(world, title, sport):
    sd.save_injury({"area": "knee", "pain": 5, "status": "active"})
    day = next(d for d in (DAY(n) for n in range(2, 7)) if not any(x[0] == d and x[1] == sport for x in views()))
    offer = ca.offer_calendar(title, day, "18:00", 40)
    assert offer["detail"].endswith(("Goes in your plan too", "Moves it in your plan too")) and not world
    n = len(views())
    ca.run(ME, offer)
    assert len(views()) == n + (sport != "strength")  # it counts as one of the week's
    assert any(d == day and k == sport for d, k, _ in views())
    assert not [r for r in cy.pending(ME)["rows"] if r["op"] != "add"]


def test_a_session_already_planned_is_linked_not_doubled(world):
    day, _, title = next(x for x in sorted(views()) if x[1] == "run")
    before = views()
    offer = ca.offer_calendar("Morning run session", day, "07:00", 30)
    assert "plan" not in offer["detail"] and offer["title"] == title
    ca.run(ME, offer)
    assert views() == before and not [r for r in cy.pending(ME)["rows"] if r["op"] != "add"]


def test_putting_a_planned_session_on_another_day_moves_it(world):
    s = next(s for d in sd.get_week_plan()["days"] if d["week"] == "next" for s in d["sessions"] if s["sport"] == "strength")
    day = free_day()
    offer = ca.offer_calendar(s["title"], day, "18:00", s["minutes"], session_id=s["id"])
    assert offer["detail"].endswith("Moves it in your plan too")
    n = len(views())
    ca.run(ME, offer)
    assert len(views()) == n and (day, "strength", s["title"]) in views() and cy.pending(ME)["rows"] == []


def test_a_run_the_injury_rules_out_cannot_slip_in_through_the_calendar(world):
    sd.save_injury({"area": "knee", "pain": 5, "status": "active"})
    with pytest.raises(ValueError, match="rules out running"):
        ca.offer_calendar("Easy run", DAY(3), "18:00", 30)
    assert ca.offer_calendar("Dinner", DAY(3), "18:00", 90)["args"]["sport"] == ""


def test_two_calendar_offers_in_one_reply_both_work(world):
    days = [d for d in (DAY(n) for n in range(7)) if not any(x[0] == d and x[1] == "strength" for x in views())][:2]
    for o in [ca.offer_calendar("Core session", d, "18:00", 20) for d in days]:
        ca.run(ME, o)
    assert set(days) <= {d for d, k, _ in views() if k == "strength"} and len(world) == 2
    assert not [r for r in cy.pending(ME)["rows"] if r["op"] != "add"]


def test_older_training_in_the_calendar_is_offered_to_the_plan(world):
    day = free_day()
    sd.save_week([{"action": "remove", "session_id": s["id"]} for d in sd.get_week_plan()["days"] if d["week"] == "next" for s in d["sessions"] if s["sport"] == "strength"])
    world["old"] = {"title": "Strength session", "date": day, "start": "18:00", "minutes": 20}
    cy.record("old", "Strength session", day)
    r = next(r for r in cy.pending(ME)["rows"] if r["op"] == "adopt")
    assert "Add it to the plan" in r["text"] and r["ticked"]
    assert cy.apply(ME, {r["id"]: ""}, []) == {"changed": 1, "failed": 0}
    assert any(d == day and k == "strength" for d, k, _ in views()) and not [r for r in cy.pending(ME)["rows"] if r["op"] in ("adopt", "remove")]


def test_the_plan_moves_to_what_was_agreed_in_the_calendar(world):
    days = [d for d in (DAY(n) for n in range(7)) if not any(x[0] == d and x[1] == "strength" for x in views())][:2]
    for i, d in enumerate(days):
        world[f"old{i}"] = {"title": "Strength session", "date": d, "start": "18:00", "minutes": 20}
        cy.record(f"old{i}", "Strength session", d)
    ask = {r["id"]: "" for r in cy.pending(ME)["rows"] if r["op"] == "adopt"}
    assert len(ask) == 2 and cy.apply(ME, ask, [])["failed"] == 0
    assert {d for d, k, _ in views() if k == "strength"} == set(days)


def test_too_much_strength_is_pointed_out(world):
    days = [d for d in (DAY(n) for n in range(7)) if not any(x[0] == d and x[1] == "strength" for x in views())][:2]
    card = ca.offer_week_changes("More", [{"action": "add", "sport": "core", "date": d} for d in days])
    assert any("4 strength sessions" in w for w in card["warnings"])


def test_a_week_rearranged_while_hurt_goes_back_to_normal(world):
    before = views()
    sd.save_injury({"area": "knee", "pain": 5, "status": "active"})
    kept = {MON.isoformat(): [{"id": "you-1", "date": DAY(3), "kind": "run", "title": "Club run", "minutes": 40, "how": ""},
                              {"id": "you-2", "date": DAY(1), "kind": "strength", "title": "Strength", "minutes": 20, "how": ""}]}
    season_store.update(lambda d: d.update(week={"days": {}, "set": kept}))
    assert views() == {(DAY(3), "ride", "Easy ride"), (DAY(1), "strength", "Core strength")}
    sd.save_week([{"action": "move", "session_id": "you-1", "date": DAY(4)}])
    sd.save_injury({"area": "knee", "status": "healed"})
    assert views() == {(DAY(4), "run", "Club run"), (DAY(1), "strength", "Strength")} and before


def test_strength_is_not_doubled_up_on_a_day(world):
    day = next(d for d, k, _ in views() if k == "strength")
    with pytest.raises(ValueError, match="already"):
        ca.offer_week_changes("x", [{"action": "add", "sport": "core", "date": day}])


def test_which_strength_each_injury_allows():
    legs, core = du.strength(0, 2, MON), du.strength(1, 2, MON)
    focus = lambda s, avoid: (du.safe_strength(s, avoid) or {}).get("focus")
    assert (legs["focus"], core["focus"]) == ("legs", "core")
    assert focus(legs, ["strength"]) == focus(core, ["strength"]) == "core_only" and focus(core, ["core"]) == "legs_only" and focus(legs, ["core", "strength"]) is None
    assert du.strength(0, 1, MON)["focus"] != du.strength(0, 1, MON + timedelta(days=7))["focus"]
    for r in du.ROUTINES:
        assert garmin_send.workout({"id": "x", "kind": "strength", "title": "t", "minutes": 20, "how": "", "focus": r}, None)["workoutSegments"][0]["workoutSteps"]
    assert "core only" in inj.effect(hurt(5)[0]) and "No strength work" in inj.effect(hurt(5, "back")[0])


def today(body, stats=()):
    ready = du.readiness(list(stats), {"legs": None, "ill": False, "niggles": [], **body}, {}, SUN)
    rows = [{"id": f"{who}-{SUN}-strength-1", "date": SUN.isoformat(), **du.strength(0, 2, MON), "kind": "strength"} for who in ("app", "you")]
    return [s["title"] for s in du.adapt_sessions(rows, ready)]


def test_today_follows_the_same_rules():
    sore = lambda area, pain: {"niggles": [{"area": area, "pain": pain}]}
    assert today(sore("knee", 5)) == today(sore("knee", 7)) == ["Core strength"] * 2
    assert today(sore("back", 5)) == [] == today({"ill": True}) and today(sore("knee", 2)) == ["Strength, 20 min"] * 2
    bad = [{"date": SUN.isoformat(), "sleep_total_hr": 3.0, "sleep_score": 20, "body_battery_high": 20}]
    assert len(today({"legs": 1}, bad)) == 1  # a bad night drops the app's own, not one they asked for
