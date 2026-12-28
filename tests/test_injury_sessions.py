"""Rehab and strength planned from the Injuries page: in the plan, in the calendar, ticked off."""
import os
import sys
from datetime import timedelta

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "adk_cycling"))
import calendar_store  # noqa: E402
import calendar_sync as cy  # noqa: E402
import garmin_send  # noqa: E402
import season_data as sd  # noqa: E402
import season_store  # noqa: E402
from test_injuries import SUN, app  # noqa: E402,F401
from test_one_plan import DAY, ME, free_day, world  # noqa: E402,F401


def knee(pain=2):
    return sd.save_injury({"area": "knee", "side": "left", "pain": pain, "status": "active"})["injury"]["id"]


def plan(iid, days, kind="rehab", **k):
    return sd.plan_for_injury(ME, {"id": iid, "kind": kind, "days": days, "at": "07:30", "minutes": 15, "exercises": ["Wall sit, 4 × 30 sec"], "calendar": "1", **k})


def mine():
    return sd.get_injuries()["active"][0]


def in_week():
    return [(d["date"], i["title"]) for d in sd.get_today()["next_week"]["days"] for i in d["items"] if i["sport"] == "rehab"]


def frozen():
    return (season_store.load().get("week") or {}).get("set") or {}


def test_rehab_goes_in_the_plan_and_the_calendar(world):
    said = plan(knee(), [DAY(1), DAY(3)], own="Step-ups, 3 × 8\n\n")
    assert said == "2 sessions added to your plan and calendar."
    assert in_week() == [(DAY(1), "Rehab: left knee"), (DAY(3), "Rehab: left knee")]
    assert sorted((e["date"], e["start"], e["title"]) for e in world.values()) == [(DAY(n), "07:30", "Rehab: left knee, 15 min") for n in (1, 3)]
    assert all(s["in_calendar"] and "Step-ups, 3 × 8" in s["how"] for s in mine()["sessions"])
    assert cy.pending(ME)["rows"] == []  # nothing left to ask about
    assert not frozen()  # the rest of the week still adapts


def test_rehab_survives_a_sore_leg_and_stays_off_the_watch(world):
    plan(knee(5), [DAY(1)])
    assert in_week() == [(DAY(1), "Rehab: left knee")]
    rehab = [s for s in sd.app_sessions(20)[0] if s["kind"] == "rehab"]
    assert len(rehab) == 1 and garmin_send.parts(rehab[0]) == []


def test_ticking_it_off_ticks_the_to_do_and_can_be_undone(world):
    iid = knee()
    sd.act_on_injury("todo_add", {"id": iid, "text": "Wall sit, 4 × 30 sec", "every": "daily"})
    plan(iid, [SUN.isoformat()])
    sid = mine()["sessions"][0]["id"]
    sd.act_on_session(ME, "session_done", {"id": iid, "session": sid})
    i = mine()
    assert not i["sessions"] and i["did"][0]["id"] == sid and i["todos"][0]["ticked"] and i["did_week"] == 1
    assert any(x["state"] == "done" and x["sport"] == "rehab" for d in sd.get_today()["week"]["days"] for x in d["items"])
    assert cy.pending(ME)["rows"] == []
    sd.act_on_session(ME, "session_undo", {"id": iid, "session": sid})
    assert mine()["sessions"][0]["id"] == sid and not mine()["did"]


def test_removing_or_healing_offers_to_clear_the_calendar(world):
    iid = knee()
    plan(iid, [DAY(1), DAY(3)])
    sd.act_on_session(ME, "session_remove", {"id": iid, "session": mine()["sessions"][0]["id"]})
    assert in_week() == [(DAY(3), "Rehab: left knee")] and not frozen()
    assert [(r["op"], r["sport"]) for r in cy.pending(ME)["rows"] if r["op"] != "add"] == [("remove", "rehab")]
    sd.act_on_injury("close", {"id": iid})
    assert in_week() == [] and len([r for r in cy.pending(ME)["rows"] if r["op"] == "remove"]) == 2


def test_the_coach_can_move_it(world):
    plan(knee(), [DAY(1)])
    sd.save_week([{"action": "move", "session_id": mine()["sessions"][0]["id"], "date": DAY(2)}])
    assert in_week() == [(DAY(2), "Rehab: left knee")] and not frozen()
    assert [r["op"] for r in cy.pending(ME)["rows"] if r["sport"] == "rehab"] == ["move"]


def test_another_change_to_the_week_keeps_it_once(world):
    plan(knee(), [DAY(1)])
    sd.save_week([{"action": "add", "sport": "ride", "date": DAY(4)}])
    assert in_week() == [(DAY(1), "Rehab: left knee")]


def test_strength_is_the_safe_kind(world):
    iid = knee(5)
    assert sd.get_injuries()["strength"] == ["core"]
    with pytest.raises(ValueError, match="Leg strength is out"):
        plan(iid, [free_day()], "legs")
    day = free_day()
    assert plan(iid, [day], "core") == "1 session added to your plan and calendar."
    s = mine()["sessions"][0]
    assert (s["date"], s["title"], s["kind"], s["in_calendar"]) == (day, "Core strength", "strength", True)
    with pytest.raises(ValueError, match="already in your plan"):
        plan(iid, [day], "core")


def test_a_calendar_that_fails_still_leaves_the_plan(world, monkeypatch):
    iid = knee()
    good = calendar_store.create_event_for_session
    monkeypatch.setattr(calendar_store, "create_event_for_session", lambda *a, **k: {"ok": False, "not_connected": True, "error": None})
    assert "isn't connected" in plan(iid, [DAY(1)])
    s = mine()["sessions"][0]
    assert not s["in_calendar"]
    monkeypatch.setattr(calendar_store, "create_event_for_session", good)
    sd.act_on_session(ME, "session_calendar", {"id": iid, "session": s["id"]})
    assert mine()["sessions"][0]["in_calendar"] and [e["start"] for e in world.values()] == ["07:30"]


@pytest.mark.parametrize("bad,why", [({"days": []}, "at least one day"), ({"days": ["2027-03-01"]}, "between today"), ({"days": [(SUN - timedelta(days=1)).isoformat()]}, "between today"),
                                     ({"exercises": []}, "at least one exercise"), ({"minutes": 200}, "90 minutes"), ({"kind": "yoga"}, "rehab or strength"), ({"id": "x"}, "isn't being tracked")])
def test_what_it_will_not_take(world, bad, why):
    a = {"days": [DAY(1)], **bad}
    iid = knee()
    with pytest.raises(ValueError, match=why):
        plan(a.pop("id", iid), a.pop("days"), **a)
    assert not world and not in_week()


def test_the_same_day_twice_is_refused(world):
    iid = knee()
    plan(iid, [DAY(1)])
    with pytest.raises(ValueError, match="already rehab"):
        plan(iid, [DAY(1), DAY(2)])
    assert len(world) == 1 and len(in_week()) == 1


def test_exercises_are_only_suggested_once_it_is_calm(world):
    knee(5)
    assert mine()["choices"] == [] and not mine()["calm"]
    knee(2)
    assert mine()["choices"][0]["text"] == "Wall sit, 4 × 30 sec"
