"""An injury from the first score to four weeks after it healed, and the patterns across them."""
import asyncio
import json
import os
import sys
from datetime import date, datetime, timedelta

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "adk_cycling"))
import arrange as ar  # noqa: E402
import coach_actions as ca  # noqa: E402
import injuries as inj  # noqa: E402
import injury_trends as tr  # noqa: E402
import insights  # noqa: E402
import reminders  # noqa: E402
import season_data as sd  # noqa: E402
import season_store  # noqa: E402
from test_injuries import ACTS, LIFE, MON, RACES, SUN, app, hurt  # noqa: E402,F401
from test_insights import day as plain_day, stats  # noqa: E402

D = lambda n: SUN + timedelta(days=n)


def do(items, what, n=0, **a):
    return inj.act(items, what, {"id": items[0]["id"], **a}, D(n))[0]


def scored(pains, start=0, items=None, **k):
    for n, p in enumerate(pains):
        items = hurt(p, today=D(start), **k) if items is None else do(items, "score", start + n, pain=p)
    return items


def run(iso):
    return {"activity_type": "running", "date": iso, "distance_m": 5000, "duration_s": 1800}


# ── The stages ──

def test_a_bad_leg_goes_all_the_way_round_and_a_mild_one_does_not():
    assert inj.path(hurt(5)[0]) == ["settle", "rebuild", "return", "healed"]
    assert inj.path(hurt(2)[0]) == ["settle", "healed"] and inj.path(hurt(6, "shoulder")[0]) == ["settle", "rebuild", "healed"]
    assert inj.path(scored([5, 1, 1])[0]) == ["settle", "rebuild", "return", "healed"]  # easing doesn't cut the way back short


def test_one_from_before_there_were_stages_still_works():
    old = {"id": "x", "area": "knee", "side": "left", "what": "", "started": "2027-01-04", "avoid": [], "readings": [{"date": "2027-01-06", "pain": 5, "note": ""}], "healed": ""}
    s = inj.summary(old, SUN)
    assert s["stage"] == "settle" and s["next"]["to"] == "rebuild" and s["actions"][0]["kind"] == "score"
    back, i, new = inj.change([{**old, "healed": "2027-01-08"}], {"area": "knee", "side": "left", "pain": 3}, SUN)
    assert not new and i["flares"] == ["2027-01-10"] and [b["end"] for b in tr.bouts(back)] == ["2027-01-08", ""]


def test_running_waits_even_once_it_stops_hurting():
    items = scored([5, 3, 2])
    assert inj.avoid(items) == ["run", "strength"] and inj.next_stage(items[0], set(), D(2))["met"]
    items = do(items, "stage", 2, to="rebuild")
    assert inj.avoid(items) == ["run"] and "Strength is back" in inj.effect(items[0])
    assert not inj.next_stage(items[0], set(), D(4))["met"]
    for n in (5, 6, 7):
        items = do(items, "score", n, pain=1)
    assert inj.next_stage(items[0], set(), D(7))["met"]
    items = do(items, "stage", 7, to="return")
    assert inj.avoid(items) == [] and inj.for_plan(items, set(), D(7))["run_walk"][0][0] == "Run-walk, 8 × 1 min"


def test_a_step_counts_once_the_day_after_is_fine():
    items = do(scored([5, 2, 2]), "stage", 2, to="return")
    runs = {D(3).isoformat()}
    p = inj.progress(items[0], runs, D(3))
    assert p["done"] == 0 and p["waiting"]
    items = do(items, "score", 4, pain=2)
    assert inj.progress(items[0], runs, D(4))["done"] == 1
    runs.add(D(5).isoformat())
    items = do(items, "score", 6, pain=5)
    assert inj.progress(items[0], runs, D(6))["done"] == 0 and inj.summary(items[0], D(6), runs)["back_off"]
    assert "run" in inj.avoid(items)


def test_the_plan_climbs_the_run_walks_across_both_weeks():
    ladder = [list(x) for x in inj.RUN_WALK]
    got = ar.upcoming(SUN, [], ar.build(SUN, [], ACTS, RACES, True, {**LIFE, "avoid": [], "run_walk": ladder}))
    titles = [s["title"] for s in sorted(got, key=lambda s: s["date"]) if s["kind"] == "run"]
    assert titles and titles == [x[0] for x in inj.RUN_WALK][:len(titles)] and not any(s["kind"] == "brick" or s["kind"] == "run" and s.get("work") for s in got)
    assert len(ladder) == 5


def test_no_hard_rides_while_a_leg_settles():
    kept = {MON.isoformat(): [{"id": "you-1", "date": D(3).isoformat(), "kind": "ride", "title": "Hard ride", "minutes": 60, "how": "", "work": {"reps": 3, "secs": 600, "rest": 240, "effort": "hard"}}]}
    week = lambda gentle: ar.build(SUN, [], ACTS, RACES, True, {**LIFE, "set": kept, "avoid": ["run"], "gentle": gentle})[1]["suggestions"]
    assert any(s.get("work") for s in week(False)) and not any(s.get("work") for s in week(True))


# ── Healed, then watched ──

def test_healed_is_checked_on_for_four_weeks():
    items = do(scored([3, 1, 1, 0]), "close", 3, helped="Calf raises", cause="New shoes")
    assert inj.active(items) == [] and items[0]["closings"][0]["helped"] == "Calf raises"
    assert not inj.summary(items[0], D(9))["actions"] and inj.summary(items[0], D(10))["actions"][0]["kind"] == "check"
    items = do(items, "fine", 10)
    assert not inj.summary(items[0], D(12))["actions"] and inj.summary(items[0], D(17))["actions"]
    items = do(do(items, "fine", 17), "fine", 31)
    assert inj.watch(items[0], D(31)) is None


def test_back_within_four_weeks_is_the_same_injury_and_later_is_a_new_one():
    items = do(scored([3, 0], side="left"), "close", 1)
    again = do(items, "back", 11, pain=4)
    assert len(again) == 1 and again[0]["healed"] == "" and inj.stage(again[0]) == "settle" and inj.summary(again[0], D(11))["days"] == 0
    assert len(hurt(4, today=D(11), items=items, side="left")) == 1 and len(hurt(4, today=D(60), items=items, side="left")) == 2
    assert len(hurt(4, today=D(11), items=items, side="right")) == 2
    with pytest.raises(ValueError, match="new one"):
        do(items, "back", 60, pain=4)


def test_healed_and_back_the_same_day():
    items = do(scored([3]), "close", 0)
    items = do(items, "back", 0, pain=2)
    assert inj.summary(items[0], D(0))["pain"] == 2


# ── To-dos ──

def test_todos_come_round_and_one_offs_go():
    items = do(scored([3]), "todo_add", 0, text="Calf raises", every="alternate")
    items = do(items, "todo_add", 0, text="Physio, 9:30", every="once", on=D(4).isoformat())
    calf, physio = (t["id"] for t in items[0]["todos"])
    due = lambda n: [t["text"] for t in inj.summary(items[0], D(n))["todos"] if t["due"]]
    assert due(0) == ["Calf raises"] and due(4) == ["Calf raises", "Physio, 9:30"]
    items = do(items, "todo_tick", 0, todo=calf)
    assert due(0) == [] and due(1) == [] and due(2) == ["Calf raises"]
    assert [t["text"] for t in inj.summary(do(items, "todo_tick", 0, todo=calf)[0], D(0))["todos"] if t["due"]] == ["Calf raises"]  # a slip can be undone
    items = do(items, "todo_tick", 4, todo=physio)
    assert "Physio, 9:30" not in [t["text"] for t in inj.summary(items[0], D(5))["todos"]]


@pytest.mark.parametrize("what,a", [("score", {"pain": 11}), ("score", {}), ("todo_add", {"text": ""}), ("todo_add", {"text": "x", "every": "hourly"}), ("todo_tick", {"todo": "nope"}),
                                    ("stage", {"to": "healed"}), ("stage", {"to": "return"}), ("fly", {}), ("edit", {"area": "tail"}), ("edit", {"started": "2030-01-01"})])
def test_nonsense_is_turned_down(what, a):
    items = scored([2])
    before = json.dumps(items)
    with pytest.raises(ValueError):
        do(items, what, **a)
    assert json.dumps(items) == before


# ── Patterns ──

def find(items, acts=(), log=None, n=0):
    return {t["key"]: t for t in tr.find(items, list(acts), log or {}, D(n))}


def test_the_same_thing_again_is_flagged_with_what_helped():
    items = do(scored([4, 0], side="left", area="calf"), "close", 10, helped="Calf raises", cause="Two hard runs")
    assert not find(items, n=12)
    items = hurt(4, "calf", D(70), items, side="left")
    t = find(items, n=70)["again-calf-left"]
    assert t["fresh"] and t["title"] == "Left calf: second time in a year" and "10 days" in t["text"] and "Two hard runs" in t["text"] and "Calf raises" in t["text"]
    assert not find(items, n=80)["again-calf-left"]["fresh"]
    assert not find(items, n=600)


def test_the_other_side_is_not_the_same_injury():
    items = do(scored([4], side="left"), "close", 5)
    assert not find(hurt(4, today=D(50), items=items, side="right"), n=50)


def test_coming_back_while_watched_counts_as_a_second_time():
    items = do(do(scored([4]), "close", 5), "back", 12, pain=3)
    assert "again-knee" in find(items, n=12)


def test_a_big_running_week_beforehand():
    acts = [run(D(-n).isoformat()) for n in (1, 2, 3, 5, 10, 17, 24, 31)]
    assert "20 km" in find(hurt(4), acts)["jump"]["text"] and "jump" not in find(hurt(4, "shoulder"), acts)
    assert "jump" not in find(hurt(4), [run(D(-n).isoformat()) for n in (3, 10, 17, 24, 31)])


def test_worse_after_running_and_stuck():
    items = scored([2, 4, 2, 4, 2, 4, 2])
    acts = [run(D(n).isoformat()) for n in (0, 2, 4)]
    assert any(k.startswith("after-run") for k in find(items, acts, n=6))
    assert not any(k.startswith("after-run") for k in find(items, acts[:2], n=6))
    slow = scored([3] * 16)
    assert any(k.startswith("stuck") for k in find(slow, n=15)) and not any(k.startswith("stuck") for k in find(scored([5, 4, 3, 2] * 4)[:1], n=5))


def test_a_niggle_nobody_is_tracking():
    log = {D(-n).isoformat(): {"niggles": [{"area": "shin", "pain": 2}]} for n in (1, 6, 12)}
    assert "niggle-shin" in find([], log=log) and "niggle-shin" not in find(hurt(2, "shin"), log=log)


def test_a_new_pattern_leads_the_deck_and_an_old_one_takes_turns():
    pat = lambda fresh: {"key": "again-knee", "tone": "warn", "title": "Knee: second time in a year", "text": "x", "fresh": fresh}
    keys = lambda fresh, d: [c["key"] for c in insights.build(datetime(2026, 12, d, 8), plain_day(injury_trends=[pat(fresh)]), stats(), [], [], [])]
    assert sorted("injury-again-knee" in keys(True, d)[:3] for d in (23, 24)) == [False, True]
    assert sum("injury-again-knee" in keys(False, d) for d in (22, 23, 24)) == 1


# ── Reminders ──

def test_the_reminder_covers_the_day_and_stops_when_it_is_done():
    items = do(scored([4]), "todo_add", 0, text="Wall sit", every="daily")
    day = lambda items, n: {"injuries": [inj.summary(i, D(n)) for i in items if not i["healed"]], "injuries_watched": [inj.summary(i, D(n)) for i in items if inj.watch(i, D(n))]}
    title, body, url, more = reminders.injury(day(items, 1), {})
    assert title.startswith("How's your knee?") and "Wall sit" in body and url == f"/injuries#{items[0]['id']}"
    assert [a["action"].split(":")[2] for a in more["actions"]] == ["4", "3"]
    items = do(do(items, "score", 1, pain=4), "todo_tick", 1, todo=items[0]["todos"][0]["id"])
    assert reminders.injury(day(items, 1), {}) is None
    healed = do(items, "close", 1)
    assert reminders.injury(day(healed, 2), {}) is None and reminders.injury(day(healed, 8), {})[3]["actions"][0]["action"].startswith("fine:")
    assert reminders.is_on("injury", {}, datetime(2027, 1, 11)) and not reminders.is_on("injury", {"injury_enabled": False}, datetime(2027, 1, 11))


@pytest.fixture
def web(app, monkeypatch):  # noqa: F811
    for name in ("GOOGLE_CLIENT_ID", "GOOGLE_CLIENT_SECRET", "ALLOWED_EMAIL", "SECRET_KEY"):
        monkeypatch.setenv(name, os.environ.get(name, "x"))
    monkeypatch.chdir(os.path.join(os.path.dirname(__file__), "..", "adk_cycling"))
    import app as module
    import garmin_send
    monkeypatch.setattr(garmin_send, "ask", lambda *a, **k: None)
    return module


def test_the_notification_carries_its_buttons(web, monkeypatch):
    sent = []
    sd.save_injury({"area": "knee", "pain": 4, "status": "active"})
    monkeypatch.setattr(sd, "now_local", lambda: datetime(2027, 1, 11, 18, 30))
    monkeypatch.setattr(sd, "get_next", lambda email: {**sd.get_today(), "log": {}})
    monkeypatch.setattr(web, "_send_push_to_subs", lambda subs, email, title, body, key, **k: sent.append((title, k)) or 1)
    at = datetime.fromisoformat("2027-01-11T18:30:00+00:00")
    asyncio.run(web._send_daily_reminders("me@example.com", [{}], "", {}, at))
    assert len(sent) == 1 and len(sent[0][1]["extra"]["actions"]) == 2

    def broken(email):
        raise RuntimeError("no data")
    monkeypatch.setattr(sd, "get_next", broken)
    asyncio.run(web._send_daily_reminders("other@example.com", [{}], "", {}, at))  # it can't know there's an injury, so says nothing
    assert len(sent) == 1


# ── The page and the coach ──

def test_the_page_can_do_the_whole_thing(web, monkeypatch):
    from fastapi.testclient import TestClient
    monkeypatch.setattr(web, "_require_session", lambda request: {"email": "me@example.com"})
    c = TestClient(web.app)
    ask = lambda **b: c.post("/api/injuries", json=b)
    i = ask(do="new", area="knee", side="left", pain="5", started="2027-01-08", what="", note="Stairs").json()["active"][0]
    assert i["name"] == "Left knee" and i["days"] == 2
    assert ask(do="score", id=i["id"], pain="3").json()["active"][0]["pain"] == 3
    assert ask(do="score", id=i["id"], pain="99").json()["detail"] == "Pain is 0 to 10."
    for bad in ({"do": "score", "id": i["id"], "pain": "lots"}, {"do": "score", "id": i["id"], "pain": None}, {"do": "new", "area": "knee", "pain": 3, "started": "soon"}, {"do": "edit", "id": i["id"], "started": "x"}):
        r = ask(**bad)
        assert r.status_code == 400 and "literal" not in r.json()["detail"] and "isoformat" not in r.json()["detail"]
    d = ask(do="close", id=i["id"], helped="Rest", cause="").json()
    assert not d["active"] and d["healed"][0]["closings"][0]["helped"] == "Rest" and d["healed"][0]["watch"]["day"] == 0
    assert ask(do="remove", id=i["id"]).json()["healed"] == []


def test_signed_out_changes_nothing(web):
    from fastapi.testclient import TestClient
    assert TestClient(web.app).post("/api/injuries", json={"do": "new", "area": "knee", "pain": 5}).status_code == 401
    assert not (season_store.load().get("injuries") or [])


def test_the_coach_offers_steps_and_warns_about_skipping(app):  # noqa: F811
    sd.save_injury({"area": "knee", "pain": 5, "status": "active"})
    card = ca.offer_injury_step("knee", "add_todo", text="Wall sit", every="daily")
    assert not sd.get_injuries()["active"][0]["todos"]
    ca.run("me@example.com", card)
    assert sd.get_injuries()["active"][0]["todos"][0]["text"] == "Wall sit"
    ca.run("me@example.com", ca.offer_injury_step("knee", "tick_todo", text="wall"))
    assert sd.get_injuries()["active"][0]["todos"][0]["ticked"]
    with pytest.raises(ValueError, match="no to-do"):
        ca.offer_injury_step("knee", "tick_todo", text="wall")
    move = ca.offer_injury_step("knee", "move_on")
    assert "Not quite there yet" in move["warnings"][0]
    ca.run("me@example.com", move)
    assert sd.get_injuries()["active"][0]["stage"] == "rebuild"
    heal = ca.offer_injury(area="knee", status="healed", helped="Rest", cause="Hills")
    assert heal["warnings"]
    ca.run("me@example.com", heal)
    assert sd.get_injuries()["healed"][0]["closings"][0] == {"date": "2027-01-10", "helped": "Rest", "cause": "Hills"}
    with pytest.raises(ValueError):
        ca.offer_injury_step("elbow", "move_on")


def test_the_step_tool_can_be_described_to_the_model():
    from google.adk.tools import FunctionTool

    import agent
    import coach_tools
    import profile as profile_store
    assert "every" in str(FunctionTool(func=coach_tools.offer_injury_step)._get_declaration())
    assert "offer_injury_step" in agent._build_instruction(profile_store.DEFAULTS)
