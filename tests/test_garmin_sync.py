import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "adk_cycling"))
import garmin_plan_store  # noqa: E402
import garmin_plan_sync  # noqa: E402
import plan_progress  # noqa: E402
import plan_store  # noqa: E402
import profile as profile_store  # noqa: E402

BASE = {"captured_on": "2027-01-01", "ctl": 1}


def task(day, phrase="LONG_WORKOUT", plan=1, rest=False, sport=None):
    tw = {"restDay": rest, "workoutPhrase": phrase, "estimatedDurationInSecs": 3600}
    if sport:
        tw["sportType"] = {"sportTypeKey": sport}
    return {"trainingPlanId": plan, "calendarDate": day, "taskWorkout": tw}


def plan(pid, sport, tasks):
    return {"trainingPlanId": pid, "name": sport, "trainingType": {"typeKey": sport}, "taskList": tasks,
            "endDate": "2027-05-01"}


def sync(monkeypatch, raw, current=None):
    monkeypatch.setattr(garmin_plan_store, "load_raw", lambda: raw)
    monkeypatch.setattr(plan_store, "load", lambda: current or dict(plan_store.DEFAULTS))
    monkeypatch.setattr(plan_store, "save", lambda p: None)
    monkeypatch.setattr(profile_store, "load", lambda: {"equipment": "", "ftp": 0})
    monkeypatch.setattr(plan_progress, "get_baseline_fitness", lambda ftp: dict(BASE))
    return garmin_plan_sync.sync_from_garmin()["sessions"]


def test_old_single_plan_blob_still_works(monkeypatch):
    s = sync(monkeypatch, {"training_plan": plan(1, "cycling", [task("2027-02-01")])})
    assert [(x["id"], x["session_type"]) for x in s] == [("garmin-1-2027-02-01", "long_endurance")]


def test_two_plans_merge_and_rest_does_not_hide_a_session(monkeypatch):
    s = sync(monkeypatch, {"training_plans": [
        plan(1, "running", [task("2027-02-01"), task("2027-02-02", rest=True)]),
        plan(2, "cycling", [task("2027-02-01", plan=2), task("2027-02-02", plan=2)])]})
    assert [(x["date"][-2:], x["discipline"]) for x in s] == [("01", "running"), ("01", "cycling"), ("02", "cycling")]


def test_multisport_plan_uses_each_tasks_sport(monkeypatch):
    s = sync(monkeypatch, {"training_plans": [plan(1, "triathlon", [
        task("2027-02-01", sport="running"), task("2027-02-01", sport="cycling"), task("2027-02-02", sport="swimming")])]})
    assert [x["session_type"] for x in s] == ["long_run", "long_endurance", "cross_train"]
    assert len({x["id"] for x in s}) == 3


def test_resolved_sessions_survive_a_resync(monkeypatch):
    raw = {"training_plans": [plan(1, "cycling", [task("2027-02-01")])]}
    old = {**sync(monkeypatch, raw)[0], "status": "completed", "note": "felt great"}
    s = sync(monkeypatch, raw, {**plan_store.DEFAULTS, "active": True, "goal": {"goal_type": "garmin_coach"},
                                "baseline": BASE, "sessions": [old]})
    assert s == [old]


def match(sessions, acts):
    sessions = [{"date": "2027-02-01", "status": "pending", **s} for s in sessions]
    acts = [{"date": "2027-02-01", "activity_id": i, "duration_s": 3600, "activity_type": a} for i, a in enumerate(acts)]
    return [(s["status"], s.get("matched_activity_id")) for s in plan_progress._match_sessions(sessions, acts, "2027-02-02")]


RUN, RIDE = {"session_type": "easy_run"}, {"session_type": "endurance"}


def test_ride_does_not_complete_the_run_planned_the_same_day():
    assert match([RUN, RIDE], ["road_biking"]) == [("missed", None), ("completed", 0)]


def test_gym_does_not_complete_a_run_but_a_ride_still_substitutes():
    assert match([RUN], ["strength_training"]) == [("missed", None)]
    assert match([RUN], ["road_biking"]) == [("completed", 0)]


def test_cycling_intervals_match_a_ride():
    assert match([{"session_type": "intervals", "discipline": "cycling"}, RUN], ["running", "road_biking"]) == [
        ("completed", 1), ("completed", 0)]


def test_changes_you_made_survive_a_resync(monkeypatch):
    raw = {"training_plans": [plan(1, "cycling", [task("2027-02-01"), task("2027-02-02")])]}
    first, second = sync(monkeypatch, raw)
    mine = {**first, "title": "Rest day", "session_type": "rest", "target_duration_min": None, "adjusted": True}
    booked = {**second, "title": "Old title", "calendar_event_id": "ev1"}
    s = sync(monkeypatch, raw, {**plan_store.DEFAULTS, "active": True, "goal": {"goal_type": "garmin_coach"},
                                "baseline": BASE, "sessions": [mine, booked]})
    assert s[0] == mine
    assert s[1] == {**second, "calendar_event_id": "ev1"}
