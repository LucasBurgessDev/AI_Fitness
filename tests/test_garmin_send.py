import os
import sys
from datetime import date

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "adk_cycling"))
import garmin_plan_sync  # noqa: E402
import garmin_send as gs  # noqa: E402
import season_data  # noqa: E402

TODAY = date(2027, 1, 20)


def session(sid="app-1-run", day="2027-01-21", kind="run", title="Easy run", minutes=30, **k):
    return {**k, "id": sid, "date": day, "kind": kind, "title": title, "minutes": minutes, "how": "Slow enough to chat."}


class Garmin:
    """Keeps workouts and a calendar the way Garmin does."""
    def __init__(self):
        self.calendar, self.library, self.n, self.fail_after = [], {}, 100, None

    def upload_workout(self, w):
        if self.fail_after is not None and len(self.library) >= self.fail_after:
            raise RuntimeError("503")
        self.n += 1
        self.library[self.n] = w
        return {"workoutId": self.n}

    def schedule_workout(self, wid, day):
        w = self.library[wid]
        self.calendar.append({"id": wid + 1000, "itemType": "workout", "date": day, "title": w["workoutName"], "workoutId": wid, "sportTypeKey": w["sportType"]["sportTypeKey"]})
        return {"workoutScheduleId": wid + 1000}

    def unschedule_workout(self, sid):
        self.calendar = [i for i in self.calendar if i["id"] != sid]

    def delete_workout(self, wid):
        del self.library[wid]

    def get_scheduled_workouts(self, y, m):
        return {"calendarItems": [i for i in self.calendar if i["date"].startswith(f"{y}-{m:02d}")]}

    def connectapi(self, path):
        return [{"sport": "DEFAULT", "zone1Floor": 95, "zone3Floor": 132, "zone4Floor": 151, "zone5Floor": 170}]

    def days(self):
        return sorted((i["date"], i["title"]) for i in self.calendar)


@pytest.fixture
def world(monkeypatch):
    g, w = Garmin(), {"sessions": [session()], "done": set()}
    monkeypatch.setattr(gs, "_blob", lambda: None)
    monkeypatch.setattr(gs, "_local", {})
    monkeypatch.setattr(gs, "_connect", lambda: g)
    monkeypatch.setattr(season_data, "today_local", lambda: TODAY)
    monkeypatch.setattr(season_data, "app_sessions", lambda n: (w["sessions"], w["done"]))
    gs.switch(True)
    return g, w


def test_sends_once_moves_and_clears(world):
    g, w = world
    gs.sync()
    gs.sync()
    assert g.days() == [("2027-01-21", "Easy run")] and gs.status()["count"] == 1
    w["sessions"] = [session(day="2027-01-23")]
    gs.sync()
    assert g.days() == [("2027-01-23", "Easy run")] and len(g.library) == 1
    gs.switch(False)
    gs.sync()
    assert g.days() == [] and g.library == {} and gs.status()["count"] == 0


def test_never_touches_or_doubles_what_garmin_put_there(world):
    g, w = world
    theirs = {"id": 7, "itemType": "workout", "date": "2027-01-21", "title": "Benchmark Run", "workoutId": 9, "sportTypeKey": "running"}
    g.calendar.append(theirs)
    w["sessions"] = [session(), session("app-2-strength", kind="strength", title="Strength, 20 min", minutes=20)]
    gs.sync()
    assert g.days() == [("2027-01-21", "Benchmark Run"), ("2027-01-21", "Strength, 20 min")]
    assert [c["theirs"] for c in gs.status()["clash"]] == ["Benchmark Run"]
    gs.switch(False)
    gs.sync()
    assert g.calendar == [theirs]


def test_stopping_halfway_does_not_send_twice(world):
    g, w = world
    w["sessions"] = [session(), session("app-2-run", "2027-01-23")]
    g.fail_after = 1
    gs.sync()
    assert len(g.calendar) == 1 and gs.status()["error"]
    # As if the first was sent but never noted.
    gs.update(lambda d: d["sent"].clear())
    g.fail_after = None
    gs.sync()
    assert g.days() == [("2027-01-21", "Easy run"), ("2027-01-23", "Easy run")] and not gs.status()["error"]


def test_a_finished_session_stays_and_a_deleted_one_is_not_put_back(world, monkeypatch):
    g, w = world
    w["sessions"] = [session(day="2027-01-20"), session("app-2-run", "2027-01-22")]
    gs.sync()
    w["sessions"], w["done"] = w["sessions"][1:], {"run"}
    g.unschedule_workout(next(i["id"] for i in g.calendar if i["date"] == "2027-01-22"))
    gs.update(lambda d: d.update(looked=0))
    gs.sync()
    gs.sync()
    assert g.days() == [("2027-01-20", "Easy run")]
    monkeypatch.setattr(season_data, "today_local", lambda: date(2027, 1, 21))
    w["done"] = set()
    gs.sync()
    assert g.days() == []  # yesterday's is tidied away


def test_only_one_copy_of_the_app_sends(world):
    g, _ = world
    gs.update(lambda d: d.update(busy_until=9e12))
    gs.sync()
    assert g.calendar == []


def test_dev_leaves_sending_to_the_live_app(world, monkeypatch):
    monkeypatch.setenv("K_SERVICE", "cycling-coach-dev")
    monkeypatch.setattr(gs, "_connect", lambda: pytest.fail("dev must not reach Garmin"))
    gs.switch(True)
    gs.sync()
    gs.tick()
    assert gs.status()["on"] and gs.status()["waiting"]


def test_workouts_have_the_right_shape():
    steps = lambda s: gs.workout(s, {"easy": (95, 150), "steady": (132, 155)})["workoutSegments"][0]["workoutSteps"]
    run = steps(session())
    assert [x["endConditionValue"] for x in run] == [300, 1200, 300] and (run[1]["targetValueOne"], run[1]["targetValueTwo"]) == (95, 150)
    assert "targetValueOne" not in run[0]
    assert len(steps(session(minutes=15))) == 1
    ride, off = gs.parts(session(kind="brick", title="Brick: ride then run", minutes=65))
    assert (ride["minutes"], off["minutes"], ride["id"] != off["id"]) == (50, 15, True)
    assert [p["kind"] for p in gs.parts(session(kind="brick", title="Run off the bike", minutes=15))] == ["run"]
    lift = steps(session(kind="strength", minutes=20))[0]
    assert lift["numberOfIterations"] == 3 and [x["stepOrder"] for x in lift["workoutSteps"]] == [2, 3, 4, 5, 6]


def test_hard_sessions_repeat_on_the_watch_and_last_as_long_as_they_say():
    import quality
    s = quality.make(session(kind="ride", title="Easy ride", minutes=50), (3, 480, 240, "steady"))
    warm, again, cool = gs.workout(s, {"steady": (132, 155)})["workoutSegments"][0]["workoutSteps"]
    assert again["numberOfIterations"] == 3 and again["workoutSteps"][0]["targetValueOne"] == 132
    assert warm["endConditionValue"] + cool["endConditionValue"] + 3 * 480 + 2 * 240 == 50 * 60 and warm["endConditionValue"] > cool["endConditionValue"]
    sharp = quality.make(session(kind="ride", minutes=50), (5, 180, 180, "sharp"))
    assert "targetValueOne" not in gs.workout(sharp, {"hard": (1, 2)})["workoutSegments"][0]["workoutSteps"][1]["workoutSteps"][0]
    ride, run = gs.parts(quality.make(session(kind="brick", title="Brick: ride then run", minutes=65, race_run=True), (3, 480, 240, "hard")))
    assert ride["work"]["reps"] == 3 and run["work"] is None and "race effort" in run["how"]


@pytest.mark.parametrize("phrase, ride, run", [("ANAEROBIC_CAPACITY", "intervals", "intervals"), ("BASE", "endurance", "easy_run"), ("LACTATE_THRESHOLD", "sweet_spot", "tempo_run"),
                                                ("TEMPO_SHORT", "tempo", "tempo_run"), ("AEROBIC_LOW_SHORTAGE_BASE", "endurance", "easy_run"), (None, "endurance", "easy_run")])
def test_hard_garmin_sessions_are_not_called_steady(phrase, ride, run):
    p = garmin_plan_sync
    assert p._session_type(phrase, p.GARMIN_PHRASE_TO_SESSION_TYPE, p._DEFAULT_SESSION_TYPE) == ride
    assert p._session_type(phrase, p._RUNNING_PHRASE_MAP, p._DEFAULT_RUNNING_SESSION_TYPE) == run
