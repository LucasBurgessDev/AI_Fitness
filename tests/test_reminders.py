import os
import sys
from datetime import datetime

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "adk_cycling"))
import reminders as r  # noqa: E402
import season_store  # noqa: E402

RUN = {"title": "Easy run", "target_duration_min": 35, "note": "", "status": "pending", "sport": "run"}


def day(verdict="go", because="", sessions=(), done=()):
    return {"readiness": {"verdict": verdict, "headline": "Rest today", "advice": "You only slept 4 h. A walk.", "because": because},
            "sessions": list(sessions), "extras": [], "done": list(done)}


def log(**k):
    return {"morning": False, "evening": False, "food_today": False, **k}


def test_due_allows_a_late_scheduler_but_not_an_early_one():
    at = lambda h, m: datetime(2026, 12, 23, h, m)
    assert r.due(at(21, 0), "21:00") and r.due(at(21, 7), "21:00")
    assert not r.due(at(20, 59), "21:00") and not r.due(at(21, 20), "21:00") and not r.due(at(9, 0), None)


def test_quiet_when_done():
    assert r.morning(day(), log(morning=True)) is None
    assert r.evening(day(), log(evening=True, food_today=True)) is None
    assert r.training(day(), log()) is None
    assert r.training(day(sessions=[{**RUN, "status": "completed"}]), log()) is None


def test_words_come_from_the_day():
    assert "slept 5 h" in r.morning(day(because="You only slept 5 h."), log())[1]
    title, body, _ = r.training(day("ease", "You only slept 5 h.", [RUN]), log())
    assert title == "Easy run, 35 min" and body == "You only slept 5 h. Keep this one easy."
    assert r.training(day("rest", sessions=[]), log())[0].startswith("Rest today")
    assert r.evening(day(done=[{"title": "Richmond Park"}]), log())[1] == "Richmond Park done, nice work. How did today go, and what did you eat?"
    assert r.evening(day(), log(evening=True))[2] == "/calories"


def test_weather_only_for_rides():
    assert "indoors" in r.training(day(sessions=[{**RUN, "sport": "ride"}]), log(), "Moved indoors: rain")[1]
    assert "indoors" not in r.training(day(sessions=[RUN]), log(), "Moved indoors: rain")[1]


def test_each_reminder_is_claimed_once(monkeypatch):
    monkeypatch.setattr(season_store, "_GCS_BUCKET", "")
    monkeypatch.setattr(season_store, "_cache", None)
    assert season_store.claim_once("2026-12-23:evening") and not season_store.claim_once("2026-12-23:evening")
    assert season_store.claim_once("2026-12-24:evening")


def test_a_storage_failure_still_sends(monkeypatch):
    def broken(_):
        raise RuntimeError
    monkeypatch.setattr(season_store, "update", broken)
    assert season_store.claim_once("x")
