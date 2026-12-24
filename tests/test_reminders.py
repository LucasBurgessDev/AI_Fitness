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


def test_the_sessions_weather_note_is_in_the_reminder():
    assert "indoors" in r.training(day(sessions=[{**RUN, "sport": "ride", "note": "Wet most of the day, so do this indoors."}]), log())[1]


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


# ── Did the phone show it? ──

def test_an_unconfirmed_reminder_goes_again_three_times_at_most():
    sent = {"at": "2026-12-24T21:00:00+00:00"}
    at = lambda h, m: datetime.fromisoformat(f"2026-12-24T{h:02d}:{m:02d}:00+00:00")
    assert [r.next_try(at(21, m), {**sent, "tries": t}) for m, t in ((5, 0), (10, 0), (15, 1), (30, 1), (35, 2))] == [0, 1, 0, 2, 0]
    assert r.next_try(at(22, 0), {**sent, "tries": 2}) == 3 and r.next_try(at(22, 5), {**sent, "tries": 3}) == 0
    assert r.next_try(at(23, 0), sent) == 0  # too late in the evening to be useful
    assert r.next_try(at(21, 10), {**sent, "seen": "2026-12-24T21:00:02+00:00"}) == 0


def _evening(monkeypatch, filled_in=False):
    """Runs the reminders at a time, against memory, and returns what was sent."""
    import asyncio
    for name in ("GOOGLE_CLIENT_ID", "GOOGLE_CLIENT_SECRET", "ALLOWED_EMAIL", "SECRET_KEY"):
        monkeypatch.setenv(name, os.environ.get(name, "x"))
    monkeypatch.chdir(os.path.join(os.path.dirname(__file__), "..", "adk_cycling"))
    import app
    import season_data
    monkeypatch.setattr(season_store, "_GCS_BUCKET", "")
    monkeypatch.setattr(season_store, "_cache", None)
    sent, state = [], {"done": filled_in}
    monkeypatch.setattr(season_data, "get_next", lambda email: {**day(), "log": log(evening=state["done"], food_today=state["done"])})
    monkeypatch.setattr(app, "_send_push_to_subs", lambda *a, push_id="", **k: sent.append(push_id) or 1)

    def at(h, m):
        now = datetime.fromisoformat(f"2026-12-24T{h:02d}:{m:02d}:00+00:00")
        asyncio.run(app._send_daily_reminders("me@example.com", [{}], "", {"evening_checkin_enabled": True, "evening_checkin_time": "21:00"}, now))
        return len(sent)
    return at, sent, state


def test_no_repeats_until_this_phone_is_known_to_confirm(monkeypatch):
    at, sent, _ = _evening(monkeypatch)
    assert [at(21, 0), at(21, 5), at(21, 10), at(21, 30)] == [1, 1, 1, 1]
    assert sent == ["2026-12-24:me@example.com:evening_checkin"]


def test_repeats_stop_when_shown_or_done(monkeypatch):
    at, sent, state = _evening(monkeypatch)
    season_store.note_push("x", at="2026-12-24T08:00:00+00:00", seen="2026-12-24T08:00:01+00:00")
    assert [at(21, 0), at(21, 5), at(21, 10), at(21, 15)] == [1, 1, 2, 2]
    season_store.note_push(sent[0], seen="2026-12-24T21:16:00+00:00")
    assert at(21, 30) == 2
    at, sent, state = _evening(monkeypatch)
    season_store.note_push("x", at="2026-12-24T08:00:00+00:00", seen="2026-12-24T08:00:01+00:00")
    at(21, 0)
    state["done"] = True
    assert at(21, 10) == 1
