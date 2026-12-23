import os
import sys
from datetime import datetime

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "adk_cycling"))
import agent  # noqa: E402
import coach_actions as ca  # noqa: E402
import coach_cards  # noqa: E402
import plan_store  # noqa: E402
import season_data  # noqa: E402
import session_store  # noqa: E402

RIDE = {"id": "g-1", "date": "2026-12-23", "title": "Steady ride", "session_type": "endurance", "status": "pending", "target_duration_min": 92, "target_load": 60}


@pytest.fixture
def plan(monkeypatch):
    box = {"active": True, "sessions": [dict(RIDE)]}
    monkeypatch.setattr(plan_store, "load", lambda: {**box, "sessions": [dict(s) for s in box["sessions"]]})
    monkeypatch.setattr(plan_store, "save", box.update)
    return box


@pytest.mark.parametrize("text", ["Go easy.\n\n```next\n- What pace?\n2. Move it\n```", "Go easy.\n\nnext\nWhat pace?\nMove it", "Go easy.\n```next\nWhat pace?\nMove it"])
def test_follow_ups_come_off_the_answer_however_they_are_written(text):
    assert agent._split_next(text) == ("Go easy.", ["What pace?", "Move it"])


def test_the_word_next_in_an_answer_is_left_alone():
    said = "Your next run is Friday.\nWhat comes next\nis up to you."
    assert agent._split_next(said) == (said, [])


def test_an_offer_changes_nothing_until_it_is_run(plan):
    offer = ca.offer_session_change("2026-12-23", minutes=40)
    assert (offer["title"], offer["state"]) == ("Steady ride, 40 min", "open")
    assert plan["sessions"][0]["target_duration_min"] == 92
    assert ca.run("me@example.com", offer) == "Plan changed"
    assert plan["sessions"][0]["target_duration_min"] == 40


def test_a_rest_day_has_no_length_and_can_be_undone(plan):
    offer = ca.offer_session_change("2026-12-23", "Rest day", 92)
    assert offer["title"] == "Rest day"
    ca.run("me@example.com", offer)
    s = plan["sessions"][0]
    assert (s["session_type"], s["target_duration_min"], s["adjusted"]) == ("rest", None, True)
    ca.run("me@example.com", ca.offer_session_change("2026-12-23", "Easy spin", 30))
    assert (plan["sessions"][0]["session_type"], plan["sessions"][0]["target_duration_min"]) == ("custom", 30)


def test_offers_that_cannot_work_say_why(plan):
    for bad in (lambda: ca.offer_session_change("2026-12-25", minutes=30), lambda: ca.offer_calendar("Run", "2026-12-26", "9 o'clock", 30),
                lambda: ca.offer_sore_spot("elbow", 5), lambda: ca.offer_food("Air", 0, 0)):
        with pytest.raises(ValueError):
            bad()


def test_a_calendar_that_is_not_connected_is_not_reported_as_done(monkeypatch):
    import calendar_store
    monkeypatch.setattr(calendar_store, "create_event_for_session", lambda *a, **k: {"ok": False, "not_connected": True})
    with pytest.raises(ValueError, match="isn't connected"):
        ca.run("me@example.com", ca.offer_calendar("Easy run", "2026-12-26", "09:00", 30))


def test_todays_imported_food_only_counts_once_the_day_is_over(monkeypatch):
    for hour, counts_to in ((0, "2026-12-22"), (19, "2026-12-22"), (20, "2026-12-23")):
        monkeypatch.setattr(season_data, "now_local", lambda: datetime(2026, 12, 23, hour, 5))
        assert f"date <= '{counts_to}'" in season_data.food_days()


def test_unknown_charts_are_refused():
    with pytest.raises(ValueError):
        coach_cards.chart(["password"], 30)


def test_photo_paths_cannot_leave_their_folder():
    import chat_photos
    with pytest.raises(ValueError):
        chat_photos._folder("me@example.com", "../../sessions")
    assert chat_photos.load("me@example.com", "abcdefgh", "../x") is None


def test_a_conversation_keeps_its_cards_and_their_state(monkeypatch):
    store = {}

    class Blob:
        def __init__(self, n): self.n = n
        def exists(self): return self.n in store
        def download_as_text(self): return store[self.n]
        def upload_from_string(self, d, **k): store[self.n] = d

    monkeypatch.setattr(session_store, "_get_client", lambda: (None, type("B", (), {"blob": lambda s, n: Blob(n)})()))
    card = {"id": "a", "type": "action", "title": "Log it", "detail": "x", "button": "Log it", "state": "open"}
    session_store.append_exchange("me@example.com", "s-1", [{"role": "user", "content": "", "photos": ["p"]}, {"role": "assistant", "content": "Ok", "cards": [card], "next": []}])
    session_store.update_card("me@example.com", "s-1", {**card, "state": "done", "result": "Logged"})
    saved = session_store.load_session("me@example.com", "s-1")
    assert saved["title"] == "Photo" and saved["messages"][1]["cards"][0]["state"] == "done" and "next" not in saved["messages"][1]
    assert "Logged" in session_store.get_restore_context("me@example.com", "s-1")


def test_nothing_is_suggested_on_a_rest_day_you_chose():
    import duathlon as du
    from datetime import date
    today = date(2026, 12, 21)
    rest = {**RIDE, "date": "2026-12-23", "session_type": "rest", "title": "Rest day", "adjusted": True}
    before = {s["date"] for s in du.fill_week(today, "foundation", [], [], [])["suggestions"]}
    after = {s["date"] for s in du.fill_week(today, "foundation", [rest], [], [])["suggestions"]}
    assert "2026-12-23" in before and "2026-12-23" not in after and after
