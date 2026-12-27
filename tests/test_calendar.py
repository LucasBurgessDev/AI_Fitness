import os
import sys

import pytest
import requests

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "adk_cycling"))
import calendar_store as cs  # noqa: E402

ME = "me@example.com"
RUN = {"title": "Easy run", "date": "2026-12-28", "target_duration_min": 30}


class Google:
    """Answers each request with the next of `answers`: a status, or an error to raise."""
    def __init__(self, *answers):
        self.answers, self.sent = list(answers), []

    def request(self, method, url, **kwargs):
        self.sent.append(kwargs.get("json"))
        answer = self.answers.pop(0) if self.answers else 200
        if isinstance(answer, Exception):
            raise answer
        res = requests.Response()
        res.status_code, res._content = answer, b"{}"
        return res


@pytest.fixture
def google(monkeypatch):
    def use(*answers):
        g = Google(*answers)
        monkeypatch.setattr(cs, "_session", lambda email: g)
        return g
    return use


def test_a_dropped_connection_is_tried_again_without_adding_twice(google):
    g = google(requests.ConnectionError(), 409)  # the first try did get through
    assert cs.create_event_for_session(ME, RUN, "09:00", "abc123") == {"ok": True, "event_id": "abc123"}
    assert [e["id"] for e in g.sent] == ["abc123", "abc123"]
    assert g.sent[0]["start"]["dateTime"] == "2026-12-28T09:00:00" and g.sent[0]["end"]["dateTime"] == "2026-12-28T09:30:00"


def test_a_refusal_is_not_reported_as_added(google):
    google(403)
    r = cs.create_event_for_session(ME, RUN)
    assert not r["ok"] and not r["not_connected"]
    google(requests.Timeout(), requests.Timeout())
    assert not cs.create_event_for_session(ME, RUN)["ok"]


def test_withdrawn_access_says_not_connected(google):
    from google.auth.exceptions import RefreshError
    google(RefreshError("gone"), RefreshError("gone"))
    assert cs.create_event_for_session(ME, RUN)["not_connected"]


def test_several_keep_their_order_and_one_failure_does_not_stop_the_rest(monkeypatch):
    monkeypatch.setattr(cs, "create_event_for_session", lambda email, s, **k: {"ok": s != 2, "event_id": s})
    assert [(r["event_id"], r["ok"]) for r in cs.create_events(ME, [1, 2, 3])] == [(1, True), (2, False), (3, True)]


def test_a_saved_token_with_no_expiry_is_renewed_not_sent_stale(monkeypatch):
    import json
    from google.cloud import storage

    class Store:
        def __getattr__(self, name):
            return lambda *a, **k: self

        def download_as_text(self):
            return json.dumps({"token": "old", "refresh_token": "r", "client_id": "c", "client_secret": "s"})
    monkeypatch.setattr(cs, "_GCS_BUCKET", "b")
    monkeypatch.setattr(storage, "Client", Store)
    assert cs.load_tokens(ME).expired


# ── More than one calendar ──
LIST = [{"id": "w1@group", "summary": "Womble", "accessRole": "writer"}, {"id": ME, "summary": ME, "primary": True, "accessRole": "owner"},
        {"id": "h1", "summary": "UK Holidays", "accessRole": "reader"}, {"id": "k1", "summary": "Work trips", "summaryOverride": "Trips", "accessRole": "owner"},
        {"id": "k2", "summary": "Family trips", "accessRole": "owner"}]


@pytest.fixture
def shared(monkeypatch):
    sent = []

    def call(email, method, path, **kwargs):
        sent.append((method, path))
        if "calendarList" in path:
            return {"items": LIST}
        if method == "GET" and "k2" in path:
            raise requests.ConnectionError()
        day = "28" if "w1" in path else "29"
        return {"items": [{"id": "e" + day, "summary": "Dinner", "start": {"dateTime": f"2026-12-{day}T19:00:00Z"}}]} if method == "GET" else {}
    monkeypatch.setattr(cs, "call", call)
    monkeypatch.setattr(cs, "_lists", {})
    monkeypatch.setattr(cs, "default_calendar", lambda: dict(cs.MAIN))
    import season_data
    monkeypatch.setattr(season_data, "fit_event", lambda *a: None)
    return sent


def test_an_event_goes_on_the_calendar_they_named(shared):
    import coach_actions as ca
    card = ca.offer_calendar("Long ride", "2026-12-28", "09:00", 90, calendar="womble", email=ME)
    assert card["detail"].endswith("on Womble") and card["button"] == "Add to Womble"
    assert ca.run(ME, card) == "Added to Womble"
    assert shared[-1] == ("POST", "/calendars/w1%40group/events")
    # offers saved before this existed, and ones with no name, use the usual calendar
    old = ca.offer_calendar("Easy run", "2026-12-28", "09:00", 30)
    assert old["button"] == "Add to calendar"
    del old["args"]["calendar_id"], old["args"]["calendar_name"]
    assert ca.run(ME, old) == "Added to your calendar" and shared[-1] == ("POST", "/calendars/primary/events")


def test_the_usual_calendar_comes_from_settings(shared, monkeypatch):
    import coach_actions as ca
    monkeypatch.setattr(cs, "default_calendar", lambda: {"id": "w1@group", "name": "Womble"})
    ca.run(ME, ca.offer_calendar("Easy run", "2026-12-28", "09:00", 30))
    assert shared == [("POST", "/calendars/w1%40group/events")]
    assert ca.offer_calendar("Easy run", "2026-12-28", "09:00", 30, calendar="main", email=ME)["args"]["calendar_id"] == "primary"


@pytest.mark.parametrize("name, says", [("Holidays", "not add to it"), ("trip", "Ask which"), ("Badger", "no calendar called")])
def test_a_calendar_that_will_not_do_says_why(shared, name, says):
    with pytest.raises(ValueError, match=says):
        cs.find_calendar(ME, name)


def test_clashes_are_looked_for_on_every_calendar_they_can_edit(shared):
    events, unread = cs.upcoming(ME, 14)
    assert [e["calendar"] for e in events] == ["Womble", "Main calendar", "Trips"]
    assert unread == ["Family trips"]
    assert not any("h1" in path for _, path in shared)


def test_the_coach_can_name_a_calendar():
    from google.adk.tools import FunctionTool
    import coach_tools
    text = str(FunctionTool(func=coach_tools.calendar_offer(ME))._get_declaration())
    assert "offer_calendar_event" in text and "calendar" in text and "start_time" in text
