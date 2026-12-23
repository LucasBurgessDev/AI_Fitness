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
    monkeypatch.setattr(cs, "create_event_for_session", lambda email, s: {"ok": s != 2, "event_id": s})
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
