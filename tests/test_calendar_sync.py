import os
import sys
from datetime import datetime

import pytest
import requests

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "adk_cycling"))
import calendar_store  # noqa: E402
import calendar_sync as cy  # noqa: E402
import season_data  # noqa: E402
import season_store  # noqa: E402

NOW = datetime(2026, 12, 24, 7, 55)  # a Thursday
ME = "me@example.com"


def ev(i, day, start, title, minutes, kind, session=""):
    return {"id": i, "date": day, "start": start, "title": title, "minutes": minutes, "kind": kind, "session": session, "cal": "primary", "cal_name": ""}


def se(day, kind, title, minutes, sid=None):
    return {"id": sid or f"app-{day}-{kind}", "date": day, "kind": kind, "title": title, "minutes": minutes, "how": "Gently."}


def diff(events, sessions, done=(), gone=(), busy=None, skip=(), now=NOW, loose=()):
    busy = busy or {}
    for e in events:
        busy.setdefault(e["date"], []).append((e["id"], cy._mins(e["start"]), cy._mins(e["start"]) + e["minutes"]))
    return cy.changes(now, events, sessions, set(done), list(gone), busy, list(skip), list(loose))


RUN_EV = ev("r", "2026-12-29", "17:30", "Easy run, 30 min", 30, "run")
RUN = se("2026-12-29", "run", "Easy run", 30)


def test_nothing_to_ask_when_it_matches():
    assert diff([RUN_EV], [RUN]) == []
    assert diff([{**RUN_EV, "minutes": 35, "start": "06:15"}], [RUN]) == []  # their own time and a small stretch are theirs


def test_a_new_week_moves_what_is_there_and_fills_the_gap():
    events = [ev("a", "2026-12-28", "10:00", "Strength, 20 min", 20, "strength", "app-2026-12-28-strength"), ev("b", "2026-12-29", "17:30", "Easy ride, 50 min", 50, "ride"),
              ev("c", "2026-12-30", "17:30", "Strength, 20 min", 20, "strength", "app-2026-12-30-strength"), ev("d", "2026-12-31", "12:30", "Easy run, 30 min", 30, "run")]
    plan = [RUN, se("2026-12-29", "strength", "Strength, 20 min", 20), se("2026-12-30", "ride", "Easy ride", 50),
            se("2026-12-31", "run", "Easy run", 30), se("2026-12-31", "strength", "Strength, 20 min", 20)]
    got = {(r["op"], r["to"]["kind"], r["to"]["date"], r["start"]) for r in diff(events, plan)}
    assert got == {("move", "strength", "2026-12-29", "17:30"),   # was 10:00 on a bank holiday, which is no use on a work day
                   ("add", "run", "2026-12-29", "12:30"), ("move", "ride", "2026-12-30", "17:30"), ("move", "strength", "2026-12-31", "17:30")}


def test_gaps_alone_are_not_a_reason_to_ask():
    two = [RUN_EV, ev("s", "2026-12-30", "17:30", "Strength, 20 min", 20, "strength")]
    plan = [RUN, se("2026-12-30", "strength", "Strength, 20 min", 20), se("2026-12-31", "run", "Easy run", 30)]
    assert diff(two, plan) == []


def test_a_bad_night_takes_today_off_and_pain_swaps_it():
    today = ev("t", "2026-12-24", "12:30", "Easy run, 30 min", 30, "run")
    assert [(r["op"], r["event"]["id"]) for r in diff([today], [])] == [("remove", "t")]
    r, = diff([today], [se("2026-12-24", "ride", "Easy ride", 30, "app-2026-12-24-run")])
    assert r["op"] == "change" and r["renamed"] and "Was Easy run" in cy.shown(r)["text"] and cy.shown(r)["start"] == ""


def test_a_finished_or_started_session_is_left_alone():
    today = ev("t", "2026-12-24", "07:30", "Easy run, 30 min", 30, "run")
    assert diff([today], []) == [] and diff([{**today, "start": "18:00"}], [], done={"run"}) == []
    assert diff([ev("p", "2026-12-22", "18:00", "Easy run", 30, "run")], []) == []


def test_events_past_the_two_weeks_are_not_cancelled():
    assert diff([ev("far", "2027-01-09", "10:00", "Long ride, 44 km", 110, "ride")], [RUN]) == []


def test_one_they_deleted_stays_deleted():
    events = [ev("b", "2026-12-30", "17:30", "Easy ride, 50 min", 50, "ride"), ev("s", "2026-12-31", "17:30", "Strength, 20 min", 20, "strength")]
    plan = [RUN, se("2026-12-31", "ride", "Easy ride", 50), se("2026-12-31", "strength", "Strength, 20 min", 20)]
    assert {r["op"] for r in diff(events, plan)} == {"move", "add"}
    assert {r["op"] for r in diff(events, plan, gone=[RUN_EV])} == {"move"}


def test_turned_down_is_not_asked_again_but_a_different_change_is():
    first, = diff([RUN_EV], [{**RUN, "date": "2026-12-30"}])
    assert diff([RUN_EV], [{**RUN, "date": "2026-12-30"}], skip=[first["id"]]) == []
    assert len(diff([RUN_EV], [{**RUN, "date": "2026-12-31"}], skip=[first["id"]])) == 1


def test_a_moved_session_works_around_dinner():
    dinner = {"2026-12-30": [("x", 17 * 60, 18 * 60 + 2)]}
    assert diff([RUN_EV], [{**RUN, "date": "2026-12-30"}], busy=dinner)[0]["start"] == "18:05"
    packed = {"2026-12-30": [("x", 17 * 60, 23 * 60)]}
    assert diff([RUN_EV], [{**RUN, "date": "2026-12-30"}], busy=packed)[0]["start"] == "17:30"


@pytest.mark.parametrize("title,sid,kind", [("Strength, 20 min", "", "strength"), ("Easy run", "", "run"), ("Long ride, 44 km", "", "ride"), ("Hard ride, 5 × 3 min", "", "ride"),
                                            ("Quicker run, 6 × 1 min", "", "run"), ("Threshold", "app-2026-12-29-ride", "ride"), ("Group ride with Sam", "", None),
                                            ("Dinner with Mum", "", None), ("Run errands", "", None)])
def test_only_training_is_followed(title, sid, kind):
    assert cy.kind_of(title, sid) == kind


# ── With a calendar behind it ──

class Google:
    def __init__(self, items):
        self.items, self.calls, self.broken = items, [], set()

    def __call__(self, email, method, path, **kw):
        self.calls.append((method, path.rsplit("/", 1)[-1], kw.get("json")))
        if method == "GET":
            return {"items": self.items}
        if method in self.broken:
            res = requests.Response()
            res.status_code = 500
            raise requests.HTTPError(response=res)
        return {}


def item(i, day, start, end, title):
    return {"id": i, "summary": title, "start": {"dateTime": f"{day}T{start}:00Z"}, "end": {"dateTime": f"{day}T{end}:00Z"}}


@pytest.fixture
def app(monkeypatch):
    g = Google([item("r", "2026-12-29", "17:30", "18:00", "Easy run, 30 min"), item("theirs", "2026-12-30", "17:00", "18:00", "Pub")])
    empty = lambda first: [{"date": f"2026-12-{first + i}" if first + i < 32 else f"2027-01-0{first + i - 31}", "items": []} for i in range(7)]
    day = {"date": "2026-12-24", "has_plan": True, "week": {"days": empty(21)}, "next_week": {"days": empty(28)}}
    day["next_week"]["days"][2]["items"] = [{"id": "app-2026-12-30-run", "state": "suggested", "sport": "run", "title": "Easy run", "minutes": 30, "how": "Gently."}]
    monkeypatch.setattr(season_store, "_GCS_BUCKET", "")
    monkeypatch.setattr(season_store, "_cache", {"races": [], "body_log": {}, "week": {}, "calendar": {"events": {
        "r": {"kind": "run", "date": "2026-12-29", "session": "app-2026-12-29-run", "cal": "primary", "cal_name": ""}}}})
    monkeypatch.setattr(season_data, "now_local", lambda: NOW)
    monkeypatch.setattr(season_data, "get_today", lambda: day)
    monkeypatch.setattr(calendar_store, "call", g)
    monkeypatch.setattr(calendar_store, "default_calendar", lambda: dict(calendar_store.MAIN))
    g.day = day
    return g


def test_looking_changes_nothing_and_confirming_moves_the_same_event(app):
    row, = cy.pending(ME)["rows"]
    assert row["start"] == "18:00" and row["title"] == "Easy run, 30 min" and {c[0] for c in app.calls} == {"GET"}
    assert cy.apply(ME, {row["id"]: "19:15"}, []) == {"changed": 1, "failed": 0}
    method, event, body = app.calls[-1]
    assert (method, event) == ("PATCH", "r") and body["start"]["dateTime"] == "2026-12-30T19:15:00" and "description" not in body
    assert season_store.load()["calendar"]["events"]["r"]["session"] == "app-2026-12-30-run"


def test_an_out_of_date_answer_is_refused(app):
    row, = cy.pending(ME)["rows"]
    app.day["next_week"]["days"][2]["items"] = []
    with pytest.raises(ValueError, match="changed again"):
        cy.apply(ME, {row["id"]: ""}, [])
    assert {c[0] for c in app.calls} == {"GET"}


def test_a_failed_change_is_counted_and_asked_again(app):
    row, = cy.pending(ME)["rows"]
    app.broken = {"PATCH"}
    assert cy.apply(ME, {row["id"]: ""}, []) == {"changed": 0, "failed": 1}
    assert [r["id"] for r in cy.pending(ME)["rows"]] == [row["id"]]


def test_only_events_the_app_added_are_ever_removed(app):
    app.day["next_week"]["days"][2]["items"] = []
    row, = cy.pending(ME)["rows"]
    assert cy.apply(ME, {row["id"]: ""}, [])["changed"] == 1
    assert [c[:2] for c in app.calls if c[0] == "DELETE"] == [("DELETE", "r")]
    assert season_store.load()["calendar"]["events"] == {}


def test_what_a_finished_garmin_plan_left_behind_goes(app, monkeypatch):
    import plan_store
    monkeypatch.setattr(plan_store, "load", lambda: {"active": False, "plan_id": "garmin-1", "sessions": []})
    season_store._cache["calendar"]["events"]["r"]["session"] = "garmin-1-2026-12-29"
    app.day.update(has_plan=False)
    app.day["next_week"]["days"][2]["items"] = []
    row, = cy.pending(ME)["rows"]
    assert row["op"] == "remove" and row["ticked"]


def test_old_training_nobody_noted_is_offered_unticked(app):
    mine = {"organizer": {"self": True}}
    app.items += [{**item("old", "2026-12-28", "09:00", "10:30", "Steady ride"), **mine}, {**item("w", "2026-12-28", "19:00", "20:00", "Easy run with Sam"), **mine, "attendees": [{"email": "s@example.com"}]},
                  {**item("club", "2026-12-29", "19:00", "20:00", "Long run"), **mine, "recurringEventId": "x"}, item("shared", "2026-12-29", "09:00", "10:00", "Easy run")]
    rows = {r["title"]: r for r in cy.pending(ME)["rows"]}
    assert set(rows) == {"Easy run, 30 min", "Steady ride"} and not rows["Steady ride"]["ticked"]
    cy.apply(ME, {rows["Easy run, 30 min"]["id"]: ""}, [rows["Steady ride"]["id"]])
    assert not any(c[0] == "DELETE" for c in app.calls)
    assert "Steady ride" not in {r["title"] for r in cy.pending(ME)["rows"]}  # left once, left for good


def test_old_training_can_be_taken_off(app):
    app.items.append({**item("old", "2026-12-28", "09:00", "10:30", "Z2 Endurance Ride, 90 min"), "organizer": {"self": True}})
    row = next(r for r in cy.pending(ME)["rows"] if not r["ticked"])
    assert cy.apply(ME, {row["id"]: ""}, [])["changed"] == 1 and app.calls[-1][:2] == ("DELETE", "old")


def test_an_unnoted_event_that_matches_the_plan_is_left_and_not_doubled():
    mine = ev("m", "2026-12-29", "08:00", "Easy run", 30, "run")
    two = [ev("b", "2026-12-30", "17:30", "Easy ride, 50 min", 50, "ride"), ev("s", "2026-12-31", "17:30", "Strength, 20 min", 20, "strength")]
    plan = [RUN, se("2026-12-31", "ride", "Easy ride", 50), se("2026-12-31", "strength", "Strength, 20 min", 20)]
    assert [r["op"] for r in diff(two, plan, loose=[mine])] == ["move"]
    assert [r["event"]["id"] for r in diff([RUN_EV], [RUN], loose=[mine])] == ["m"]  # a double


@pytest.mark.parametrize("title,kind", [("Z2 Endurance Ride — 2hr", "ride"), ("Steady ride", "ride"), ("Zwift cycling session", "ride"), ("Ride to the airport", None), ("Run errands", None), ("Training course", None)])
def test_what_looks_like_training(title, kind):
    assert cy.looks_like_training(title) == kind


def test_a_garmin_plan_that_could_not_be_read_cancels_nothing(app, monkeypatch):
    import plan_store
    monkeypatch.setattr(plan_store, "load", lambda: {"active": True, "plan_id": "garmin-1", "sessions": []})
    season_store._cache["calendar"]["events"]["r"]["session"] = "garmin-1-2026-12-29"
    app.day["next_week"]["days"][2]["items"] = []
    app.day["has_plan"] = False
    assert cy.pending(ME)["rows"] == []


def test_not_now(app):
    cy.dismiss([r["id"] for r in cy.pending(ME)["rows"]])
    assert cy.pending(ME)["rows"] == []


def test_no_calendar_no_prompt(app, monkeypatch):
    def off(*a, **k):
        raise calendar_store.NotConnected()
    monkeypatch.setattr(calendar_store, "call", off)
    assert cy.pending(ME) == {"rows": []}


def test_adding_from_the_chat_is_noted(app, monkeypatch):
    import coach_actions as ca
    monkeypatch.setattr(calendar_store, "create_event_for_session", lambda *a, event_id="", **k: {"ok": True, "event_id": event_id})
    import season_data
    s = {"id": "app-2026-12-31-run", "date": "2026-12-31", "kind": "run", "title": "Easy run", "minutes": 30, "how": ""}
    monkeypatch.setattr(season_data, "fit_event", lambda *a: {"session": s, "changes": []})
    offer = ca.offer_calendar("Easy run", "2026-12-31", "12:30", 30, session_id="app-2026-12-31-run")
    ca.run(ME, offer)
    ca.run(ME, ca.offer_calendar("Dinner", "2026-12-31", "19:30", 90))
    noted = season_store.load()["calendar"]["events"]
    assert noted[offer["id"]]["session"] == "app-2026-12-31-run" and len(noted) == 2


# ── Filling a week ──

OLD = [ev(i, d, "17:30", "Endurance run", 45, "run") for i, d in (("a", "2026-12-28"), ("b", "2027-01-01"), ("c", "2027-01-03"))]
WEEK = [RUN, se("2026-12-30", "strength", "Strength, 20 min", 20), se("2027-01-02", "ride", "Easy ride", 50)]


def test_taking_old_training_off_offers_the_new_sessions_too():
    rows = diff([], WEEK, loose=OLD)
    assert [r["op"] for r in rows].count("remove") == 3
    assert {r["to"]["date"] for r in rows if r["op"] == "add"} == {"2026-12-29", "2026-12-30", "2027-01-02"}


def test_filling_a_week_offers_only_what_it_is_missing():
    fill = datetime(2026, 12, 28).date()
    ask = lambda events=(), loose=(), gone=(), skip=(): cy.changes(NOW, list(events), WEEK + [se("2026-12-26", "run", "Easy run", 30)], set(), list(gone), {}, list(skip), list(loose), fill)
    everything = ask()
    assert {r["op"] for r in everything} == {"add"} and [r["to"]["date"] for r in everything] == ["2026-12-29", "2026-12-30", "2027-01-02"]
    assert len(ask(skip=[r["id"] for r in everything], gone=[RUN_EV])) == 3  # asking for them beats an earlier no
    assert len(ask(events=[RUN_EV])) == 2 and len(ask(loose=[RUN_EV])) == 2


def test_an_empty_week_can_be_added_once(app, monkeypatch):
    app.items.clear()
    season_store._cache["calendar"]["events"].clear()
    made = []

    def create(email, session, start_time, event_id, calendar_id):
        made.append((session["date"], start_time))
        app.items.append(item(event_id, session["date"], start_time, "18:00", session["title"]))
        return {"ok": True, "event_id": event_id}
    monkeypatch.setattr(calendar_store, "create_event_for_session", create)
    assert cy.pending(ME)["rows"] == []
    row, = cy.pending(ME, True)["rows"]
    assert cy.apply(ME, {row["id"]: "17:30"}, [], True) == {"changed": 1, "failed": 0} and made == [("2026-12-30", "17:30")]
    assert cy.pending(ME, True)["rows"] == []
    with pytest.raises(ValueError):
        cy.apply(ME, {row["id"]: "17:30"}, [], True)
    assert len(made) == 1


def test_asking_to_add_without_a_calendar_says_so(app, monkeypatch):
    def off(*a, **k):
        raise calendar_store.NotConnected()
    monkeypatch.setattr(calendar_store, "call", off)
    with pytest.raises(calendar_store.NotConnected):
        cy.pending(ME, True)


def test_the_agenda_finds_rides_however_they_got_there(monkeypatch):
    at = lambda i, title, start, end="09:00", day="2026-12-25": {"id": i, "summary": title, "start": {"dateTime": f"{day}T{start}:00Z"}, "end": {"dateTime": f"{day}T{end}:00Z"}}
    data = {"primary": [at("a", "Cycle", "07:15"), at("b", "Dry run with client", "08:00"), at("c", "Cycle to work", "06:30"), {"id": "d", "summary": "Long ride", "start": {"date": "2026-12-25"}, "end": {}},
                        at("n", "Renamed by them", "06:00")], "sport": [at("e", "Easy ride", "08:00")], "team": None}
    def call(email, method, path, params=None):
        got = next(v for k, v in data.items() if f"/{k}/" in path)
        if got is None:
            raise RuntimeError("no")
        return {"items": got}
    monkeypatch.setattr(season_data, "today_local", lambda: NOW.date())
    monkeypatch.setattr(calendar_store, "call", call)
    monkeypatch.setattr(calendar_store, "default_calendar", lambda: {"id": "primary", "name": ""})
    monkeypatch.setattr(calendar_store, "calendars", lambda e: [{"id": k, "name": k, "writable": True} for k in data])
    # Noted for another day, before they dragged it to this one
    monkeypatch.setattr(cy, "_known", lambda e: {"events": {"n": {"session": "app-1", "kind": "ride", "date": "2026-12-23", "cal": "primary"}}, "skip": []})
    got = {e["title"]: e for e in cy.agenda(ME)}
    assert set(got) == {"Cycle", "Cycle to work", "Renamed by them", "Easy ride"}
    assert got["Cycle"]["at"] == 435 and got["Cycle"]["minutes"] == 105 and got["Cycle to work"]["work"]
    assert got["Renamed by them"]["session"] == "app-1" and got["Renamed by them"]["ours"] and not got["Easy ride"]["sure"]
    data["primary"] = None
    with pytest.raises(RuntimeError):  # couldn't look, which isn't the same as nothing there
        cy.agenda(ME)
