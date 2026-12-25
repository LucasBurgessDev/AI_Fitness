"""
Things the coach can offer to do. Each offer is a card with a button; nothing changes
until it's tapped. What runs is the offer as it was saved, not what the page sends back.
"""
from __future__ import annotations

import logging
from datetime import date, time, timedelta
from typing import Any
from uuid import uuid4

import arrange
import duathlon as du

LOGGER = logging.getLogger(__name__)


def _offer(kind: str, title: str, detail: str, button: str, args: dict[str, Any]) -> dict:
    return {"id": uuid4().hex, "type": "action", "kind": kind, "title": title, "detail": detail, "button": button, "args": args, "state": "open"}


def _nice(iso: str) -> str:
    return date.fromisoformat(iso).strftime("%A %-d %B")


def _plan_session(session_id: str = "", day: str = "") -> dict:
    import plan_store
    plan = plan_store.load()
    if not plan.get("active"):
        raise ValueError("There's no active training plan.")
    found = [s for s in plan["sessions"] if (s["id"] == session_id if session_id else s["date"] == day and (s["session_type"] != "rest" or s.get("adjusted")))]
    if not found:
        raise ValueError("That isn't a Garmin session, so it can't be ticked off by hand. The app's own sessions tick themselves off when the watch syncs.")
    if len(found) > 1:
        raise ValueError("More than one session that day. Pass session_id: " + "; ".join(f"{s['title']} = {s['id']}" for s in found))
    return found[0]


def offer_calendar(title: str, day: str, start_time: str, minutes: int, notes: str = "", session_id: str = "",
                   calendar: str = "", email: str = "") -> dict:
    import calendar_store
    day, start = date.fromisoformat(day).isoformat(), time.fromisoformat(start_time).strftime("%H:%M")
    if not 5 <= int(minutes) <= 720:
        raise ValueError("minutes must be between 5 and 720.")
    plan_id = session_id  # so the event can follow the session when the plan changes
    if session_id.startswith(("app-", "you-")):
        session_id = ""  # only Garmin sessions keep the event's id themselves
    if session_id:
        _plan_session(session_id)
    try:
        cal = calendar_store.find_calendar(email, calendar) if calendar.strip() else calendar_store.default_calendar()
    except calendar_store.NotConnected:
        raise ValueError("Their calendar isn't connected. They need to sign out and back in.")
    main = cal["id"] == calendar_store.MAIN["id"]
    return _offer("calendar", title[:120], f"{_nice(day)}, {start}, {int(minutes)} min" + ("" if main else f", on {cal['name']}"),
                  "Add to calendar" if main or len(cal["name"]) > 24 else f"Add to {cal['name']}",
                  {"title": title[:120], "day": day, "start_time": start, "minutes": int(minutes), "notes": notes[:1000], "session_id": session_id, "plan_id": plan_id,
                   "calendar_id": cal["id"], "calendar_name": "" if main else cal["name"]})


def offer_week_changes(summary: str, changes: list[dict]) -> dict:
    """The card shows what the week becomes. Tapping makes exactly these changes, or
    nothing if the week has moved on since."""
    import season_data
    new = season_data.propose_week(changes)
    if not new["diff"] and not any(c.get("action") == "reset" for c in changes):
        raise ValueError("That wouldn't change anything.")
    card = _offer("week", summary[:90], "", "Change my week", {"changes": changes, "base": new["base"]})
    mondays = {arrange.monday_of(du._d(r["date"])).isoformat() for r in new["diff"]}
    here = [w for w in new["weeks"] if w["monday"] in mondays]
    if len(here) == 1:
        first = du._d(here[0]["monday"])
        days = [first + timedelta(days=i) for i in range(7)]
        card["days"] = [{"label": f"{d:%a}", "today": d == season_data.today_local(), "past": d < season_data.today_local(),
                         "items": [{"sport": arrange.kind_of(s), "state": "planned", "title": s["title"]} for s in new["sessions"] if s["date"] == d.isoformat()]} for d in days]
    card["rows"] = [{k: r[k] for k in ("title", "text", "value", "sport")} for r in new["diff"]][:10]
    card["warnings"] = new["warnings"][:3]
    card["note"] = " ".join(dict.fromkeys(new["notes"]))
    return card


def offer_session_done(session_id: str, note: str = "") -> dict:
    s = _plan_session(session_id)
    return _offer("session_done", f"Mark as done: {s['title']}", _nice(s["date"]), "Mark as done", {"session_id": session_id, "note": note})


def offer_food(what: str, calories: int, protein_g: int) -> dict:
    """Adds it to that day's meals on the Food page."""
    kcal, protein = int(calories), int(protein_g)
    if not (0 < kcal <= 5000 and 0 <= protein <= 400):
        raise ValueError("Those amounts don't look right.")
    import season_data
    return _offer("meal", what[:80], f"About {kcal:,} kcal and {protein} g of protein.", "Add to today's food",
                  {"kcal": kcal, "protein_g": protein, "day": season_data.today_local().isoformat()})


def offer_injury(**change: Any) -> dict:
    """Start tracking an injury, update one, or close it."""
    import injuries
    import season_data
    import season_store
    before = season_store.load().get("injuries") or []
    _, i, new = injuries.change(before, change, season_data.today_local())
    who, do = injuries.name(i), change.get("status") or "active"
    if do == "remove":
        return _offer("injury", f"Remove {who}", "Takes it out of your injuries altogether, history included.", "Remove it", change)
    if do == "healed":
        return _offer("injury", f"{who}: healed", f"After {(du._d(i['healed']) - du._d(i['started'])).days} days. Your plan goes back to normal, building running up gently.", "Mark as healed", change)
    since = f" Started {_nice(i['started'])}." if change.get("started") else ""
    return _offer("injury", f"{'Track' if new else 'Update'} {who}: {injuries.pain(i)} out of 10", f"{injuries.effect(i)}{since}", "Track it" if new else "Update it", change)


def run(email: str, action: dict) -> str:
    """Do it. Returns what happened, or raises ValueError with something to show."""
    a, kind = action["args"], action["kind"]
    if kind == "calendar":
        import calendar_store
        import plan_store
        r = calendar_store.create_event_for_session(email, {"title": a["title"], "date": a["day"], "target_duration_min": a["minutes"], "note": a["notes"]},
                                                    start_time=a["start_time"], event_id=action["id"], calendar_id=a.get("calendar_id") or "primary")
        where = a.get("calendar_name") or "your calendar"
        if r.get("not_connected"):
            raise ValueError("Your calendar isn't connected. Sign out and back in to connect it.")
        if r.get("denied"):
            raise ValueError(f"You can't add events to {where}. Its owner may have changed your access.")
        if not r.get("ok"):
            raise ValueError("Google Calendar didn't accept that. Try again.")
        import calendar_sync
        calendar_sync.record(r["event_id"], a["title"], a["day"], a.get("plan_id") or a.get("session_id") or "", a.get("calendar_id") or "", a.get("calendar_name") or "")
        if a.get("session_id"):
            try:
                plan = plan_store.load()
                plan_store.save({**plan, "sessions": [{**s, "calendar_event_id": r["event_id"]} if s["id"] == a["session_id"] else s for s in plan["sessions"]]})
            except Exception as exc:  # the event exists, so don't report a failure
                LOGGER.warning("Could not link the calendar event: %s", exc)
        return f"Added to {where}"
    if kind == "week":
        import season_data
        season_data.save_week(a["changes"], a["base"])
        import garmin_send
        garmin_send.ask()
        return "Your week is updated"
    if kind == "session_change":  # offers from before offer_week_changes existed
        import agent
        said = agent.adjust_session(a["day"], a["title"], a["minutes"], a["note"], a["session_id"])
        if not said.startswith("Updated"):
            raise ValueError(said)
        return "Plan changed"
    if kind == "session_done":
        import agent
        said = agent.mark_session_complete(a["session_id"], a["note"])
        if not said.startswith("Logged"):
            raise ValueError(said)
        return "Marked as done"
    if kind == "meal":
        import food_log
        now = food_log.save(email, a["day"], {"id": action["id"], "title": action["title"], "how": "coach",
                                              "items": [{"name": action["title"], "kcal": a["kcal"], "protein_g": a["protein_g"]}]})
        said = f"Added. {food_log.totals(now)['kcal']:,} kcal so far"
        try:
            also = next((b for b in food_log.both(email, date.fromisoformat(a["day"]), 0) if b["day"] == a["day"]), None)
        except Exception as exc:
            LOGGER.warning("MyFitnessPal check skipped: %s", exc)
            also = None
        return said + (f". MyFitnessPal also has {also['kcal']:,} for that day, which isn't counted. Sort it on the Food page" if also else "")
    if kind == "protein":  # offers from before meals could be logged here
        import season_data
        season_data.save_food(season_data.today_local().isoformat(), {"protein_g": a["protein_g"]}, add=True)
        return f"Added {a['protein_g']} g"
    if kind == "injury":
        import season_data
        saved = season_data.save_injury(a)
        import garmin_send
        garmin_send.ask()
        if a.get("status") == "remove":
            return "Removed"
        if a.get("status") == "healed":
            return "Healed" + (". Something else is still keeping running out of your plan" if "run" in saved["avoid"] else "")
        return "Saved" + (". Runs are out of your plan for now" if "run" in saved["avoid"] else "")
    if kind == "sore_spot":  # offers from before injuries were tracked
        import season_data
        import season_store
        day = season_data.today_local().isoformat()

        def mutate(data: dict) -> None:
            entry = data["body_log"].get(day) or {"legs": None, "ill": False, "niggles": [], "note": ""}
            data["body_log"][day] = {**entry, "niggles": [n for n in entry["niggles"] if n["area"] != a["area"]] + [{"area": a["area"], "pain": a["pain"]}]}
        season_store.update(mutate)
        return "Logged"
    raise ValueError("That can't be done from here.")
