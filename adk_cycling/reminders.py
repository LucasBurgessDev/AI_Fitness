"""
What each reminder should say, or None when there's nothing worth buzzing a phone about.
Pure: `day` is season_data.get_next(), `log` what's been filled in today.
"""
from __future__ import annotations

from datetime import date, datetime
from typing import Any, Optional

GRACE_MIN = 20  # the scheduler runs every five minutes and can be late
TRY_AGAIN = (10, 30, 60)  # minutes after the first, while the phone hasn't said it showed it
Message = Optional[tuple]  # title, body, url, and optionally more for the notification, such as buttons


def due(now: datetime, at: Optional[str]) -> bool:
    """From the chosen time until GRACE_MIN later. Sending once is season_store.claim_once's job."""
    try:
        h, m = str(at).split(":")
        late = now.hour * 60 + now.minute - (int(h) * 60 + int(m))
    except ValueError:
        return False
    return 0 <= late < GRACE_MIN


def next_try(now: datetime, push: dict[str, Any]) -> int:
    """Which repeat of an unconfirmed reminder is due, or 0. The server only knows that
    Google took it; the phone reports back when it has actually put it on the screen."""
    if push.get("seen"):
        return 0
    late = (now - datetime.fromisoformat(push["at"])).total_seconds() / 60
    n = sum(late >= m for m in TRY_AGAIN)
    return n if n > push.get("tries", 0) and late < TRY_AGAIN[-1] + GRACE_MIN else 0


def _because(day: dict[str, Any]) -> str:
    text = day["readiness"].get("because") or ""
    return f"{text} " if text else ""


def morning(day: dict[str, Any], log: dict[str, Any]) -> Message:
    if log["morning"]:
        return None
    return "Morning check-in 🌅", f"{_because(day)}How do you feel? It settles today's plan.", "/checkin?t=morning"


def training(day: dict[str, Any], log: dict[str, Any]) -> Message:
    ready = day["readiness"]
    if ready["verdict"] == "rest":
        return f"{ready['headline']} 🛌", ready["advice"], "/training"
    todo = [s for s in day["sessions"] if s.get("status") != "completed"] + day["extras"]
    if not todo:
        return None
    first = todo[0]
    mins = first.get("target_duration_min") or first.get("minutes")
    title = first["title"] + (f", {mins} min" if mins and " min" not in first["title"] else "")
    body = _because(day) if ready["verdict"] in ("go", "ease") else ""
    body += first.get("note") or ("Keep this one easy." if ready["verdict"] == "ease" else "")
    if len(todo) > 1:
        body = f"{body.strip()} Then: {todo[1]['title']}."
    return title, body.strip() or "Tap for the details.", "/training"


def evening(day: dict[str, Any], log: dict[str, Any]) -> Message:
    if log["evening"]:
        if log["food_today"]:
            return None
        return "Log today's food 🍽️", "The last thing for today. A rough total still counts.", "/calories"
    did = [d["title"] for d in day["done"]]
    start = f"{did[0]} done, nice work. " if did else ""
    ask = "How did today go?" if log["food_today"] else "How did today go, and what did you eat?"
    return "Evening check-in 🌙", start + ask, "/checkin?t=evening"


def week_plan(day: dict[str, Any], log: dict[str, Any]) -> Message:
    if day.get("week_planned"):
        return None
    riding = [f"{date.fromisoformat(d['date']):%A}" for d in day["next_week"]["days"] if any(i["state"] == "commute" for i in d["items"])]
    ask = f"Cycling to work on {', '.join(riding[:-1])}{' and ' if riding[1:] else ''}{riding[-1]}?" if riding else "Cycling to work at all next week?"
    return "Plan your week 🗓️", f"{ask} Add that and anything else that's on, and your training fits around it.", "/training/week"


def injury(day: dict[str, Any], log: dict[str, Any]) -> Message:
    """Once a day while something's being tracked, if there's anything left to do about it."""
    todo = [(i, a) for i in day.get("injuries", []) + day.get("injuries_watched", []) for a in i["actions"] if a["kind"] != "physio"]
    if not todo:
        return None
    i, first = todo[0]
    then = [a["title"] for _, a in todo[1:]]
    body = first["why"] + (f" Then: {then[0]}{f' and {len(then) - 1} more' if then[1:] else ''}." if then else "")
    quick = {"score": [{"action": f"score:{i['id']}:{i['pain']}", "title": f"Still {i['pain']}"}] + ([{"action": f"score:{i['id']}:{i['pain'] - 1}", "title": f"Better, {i['pain'] - 1}"}] if i["pain"] else []),
             "check": [{"action": f"fine:{i['id']}", "title": "Still fine"}]}.get(first["kind"])
    return f"{first['title']} 🩹", body, f"/injuries#{i['id']}", {"actions": quick} if quick else {}


BUILD = {"injury": injury, "morning_checkin": morning, "training_reminder": training, "evening_checkin": evening, "week_plan": week_plan}
USUAL_TIME = {"week_plan": "18:00", "injury": "18:30"}


def is_on(key: str, settings: dict[str, Any], now: datetime) -> bool:
    """Planning the week is for Sundays, and on unless it's been switched off."""
    if key == "week_plan":
        return now.weekday() == 6 and settings.get("week_plan_enabled", True)
    return bool(settings.get(f"{key}_enabled", key == "injury"))  # that one only speaks up when there's an injury


def time_of(key: str, settings: dict[str, Any]) -> Optional[str]:
    return settings.get(f"{key}_time") or USUAL_TIME.get(key)
