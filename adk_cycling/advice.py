"""
Why a session, a race or a hard night matters and what to do about it. Pure. Shared by the
Goals card, the catch-up deck and the coach's cards, so they always say the same thing.
"""
from __future__ import annotations

import re
from typing import Any, Sequence

import duathlon as du


def steps(text: str) -> list[str]:
    """Written advice as separate things to do."""
    return [x.strip().rstrip(".") for x in re.split(r"(?<=[.!?])\s+(?=[A-Z0-9])", text or "") if x.strip()]


def in_title(s: dict) -> str:
    """The session's name in the middle of a sentence, without its details."""
    t = s["title"].split(",")[0]
    return t[0].lower() + t[1:]


def purpose(s: dict) -> str:
    """Why a session is in the plan."""
    kind, t = s.get("sport") or s.get("kind") or du.session_sport(s), s["title"].lower()
    if kind == "rehab":
        return "It rebuilds what's injured, so you get back sooner and it's less likely to return."
    if kind == "strength":
        return "A strong middle holds your form together when you're tired." if "core" in t else "Stronger legs protect your knees and shins, and help on hills."
    if kind == "brick":
        return "It teaches your legs to run straight off the bike, which is what race day asks for."
    if "run-walk" in t:
        return "Short runs with walks between get your legs used to running again without setting you back."
    if "pick-ups" in t:
        return "A few quick bursts wake your legs up without tiring them."
    if t.startswith("long"):
        return "Your longest session of the week builds the endurance your races need."
    if s.get("hard") or s.get("work") or s.get("session_type") in du.HARD_SESSIONS:
        return "Hard efforts raise the pace you can hold. One or two a week is enough."
    return "Easy running builds endurance and tougher legs without wearing you out." if kind == "run" else "Easy riding builds endurance while your legs get a rest from running."


def session(s: dict) -> tuple[str, list[str]]:
    """Why it's in the plan, or why it changed, and how to do it."""
    return s.get("note") or purpose(s), steps(s.get("how") or s.get("description") or "") or ["Follow it as it's written on the Training page"]


def readiness(day: dict[str, Any]) -> tuple[str, list[str]]:
    """Why today is a hard, easy or rest day, and what that means. day is season_data.get_today()."""
    ready = day["readiness"]
    because, advice = ready.get("because") or "", ready["advice"]
    do = steps(advice.removeprefix(because).strip())
    if ready["verdict"] == "ease" and not day["sessions"] and not day["extras"] and not day["done"]:
        do = ["There's nothing planned, so make it a proper rest day", "A walk or a stretch is plenty"]
    elif "run" in ready.get("avoid", ()) and "ride" in ready.get("avoid", ()) and not ready.get("ill"):
        do = ["Do your rehab or core work, if it doesn't hurt", "Give your injury a score, so the plan knows when to bring things back"]
    why = because or ("Your body is busy fighting it off, and training on top slows that down." if ready.get("ill") else
                      {"rest": "Training through this makes it last longer.", "swap": "Running on what's sore would set it back.", "ease": "You're not fully recovered."}.get(ready["verdict"], "Nothing from last night says to hold back."))
    return why, do


def race_advice(race: dict, avoid: Sequence[str] = ()) -> tuple[str, list[str]]:
    """avoid: what an injury rules out, so nobody's told to run on it."""
    rating = race.get("rating") or {}
    part = next((p for p in rating.get("parts", []) if p["name"] == rating.get("weakest")), None)
    why = f"{part['name']} is what needs the most work. {part['text']}" if part else "Everything is on course."
    if race["days"] <= 14:
        return why, ["Don't try to get fitter now: arrive fresh", "Read through your race plan", "Practise your race breakfast"]
    if part and {"Running": "run", "Riding": "ride"}.get(part["name"]) in avoid:
        return why, ["Get back to pain-free first: that's the quickest way there", "Do your rehab, and only train in ways that don't hurt"]
    return why, {"Consistency": ["Put this week's sessions in your calendar", "Do a short one rather than none"], "Health": ["Put sleep first this week", "Keep easy days easy"],
                 "Running": ["Do this week's long run, however slowly", "Build it a little at a time"], "Riding": ["Do this week's long ride", "Eat every half hour on it"]}.get(
                     part["name"] if part else "", ["Keep to the plan", "Do this week's long session"])
