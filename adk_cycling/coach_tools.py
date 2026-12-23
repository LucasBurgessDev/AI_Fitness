"""
The coach's tools for showing and offering things, and for reading the rest of the app.
A tool that returns {"card": ...} puts that card in the conversation (see agent.py).
They're async so a slow query doesn't hold up everyone else's request.
"""
from __future__ import annotations

import asyncio
import json
import logging
from typing import Any, Callable

import coach_actions
import coach_cards

LOGGER = logging.getLogger(__name__)
SEEN = "The user can see this card with your reply. Don't list its numbers again; say what they mean and what to do."
OFFERED = "The user sees this with a button. Nothing has changed yet, so don't say it's done. Mention the button in one short sentence."


async def _card(note: str, fn: Callable[..., dict], *args: Any) -> dict:
    try:
        return {"card": await asyncio.to_thread(fn, *args), "note": note}
    except ValueError as exc:
        return {"error": str(exc)}
    except Exception as exc:
        LOGGER.exception("Coach card failed: %s", exc)
        return {"error": "That couldn't be loaded. Answer without it."}


async def _read(fn: Callable[[], Any]) -> str:
    try:
        return json.dumps(await asyncio.to_thread(fn), default=str)
    except Exception as exc:
        LOGGER.exception("Coach read failed: %s", exc)
        return "That couldn't be loaded."


async def show_chart(metrics: list[str], days: int = 30) -> dict:
    """Show a chart of the user's real data. Use it whenever they ask how something is
    going, changing or trending, or how two things compare.

    Args:
        metrics: One or two of: sleep, sleep_score, weight, resting_heart_rate, hrv,
            body_battery, stress, steps, calories_burned, calories_eaten, protein,
            run_km, ride_km, training_hours, mood. Two is best when comparing.
        days: How far back, 7 to 365. 30 suits most questions; 90 or more for weight
            and fitness.
    """
    return await _card(SEEN, coach_cards.chart, metrics, days)


async def show_card(name: str, detail: str = "") -> dict:
    """Show a card with live data from the app. Use one whenever it fits the question.

    Args:
        name: One of:
            today - how ready they are, and what's on
            week - this week, done and to come
            race - one race with its readiness rating; detail is its name (default: the next one)
            all_races - every race with its rating
            race_build_up - longest run and ride each week up to race day
            food - today's food target and what's eaten
            session - a finished session; detail is "run", "ride", "strength", a date (YYYY-MM-DD) or empty for the latest
            last_night - last night's sleep
            week_review - last week: what went well and what slipped
            sleep_patterns - what goes with good and bad nights
            weather - the next five days
        detail: See above. Usually empty.
    """
    if name not in coach_cards.CARDS:
        return {"error": f"Choose from: {', '.join(coach_cards.CARDS)}"}
    return await _card(SEEN, coach_cards.CARDS[name], detail or "")


async def offer_calendar_event(title: str, date: str, start_time: str, minutes: int, notes: str = "", session_id: str = "") -> dict:
    """Offer to put something in Google Calendar. The user taps a button to confirm.
    Check list_calendar_events first so it doesn't clash.

    Args:
        title: e.g. "Easy run"
        date: YYYY-MM-DD
        start_time: HH:MM, 24-hour
        minutes: How long.
        notes: Optional.
        session_id: The plan session's id, if it's one from get_training_plan.
    """
    return await _card(OFFERED, coach_actions.offer_calendar, title, date, start_time, minutes, notes, session_id)


async def offer_session_change(date: str, title: str = "", minutes: int = 0, note: str = "", session_id: str = "") -> dict:
    """Offer to change one day's session in the training plan: a new title, a new length
    or both. The user taps a button to confirm. Once per session.

    Args:
        date: YYYY-MM-DD, the day of the session.
        title: New plain title, or empty to keep it. "Rest day" takes the session out.
        minutes: New length, or 0 to keep it.
        note: Why, in a few words.
        session_id: Only needed when the day has more than one session.
    """
    return await _card(OFFERED, coach_actions.offer_session_change, date, title, minutes, note, session_id)


async def offer_session_done(session_id: str, note: str = "") -> dict:
    """Offer to mark a plan session as done, when the user says they did it.

    Args:
        session_id: From get_training_plan.
        note: Optional, e.g. "felt great".
    """
    return await _card(OFFERED, coach_actions.offer_session_done, session_id, note)


async def offer_food_log(what: str, calories: int, protein_g: int) -> dict:
    """Offer to add a meal's protein to today, after estimating a photo or description of
    food they are eating or have eaten today.

    Args:
        what: The meal in a few words.
        calories: Your best single estimate for the whole plate.
        protein_g: Your best single estimate in grams.
    """
    return await _card(OFFERED, coach_actions.offer_food, what, calories, protein_g)


async def offer_sore_spot_log(area: str, pain: int) -> dict:
    """Offer to log pain or soreness, so the app's plan and race ratings allow for it.
    Ask how bad it is out of 10 first if they haven't said.

    Args:
        area: foot, ankle, achilles, calf, shin, knee, hamstring, quad, hip, glute, back,
            neck, shoulder or other.
        pain: 1 to 10.
    """
    return await _card(OFFERED, coach_actions.offer_sore_spot, area, pain)


async def get_week_review() -> str:
    """Last week in review: training, food, sleep, mood, what went well, what slipped and
    the one change suggested for next week."""
    import season_data
    return await _read(season_data.get_review)


async def get_sleep_patterns() -> str:
    """What tends to go with their good and bad nights: training, drinks, working late and
    chocolate, tested against chance. "none" means no clear difference, which is an answer."""
    import season_data
    return await _read(season_data.get_patterns)


async def get_check_ins(days: int = 14) -> str:
    """The user's own morning and evening check-ins: mood, notes, what they were grateful
    for, drinks and late work. Read these when they talk about mood, stress or motivation.

    Args:
        days: How far back, up to 60.
    """
    import season_data
    from datetime import timedelta

    def rows() -> dict:
        since = (season_data.today_local() - timedelta(days=max(1, min(int(days), 60)))).isoformat()
        return {k: season_data._query(f"""
            SELECT * EXCEPT (submission_id, source, submitted_at) FROM `{season_data.PROJECT_ID}.garmin.{k}` WHERE date >= '{since}'
            QUALIFY ROW_NUMBER() OVER (PARTITION BY date ORDER BY submitted_at DESC) = 1 ORDER BY date DESC""")
                for k in ("morning_checkin", "evening_checkin")}
    return await _read(rows)


ALL = [show_chart, show_card, offer_calendar_event, offer_session_change, offer_session_done, offer_food_log,
       offer_sore_spot_log, get_week_review, get_sleep_patterns, get_check_ins]
