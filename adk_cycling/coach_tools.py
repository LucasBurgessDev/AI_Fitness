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

from pydantic import BaseModel, Field

import coach_actions
import coach_cards

LOGGER = logging.getLogger(__name__)
SEEN = "The user can see this card with your reply. It already gives the numbers, why they matter and general steps, so don't repeat those. Add what's particular to their question, in a sentence or two."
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
        return json.dumps(await asyncio.to_thread(fn), default=str, separators=(",", ":"))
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
            injuries - what's being tracked and how it's going
        detail: See above. Usually empty.
    """
    if name not in coach_cards.CARDS:
        return {"error": f"Choose from: {', '.join(coach_cards.CARDS)}"}
    return await _card(SEEN, coach_cards.CARDS[name], detail or "")


def calendar_offer(email: str) -> Callable:
    async def offer_calendar_event(title: str, date: str, start_time: str, minutes: int, notes: str = "", session_id: str = "", calendar: str = "") -> dict:
        """Offer to put something in Google Calendar. The user taps a button to confirm.
        A run, ride, brick or strength session goes in the training plan in the same tap, and
        moves there if it's on another day, so don't also offer it with offer_week_changes.
        Check list_calendar_events first so it doesn't clash.

        Args:
            title: e.g. "Easy run"
            date: YYYY-MM-DD
            start_time: HH:MM, 24-hour
            minutes: How long.
            notes: Optional.
            session_id: The plan session's id, from get_week_plan, if it's one of those.
            calendar: The name of the calendar, only if they said which one. Empty uses their usual one.
        """
        return await _card(OFFERED, coach_actions.offer_calendar, title, date, start_time, minutes, notes, session_id, calendar, email)
    return offer_calendar_event


class Change(BaseModel):
    """One change to the week."""
    action: str = Field(description="move, change, remove, add, event, commute, no_commute or reset")
    session_id: str = Field(default="", description="For move, change and remove: the id from get_week_plan")
    date: str = Field(default="", description="YYYY-MM-DD. Where a session moves to, or the day the change is about. Not needed for change and remove")
    minutes: int = Field(default=0, description="New length for move, change or add. 0 keeps it as it is")
    title: str = Field(default="", description="A new name for a session, or the name of an event such as 'Dinner out'")
    sport: str = Field(default="", description="For add: run, ride, strength (legs), core or brick")
    where: str = Field(default="", description="For rides: indoors or outside, when they have said which they want")
    event: str = Field(default="", description="For event: big_meal, late_night, busy (no time to train), away (no training or commuting), other, or none to clear it")


async def get_week_plan() -> str:
    """The rest of this week and all of next week, day by day: every session with its id,
    cycling to work, dinners and other plans, and whether the weather suits riding. Call it
    before saying what's coming up and before offer_week_changes."""
    import season_data
    return await _read(season_data.get_week_plan)


async def offer_week_changes(summary: str, changes: list[Change]) -> dict:
    """Offer to rearrange training: move, lengthen, shorten, add or remove sessions, and
    note dinners, late nights and days they are or aren't cycling to work. Works on every
    session, Garmin's and the app's. The user sees the new week and taps to confirm. Put
    everything that belongs together in one call. To swap two sessions, move both.

    Args:
        summary: What changes, under 60 characters, e.g. "Long ride on Sunday instead".
        changes: One or more changes. reset gives a week back to the app to plan.
    """
    rows = [c.model_dump() if isinstance(c, BaseModel) else dict(c) for c in changes]
    r = await _card(OFFERED, coach_actions.offer_week_changes, summary, [{k: v for k, v in c.items() if v} for c in rows])
    if r.get("card", {}).get("warnings"):
        r["note"] += " The card also shows these warnings. If one matters, suggest a better way: " + " ".join(r["card"]["warnings"])
    return r


async def offer_session_done(session_id: str, note: str = "") -> dict:
    """Offer to mark a Garmin session as done, when the user says they did it. The app's own
    sessions tick themselves off when the watch syncs.

    Args:
        session_id: From get_week_plan.
        note: Optional, e.g. "felt great".
    """
    return await _card(OFFERED, coach_actions.offer_session_done, session_id, note)


async def offer_food_log(what: str, calories: int, protein_g: int) -> dict:
    """Offer to log a meal to today, after estimating a photo or description of food they
    are eating or have eaten today. One offer per meal, with everything in it.

    Args:
        what: The meal in a few words.
        calories: Your best single estimate for the whole plate.
        protein_g: Your best single estimate in grams.
    """
    return await _card(OFFERED, coach_actions.offer_food, what, calories, protein_g)


async def offer_injury_log(area: str, pain: int = -1, side: str = "", what: str = "", note: str = "", started: str = "", avoid: str = "", status: str = "active", helped: str = "", cause: str = "") -> dict:
    """Offer to track an injury or pain, update one, or mark it healed. It's kept until it
    heals, and the plan works around it. One already being tracked for that place is
    updated; otherwise it starts a new one. Ask how bad it is out of 10 if they haven't said.
    Not for ordinary tired or stiff legs after training.

    Args:
        area: foot, ankle, achilles, calf, shin, knee, hamstring, quad, hip, glute, back,
            neck, shoulder or other.
        pain: 0 to 10 today. Needed for a new one; leave out if they only gave news.
        side: left, right or both, if they said.
        what: What it is in a few words, theirs or their physio's, e.g. "runner's knee". Always give it for other, e.g. "Wrist".
        note: Today's news in a short sentence, e.g. "Hurt going downstairs" or "Physio gave me calf raises".
        started: YYYY-MM-DD, if it began before today.
        avoid: What they've been told or decided to leave out whatever the pain: run, ride or both. none clears it. Empty leaves it as it is.
        status: active, healed, or remove for one logged by mistake.
        helped: With healed: what they say helped. Ask, because it's shown if it ever comes back.
        cause: With healed: what they think brought it on, if they know.
    """
    change = {"area": area, "pain": pain, "side": side, "what": what, "note": note, "started": started, "avoid": avoid, "status": status, "helped": helped, "cause": cause}
    return await _card(OFFERED, lambda: coach_actions.offer_injury(**change))


async def offer_injury_step(area: str, step: str, side: str = "", text: str = "", every: str = "daily", on: str = "") -> dict:
    """Offer the next thing for an injury that's being tracked: to-dos, moving through its
    stages, or the checks after it's healed. Call get_injuries first.

    Args:
        area: The injury's area, as in get_injuries.
        step: One of:
            add_todo - an exercise or appointment to be reminded about; text, every and maybe on
            tick_todo - they've done one today; text is part of its name
            move_on - to the next stage, except healed, which is offer_injury_log
            step_back - back to calming it down, when it's got worse
            saw_physio - they've had it looked at
            still_fine - a healed one that's still being watched hasn't come back
        side: left, right or both, if there's more than one.
        text: For to-dos: a few words, with sets if they gave them, e.g. "Calf raises, 3 x 15".
        every: daily, alternate, weekly or once.
        on: YYYY-MM-DD, for a one-off such as an appointment.
    """
    return await _card(OFFERED, coach_actions.offer_injury_step, area, step, side, text, every, on)


async def get_injuries() -> str:
    """Every injury, current and healed: its stage and what the next one needs, to-dos, pain
    scores by date, how long it's lasted, what helped before, and patterns such as one that keeps
    coming back. Call it when they mention an injury, pain or a physio."""
    import season_data
    return await _read(season_data.get_injuries)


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


ALL = [show_chart, show_card, get_week_plan, offer_week_changes, offer_session_done, offer_food_log,
       offer_injury_log, offer_injury_step, get_injuries, get_week_review, get_sleep_patterns, get_check_ins]
