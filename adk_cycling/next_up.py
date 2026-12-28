"""
What matters most right now, for the card at the top of Goals. Pure: the clock and the
data come in as arguments (season_data.get_next gathers them), so every rule is testable.

Each rule says when it applies and how much it matters. The highest rank is the card and
the next two are listed under it. Something that can only be done now (weighing in before
breakfast) or that changes the rest of the day (the morning check-in) outranks something
that can wait. A task with no window left is dropped, never shown as a failure.

Every card says what, why and how: `title`, `why`, and `do`, a few short steps.
"""
from __future__ import annotations

from datetime import datetime, timedelta
from statistics import median
from typing import Any, Optional

import advice
import duathlon as du

DAY_STARTS = 4         # before this it's still last night
MORNING_ENDS = 14      # the Check-in page switches to the evening form here too
WEIGH_IN_EVERY = 7     # days
REFUEL_FOR = timedelta(hours=2)
STEPS_PER_MIN = 100
LOW_BATTERY = 25
INJURY_DO = {
    "score": ["Score how it feels now, out of 10", "Be honest: your plan goes by it"],
    "stage": ["Open it and read what changes", "Confirm the new stage"],
    "check": ["Say if it's still fine", "If it's niggling, start tracking it again"],
    "todo": ["Do it now, if it doesn't hurt", "Tick it off when it's done"],
    "physio": ["Book an appointment", "Take your scores with you: they're on the Injuries page"],
}


def evening_starts(reminder: Optional[str]) -> float:
    """An hour before the evening reminder, so the card is there when the phone buzzes."""
    try:
        h, m = str(reminder).split(":")
        return min(max(int(h) + int(m) / 60 - 1, 17), 22)
    except ValueError:
        return 20


def clock(t: float) -> str:
    t %= 24
    h, m = int(t), round(t % 1 * 60)
    return f"{(h - 1) % 12 + 1}{f':{m:02d}' if m else ''} {'am' if h < 12 else 'pm'}"


def bedtime(t: float, wake: Optional[str], nights: list[float]) -> str:
    """When to turn in, worked back from the morning reminder. Short on sleep earns more."""
    short = bool(nights) and sum(nights) / len(nights) < 6.5
    lead = f"You've averaged {du.hm(sum(nights) / len(nights))} over the last {len(nights)} nights. " if short and len(nights) > 1 else ""
    try:
        h, m = str(wake).split(":")
        up = int(h) + int(m) / 60
    except ValueError:
        return lead + "Put the phone down and aim for seven hours."
    need = 8 if short else 7.5
    left = (up - t) % 24
    if left <= need:
        return f"{lead}Bed now still gives you about {du.hm(round(left * 2) / 2)} before your {clock(up)} check-in."
    return f"{lead}Lights out by {clock(up - need)} gives you {du.hm(need)} before your {clock(up)} check-in."


def next_up(now: datetime, day: dict[str, Any], log: dict[str, Any], stats: list[dict],
            activities: list[dict], evening_reminder: Optional[str] = None, skin_due: int = 0, morning_reminder: Optional[str] = None) -> dict:
    """`day` is season_data.get_today(). `log` says what's been filled in: morning,
    evening, food_today, food_yesterday. `stats` is newest first."""
    today, t = now.date(), now.hour + now.minute / 60
    evening = evening_starts(evening_reminder)
    tasks: list[dict] = []

    def add(rank: int, key: str, title: str, why: str, do: list[str], action: str, href: str, skip: bool = True) -> None:
        tasks.append({"rank": rank, "key": key, "title": title, "why": why.strip(), "do": [x for x in do if x][:5], "action": action, "href": href, "skip": skip})

    acts = [a for a in activities if str(a["date"])[:10] == today.isoformat()]
    latest = stats[0] if stats and str(stats[0]["date"])[:10] == today.isoformat() else {}
    steps, step_goal = latest.get("steps") or 0, latest.get("step_goal") or 0
    battery, slept, stress = latest.get("body_battery"), latest.get("sleep_total_hr"), latest.get("avg_stress")
    nights = [r["sleep_total_hr"] for r in stats if r.get("sleep_total_hr") and (today - du._d(r["date"])).days < 3]
    ready, fuel, race = day["readiness"], day.get("fuel"), day.get("next_race")

    done = [x for x, yes in (("Morning check-in", log["morning"]), ("Food", log["food_today"]),
                             ("Evening check-in", log["evening"]),
                             (f"{steps:,} steps", step_goal and steps >= step_goal)) if yes]
    done[1:1] = [d["title"] for d in day["done"]] if log["morning"] else []
    if not log["morning"]:
        done = [d["title"] for d in day["done"]] + done

    because = f"{ready['because']} " if ready.get("because") else ""

    if t < DAY_STARTS:
        return {"tasks": [], "later": None, "done": [], "body": None,
                "clear": {"title": "Get some sleep", "why": bedtime(t, morning_reminder, []), "do": ["Put your phone down", "Leave everything else for the morning"]}}

    # ── Racing ──
    needed = {"run" if k != "bike" else "ride" for k in du.race_legs(race)} if race and "run1_km" in race else {"run", "ride"}
    raced = needed <= {du.sport(a["activity_type"]) for a in acts} or any(du.sport(a["activity_type"]) == "multisport" for a in acts)
    if race and race["days"] == 0 and not raced:
        add(100, "race", f"Race day: {race['name']}", "The training is done. Starting steady leaves you something for the finish.",
            ["Eat what you've practised", "Start easier than feels right", "Enjoy it"],
            "Open race plan", f"/race?id={race.get('id', '')}", skip=False)
    if race and race["days"] == 1 and t >= 15:
        add(88, "race-eve", f"{race['name']} is tomorrow", "A calm evening makes for a calm start.",
            ["Lay your kit out tonight", "Eat something familiar", "Get to bed early"],
            "Open race plan", f"/race?id={race.get('id', '')}")

    # ── Morning ──
    if t < MORNING_ENDS:
        if not log["morning"]:
            add(95, "morning", "Do your morning check-in", because + ("Now add how you feel, and that settles today's plan." if because
                           else "It decides how hard today should be."),
                ["Say how your mood is", "Score how your legs feel"],
                "Check in", "/checkin?t=morning")
        elif not (day.get("body") or {}).get("legs"):
            add(90, "legs", "How do your legs feel?", "Today's training adjusts to match them.",
                ["Walk up some stairs", "Then add how they feel to your check-in"],
                "Add legs", "/checkin?t=morning")
        if not log["food_yesterday"]:
            add(60, "food-yesterday", "Log yesterday's food", "It's easier now than from memory tomorrow.",
                ["Add the meals you remember", "Guess the rest: a rough total is fine"],
                "Log yesterday", "/calories?day=yesterday")
    weighed = max((du._d(r["date"]) for r in stats if r.get("weight_lbs")), default=None)
    if t < 10 and (weighed is None or (today - weighed).days >= WEIGH_IN_EVERY):
        ago = f"Your last one was {(today - weighed).days} days ago" if weighed else "There isn't a recent one"
        add(85, "weigh", "Weigh in before breakfast", f"{ago}, and once a week is enough to see the trend.",
            ["Go before you eat or drink", "Wear about the same as last time"],
            "See your weight", "/health")

    # ── Training ──
    if ready["verdict"] == "rest" and 9 <= t < 17:
        add(75, "rest", ready["headline"], *advice.readiness(day), "See today", "/training", skip=False)
    if t < evening and not (race and race["days"] == 0):
        todo = [s for s in day["sessions"] if s.get("status") != "completed"] + day["extras"]
        for i, s in enumerate(todo):
            mins = s.get("target_duration_min") or s.get("minutes")
            why, do = advice.session(s)
            reason = because if i == 0 and ready["verdict"] in ("go", "ease") else ""
            if reason and ready["verdict"] == "ease":
                do = ["Keep this one easy", *do]
            if i == 0 and t >= 15 and battery and battery <= LOW_BATTERY:
                reason = f"Your Body Battery is down to {battery:.0f}, so you're running low. "
                do = ["Keep it gentle, or move it to tomorrow", *(x for x in do if x != "Keep this one easy")]
            add((80 if t >= 17 else 70) - i, f"session-{i}", s["title"] + (f", {mins} min" if mins and " min" not in s["title"] else ""), reason * (s.get("kind") != "rehab") + why, do,
                *(("Open exercises", f"/injuries#{s.get('injury')}") if s.get("kind") == "rehab" else ("See session", "/training")))
    ended = [span[1] for a in acts if du.sport(a["activity_type"]) != "other"
             and (a.get("duration_s") or 0) >= 1800 and (span := du._span(a))]
    if ended and timedelta(0) <= now.replace(tzinfo=None) - max(ended) <= REFUEL_FOR:
        add(82, "refuel", "Session done. Now eat.", "Protein and carbs in the next hour or two help your legs recover.",
            ["Get around 30 g of protein", "Have some carbs with it, like rice, bread or fruit", f"Fit it into today's {fuel['kcal']:,} kcal" if fuel else ""], "Open food", "/calories")

    # ── Through the day ──
    if 12 <= t < 16 and slept and slept < du.SLEEP_EASE_H:
        add(65, "nap", "Take a 20-minute nap", f"You only slept {du.hm(slept)}. A short nap gives you a lift for the rest of the day.",
            ["Set an alarm for 20 minutes", "Have it before 4 pm, so you still sleep tonight"],
            "See your sleep", "/health")
    usual = [r["avg_stress"] for r in stats if r.get("avg_stress") and du._d(r["date"]) < today]
    if 14 <= t < evening and stress and len(usual) >= 7 and stress >= 35 and stress >= median(usual) + 10:
        add(58, "stress", "Take ten minutes to switch off", f"Your stress has averaged {stress:.0f} today, against a usual {median(usual):.0f}.",
            ["Go for a slow walk, or sit and breathe quietly", "Leave your phone behind"], "See how you've been", "/mind")
    if not latest and 9 <= t < evening:
        add(55, "sync", "Sync your watch", "Nothing has come through from Garmin today, so your plan is working blind.",
            ["Open Garmin Connect with your watch nearby", "If nothing arrives, check the link in Settings"],
            "Open Garmin settings", "/settings#garmin")
    to_go = step_goal - steps
    if 16 <= t < evening and steps and 0 < to_go <= 6000 and ready["verdict"] != "rest":
        add(50, "steps", f"{to_go:,} steps to go", "Everyday walking burns energy without tiring your legs for training.",
            [f"Walk for about {max(5, round(to_go / STEPS_PER_MIN / 5) * 5)} minutes", "Split it in two if that's easier"],
            "See your steps", "/health")
    if skin_due and 10 <= t < 20:
        add(35, "skin", "Take your skin photos", f"{skin_due} tracked spot{'s are' if skin_due != 1 else ' is'} due for a new photo. Comparing them is how you spot a change.",
            ["Use the same light and distance as last time", "If one looks different, show it to a GP"],
            "Open skin check", "/skin")
    if (today.weekday() == 6 and t >= 17) or (today.weekday() == 0 and 5 <= t < 12):
        add(62, "review", "See how your week went", "One small change a week adds up over a season.",
            ["Read what went well and what slipped", "Pick up the one thing to change next week"], "Open your review", "/review")
    if not day.get("week_planned", True) and ((today.weekday() == 6 and t >= 12) or (today.weekday() == 0 and 5 <= t < 12)):
        add(63, "plan-week", "Plan your week", "Training then fits around your life, not the other way round.",
            ["Say which days you're cycling to work", "Add what else is on"], "Plan it", "/training/week")
    ranks = {"score": 78, "stage": 77, "check": 61, "todo": 59, "physio": 57}
    for i in (day.get("injuries") or []) + (day.get("injuries_watched") or []):
        # The morning check-in asks for the score too. One thing at a time; the card below has the rest.
        first = next((a for a in i["actions"] if a["kind"] != "score" or log["morning"] or t >= MORNING_ENDS), None)
        if first and 7 <= t < 22:
            add(ranks[first["kind"]], f"injury-{first['kind']}-{i['id']}", first["title"], first["why"], INJURY_DO[first["kind"]], "Open it", f"/injuries#{i['id']}")
    if not race and 10 <= t < 21:
        add(10, "first-race", "Pick your first race", "A date gives the training something to count back from.",
            ["Choose one that leaves you time to build up", "Add its date and distances"], "Add a race", "/season")

    # ── Evening ──
    if t >= evening:
        if not log["evening"]:
            add(92, "evening", "Do your evening check-in", "It's how the app learns what gives you a good night.",
                ["Say how today went", "Write down one good thing from it", "" if log["food_today"] else "Add what you ate while you're there"], "Check in", "/checkin?t=evening")
        elif not log["food_today"]:
            add(90, "food", "Log today's food", "It's the last thing for today, and it keeps your calorie picture honest.",
                ["Add your meals, or one rough total", "Count drinks and snacks too"], "Log food", "/calories")

    tasks.sort(key=lambda x: -x["rank"])
    later = {"title": "Evening check-in", "when": f"from {clock(evening)}"} if t < evening and not log["evening"] else None
    if t >= evening:
        tomorrow = next((d for d in day["week"]["days"] if d["date"] == (today + timedelta(days=1)).isoformat()), None)
        why, do = bedtime(t, morning_reminder, nights), ["Put your phone on charge outside the bedroom"]
        if tomorrow and tomorrow["items"]:
            do.append(f"Get ready for tomorrow: {advice.in_title(tomorrow['items'][0])}")
        clear = {"title": "That's today done", "why": why, "do": do}
    else:
        clear = {"title": "You're on top of today", "why": because + "Nothing needs you right now.", "do": []}
    facts = du.body_facts(stats, today, evening=t >= 17)
    body = {"headline": ready["headline"] if t < evening else None, "verdict": ready["verdict"], "facts": facts} if facts else None
    return {"tasks": tasks, "later": later, "done": done, "clear": clear, "body": body}
