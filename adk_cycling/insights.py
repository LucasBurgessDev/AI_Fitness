"""
The day's top insights, one card each, for the catch-up deck. Pure: season_data.get_insights
does the reading.

Today's training is always in, and so is a bad night. Everything else takes turns: something
worth worrying about comes up every other day, the rest one day in three, so a card that
could have said the same thing yesterday never follows itself. Which day is whose is worked
out from the date, so the deck stays put all day and there's nothing to save.
A card needs something to say: no data means no card, never a blank one.

Every card says what, why and how: the title is what's going on or what to do, `why` is the
reason in their own numbers, and `do` is one to five short things to do about it.

Card: {key, tone: good|warn|bad|info, label, title, why, do: [str], value, unit, spark, usual, link: {href, text}}
"""
from __future__ import annotations

import re
from datetime import date, datetime, timedelta
from statistics import mean, median
from typing import Any, Optional, Sequence

import arrange
import duathlon as du
import wear

MOST = 7
TONE = {"go": "good", "ease": "warn", "swap": "warn", "rest": "bad"}
RAG = {"green": "good", "amber": "warn", "red": "bad"}
# One a day, to round off a quiet morning. General advice, so nothing here depends on their data.
# (what, why, how, link, its words)
KIT_TIP = "Lay your kit out the night before"
TIPS = [
    ("Easy means easy", "Most of your fitness comes from easy miles, and going too hard on them leaves you flat for the sessions that count.",
     ["Slow down until you can chat in full sentences", "Walk the hills if you need to"], "/running", "See your runs"),
    ("Practise getting off the bike", "The first few minutes of running after a ride feel odd. Your legs learn what to expect.",
     ["Leave your running shoes by the door", "After an easy ride, jog for five minutes"], "/season", "See your races"),
    ("Protein at every meal", "Spreading it over the day is easier than catching up at dinner, and it keeps you full.",
     ["Breakfast: eggs, skyr or Greek yoghurt", "Lunch and dinner: a palm-sized piece of meat, fish or tofu"], "/calories", "Open food"),
    ("Same bedtime, even at weekends", "A regular bedtime helps you fall asleep faster and wake up fresher.",
     ["Pick a time you can keep all week", "Set an alarm for half an hour before it"], "/health", "See your sleep"),
    ("Two short strength sessions beat one long one", "Little and often is easier to fit in, and leaves you less sore for your next run.",
     ["Pick two days that aren't next to each other", "Twenty minutes each is enough"], "/strength", "See your strength"),
    (KIT_TIP, "The fewer decisions between waking up and going out, the more often it happens.",
     ["Check the forecast", "Put everything in one pile, down to your socks", "Charge your watch and lights"], "/training", "See your week"),
    ("One missed session is nothing", "Squeezing it in on top of the next one adds tiredness without adding much fitness.",
     ["Let it go", "Carry on with the plan from today"], "/training", "See your week"),
    ("Eat on long rides", "You carry enough fuel for about 90 minutes. After that, what you eat keeps you going.",
     ["Have something small every half hour", "Start before you're hungry", "Try race food now, not on the day"], "/calories", "Open food"),
    ("Say so when something niggles", "Two easy days at the first twinge can save weeks off later.",
     ["Give it a score out of 10 on the Injuries page", "Your plan then works around it"], "/injuries", "Open injuries"),
    ("Start slower than feels right", "The first few minutes always feel easy, so that's where most people go too hard.",
     ["Make the first ten minutes your slowest", "Pick it up in the second half if you feel good"], "/season", "See your races"),
    ("Weigh in at the same time of day", "Food and water move your weight by a kilo or two in a day, so only like-for-like tells you anything.",
     ["Go first thing, before breakfast", "Read the average, not the day's number"], "/health", "See the trend"),
    ("Slow calf raises are worth the time", "Running asks a lot of your calves. Strong ones look after your shins and Achilles.",
     ["3 × 12, holding on to something", "Take three seconds on the way down"], "/strength", "See your strength"),
    ("A walk counts", "On a rest day, gentle movement loosens your legs and clears your head.",
     ["Twenty minutes outside, at any pace", "Leave the phone in your pocket"], "/health", "See your steps"),
]
WEIGHT_DO = {
    "reached": ["Eat to your training, with no deficit", "Keep weighing in once a week"],
    "too_fast": ["Eat a bit more this week, mostly carbs around training", "Keep protein at every meal"],
    "on_track": ["Keep doing what you're doing", "Keep protein up, so it's fat you lose and not muscle"],
    "flat": ["Hit your protein every day", "Log rest days as carefully as training days"],
    "up": ["Pick one thing to change this week: alcohol or evening snacks", "Log food for the next three days"],
}
HABIT = {  # why it matters, and an easy way in
    "Sleep": ("Sleep is when training turns into fitness.", ["Go to bed half an hour earlier tonight", "Leave your phone outside the bedroom"]),
    "Steps": ("Everyday walking burns energy without tiring your legs for training.", ["Add a {n}-minute walk to your day", "Take calls on your feet"]),
    "Protein": ("It protects your muscle while you lose weight.", ["Add a pot of skyr or two eggs to breakfast", "Have a palm-sized portion at lunch and dinner"]),
    "Alcohol-free days": ("Drinking tends to cost you sleep and recovery, as well as calories.", ["Choose tonight or tomorrow as a dry one", "Have something else you like in the fridge"]),
}
TREND_DO = {
    "again": ["Keep the exercises going after it stops hurting", "Ask a physio why it keeps coming back"],
    "jump": ["Add no more than about 10% to your running each week", "Follow every few building weeks with an easier one"],
    "after": ["Leave a day between sessions that set it off", "Score it the morning after, so the plan can react"],
    "stuck": ["Book a physio", "Take your scores with you: they're on the Injuries page"],
    "niggle": ["Track it on the Injuries page", "Ease off anything that brings it on"],
    "many": ["Keep easy days easy", "Do both strength sessions this week"],
}
PATTERN_DO = {
    "train": (["Put an easy day after each hard one"], ["Keep training days spread through the week"]),
    "drinks": (["Try a week with none on work nights and compare", "If you do drink, finish early in the evening"], ["Nothing to change. Keep logging it honestly"]),
    "late": (["Set a time to stop on your next late day", "Leave half an hour between work and bed"], ["Nothing to change. Keep logging it"]),
    "chocolate": (["Try having it earlier in the day for a week and compare"], ["Nothing to change. Enjoy it"]),
}


def _series(stats: list[dict], key: str, today: date, days: int = 14) -> list[Optional[float]]:
    """Oldest first, one per day, None where there's nothing."""
    by = {du._d(r["date"]): r.get(key) for r in stats}
    return [float(v) if (v := by.get(today - timedelta(days=i))) else None for i in range(days - 1, -1, -1)]


def _usual(stats: list[dict], key: str, today: date, first: int = 1, last: int = 28) -> Optional[float]:
    xs = [float(r[key]) for r in stats if r.get(key) and first <= (today - du._d(r["date"])).days <= last]
    return median(xs) if len(xs) >= 7 else None


def _steps(text: str) -> list[str]:
    """Written advice as separate things to do."""
    return [x.strip().rstrip(".") for x in re.split(r"(?<=[.!?])\s+(?=[A-Z0-9])", text or "") if x.strip()]


def _in_title(s: dict) -> str:
    """The session's name in the middle of a sentence, without its details."""
    t = s["title"].split(",")[0]
    return t[0].lower() + t[1:]


def _purpose(s: dict) -> str:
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


def _going_out(now: datetime, days: list[dict], starts: dict[str, str]) -> Optional[tuple[date, int, dict, bool]]:
    """The next session outside, today or tomorrow: (day, start in minutes, session, whether
    the time is from their calendar). Training comes before the ride to work."""
    clock = now.hour * 60 + now.minute
    by = {d["date"]: d["items"] for d in days}
    for on in (now.date(), now.date() + timedelta(days=1)):
        off = on.weekday() >= 5 or on in arrange.bank_holidays(on.year)
        found = []
        for i in by.get(on.isoformat(), []):
            if i["sport"] not in ("run", "ride", "brick") or i.get("indoors") or i["state"] not in ("planned", "suggested", "commute"):
                continue
            sure = starts.get(i.get("id") or "")
            at = 8 * 60 if i["state"] == "commute" else int(sure[:2]) * 60 + int(sure[3:]) if sure else 10 * 60 if off else 17 * 60 + 30
            if on == now.date() and at <= clock:
                if sure or i["state"] == "commute" or clock >= 20 * 60:
                    continue  # it's started, or it's too late to
                at = clock + 30
            found.append((i["state"] == "commute", at, i, bool(sure)))
        if found:
            _, at, i, sure = min(found, key=lambda f: f[:2])
            return on, at, i, sure
    return None


def build(now: datetime, day: dict[str, Any], stats: list[dict], food: list[dict], habits: list[dict], grateful: list[dict],
          acts: Sequence[dict] = (), hours: Optional[dict[str, list[dict]]] = None, starts: Optional[dict[str, str]] = None) -> list[dict]:
    """`stats` is newest first, `food` is finished days only, `habits` is from patterns.py.
    hours: the forecast from weather.by_hour. starts: from calendar_sync.starts."""
    today, iso = now.date(), now.date().isoformat()
    turn = today.toordinal()
    round_ = turn // 3  # goes up each time a one-in-three card comes round, to pick what it says
    cards: list[tuple[int, dict]] = []

    def add(rank: int, key: str, tone: str, label: str, title: str, why: str, do: list[str], href: str, link: str,
            value: str = "", unit: str = "", spark: Optional[list] = None, usual: Optional[float] = None, every: int = 1, slot: int = 0) -> None:
        """every, slot: shown one day in `every`, and which one."""
        if turn % every != slot:
            return
        enough = spark and sum(v is not None for v in spark) >= 4
        cards.append((rank, {"key": key, "tone": tone, "label": label, "title": title, "why": why.strip(), "do": [x for x in do if x][:5], "value": value, "unit": unit,
                             "spark": spark if enough else None, "usual": usual if enough else None, "link": {"href": href, "text": link}}))

    ready, week = day["readiness"], day["week"]
    latest = stats[0] if stats and str(stats[0]["date"])[:10] == iso else {}

    # ── Last night ──
    slept = latest.get("sleep_total_hr")
    if ready["verdict"] != "unknown":
        usual = _usual(stats, "sleep_total_hr", today)
        because, advice = ready.get("because") or "", ready["advice"]
        do = _steps(advice.removeprefix(because).strip())
        if ready["verdict"] == "ease" and not day["sessions"] and not day["extras"] and not day["done"]:
            do = ["There's nothing planned, so make it a proper rest day", "A walk or a stretch is plenty"]
        elif "run" in ready.get("avoid", ()) and "ride" in ready.get("avoid", ()) and not ready.get("ill"):
            do = ["Do your rehab or core work, if it doesn't hurt", "Give your injury a score, so the plan knows when to bring things back"]
        why = because or ("Your body is busy fighting it off, and training on top slows that down." if ready.get("ill") else
                          {"rest": "Training through this makes it last longer.", "swap": "Running on what's sore would set it back.", "ease": "You're not fully recovered."}.get(ready["verdict"], "Nothing from last night says to hold back."))
        odd = bool(slept and usual and abs(slept - usual) >= 0.75)
        if odd:
            why += f" Your usual night is {du.hm(usual)}."
        add(100, "ready", TONE.get(ready["verdict"], "info"), "Last night" if slept else "How you are", ready["headline"], why, do, "/health", "See your sleep",
            du.hm(slept) if slept else "", "asleep" if slept else "", _series(stats, "sleep_total_hr", today) if slept else None, usual,
            every=1 if odd or ready["verdict"] == "ease" or ready["verdict"] == "rest" and ready.get("because") else 2)  # an injury can say the same for weeks

    # ── Today's training ──
    todo = [s for s in day["sessions"] if s.get("status") != "completed"] + day["extras"]
    done = [d["title"] for d in day["done"]]
    if todo:
        s = todo[0]
        mins, note = s.get("target_duration_min") or s.get("minutes"), s.get("note") or ""
        changed = note.startswith("Instead of")
        do = _steps(s.get("how") or s.get("description") or "") or ["Follow it as it's written on the Training page"]
        if len(todo) > 1:
            do = [*do[:4], f"Then: {_in_title(todo[1])}"]
        add(95, "training", "warn" if changed else "info", "Today's plan has changed" if changed else "Today's training", s["title"], note or _purpose(s), do, "/training", "See your week",
            str(mins or ""), "min" if mins else "")
    elif done:
        add(80, "training", "good", "Today's training", f"{done[0]}: done", "The next few hours are when your body repairs and gets fitter.",
            ["Eat something with protein and carbs", "Have a good drink of water", "Take it easy for the rest of the day"], "/training", "See your week")
    elif ready["verdict"] != "rest":
        add(80, "training", "info", "Today's training", "Rest day", "Rest is when the training turns into fitness.", ["Leave the training alone, even if you feel good", "Go for a walk if you're restless"],
            "/training", "See your week", every=2, slot=1)

    # ── What to wear for the next one outside ──
    days, kit_for = week["days"] + day["next_week"]["days"], None
    going = _going_out(now, days, starts or {})
    if going:
        on, at, s, sure = going
        commute, tonight = s["state"] == "commute", on > today
        there = (hours or {}).get(on.isoformat(), [])
        out = wear.during(there, at, s.get("minutes") or 45) + (wear.during(there, 17 * 60 + 30, 45) if commute else [])
        kit = wear.kit(s["sport"], out)
        if kit:
            kit_for = on
            name = "ride to work" if commute else _in_title(s)
            when = "There and back." if commute else f"Your calendar has it at {wear.clock(at)}." if sure else f"Going by a {wear.clock(at)} start."
            add(94, f"kit-{on.isoformat()}", "warn" if kit["risk"] else "info", "Kit for tomorrow" if tonight else "Kit for today",
                f"Lay your kit out for tomorrow's {name}" if tonight else f"What to wear for your {name}",
                f"{when} {kit['why']}", kit["do"], "/training", "See the forecast", f"{kit['feels']}°", "feels like")
    after = (today + timedelta(days=1)).isoformat()
    ahead = [i for d in days if d["date"] == after for i in d["items"] if i["state"] in ("planned", "suggested")]
    if ahead and (kit_for is None or kit_for == today):  # the kit card covers it otherwise
        s = ahead[0]
        add(50, "tomorrow", "info", "Tomorrow", s["title"], _purpose(s), (_steps(s.get("how") or "")[:4] or ["Decide tonight when you'll fit it in"]) + ([f"Then: {_in_title(ahead[1])}"] if len(ahead) > 1 else []),
            "/training", "See your week", str(s.get("minutes") or ""), "min" if s.get("minutes") else "", every=2, slot=1)

    # ── Injuries: how it's going, and any pattern behind it ──
    for i in day.get("injuries") or []:
        scores = [r["pain"] for r in i["readings"]][-21:]
        ask = next((a for a in i["actions"] if a["kind"] in ("stage", "score")), None)
        pressing = i["pain"] >= 6 or i["trend"] == "worse" or bool(ask and ask["kind"] == "stage")  # scoring it is asked for on Goals already
        add(84, f"injury-{i['id']}", "bad" if i["pain"] >= 6 or i["trend"] == "worse" else "good" if i["trend"] == "easing" else "warn", f"{i['name']}, day {i['days'] + 1}",
            ask["title"] if ask else i["stage_label"], (ask["why"] + " " if ask else "") + i["effect"],
            [{"stage": "Open it and move to the next stage", "score": "Give it today's score"}[ask["kind"]] if ask else "Keep scoring it each day",
             *[f"Still to do: {t['text']}" for t in i.get("todos") or [] if t["due"]][:2], *(["Get it looked at by a physio"] if i.get("physio") else [])], "/injuries", "Open it", str(i["pain"]), "out of 10", scores, every=2 if pressing else 3, slot=0 if pressing else 1)
    # New ones lead. The rest take turns, so they aren't nagged about daily.
    known = day.get("injury_trends") or []
    slow = [t for t in known if not t["fresh"]]
    for t in [t for t in known if t["fresh"]][:2] + ([slow[round_ % len(slow)]] if slow else []):
        add(88 if t["fresh"] else 59, f"injury-{t['key']}", t["tone"], "A pattern in your injuries", t["title"], t["text"], TREND_DO.get(t["key"].split("-")[0], ["Keep scoring it, so the pattern gets clearer"]), "/injuries", "See the history",
            every=2 if t["fresh"] else 3, slot=1 if t["fresh"] else 2)

    # ── Recovery drifting over the week ──
    for key, label, unit, off, better in (("rhr", "Resting heart rate", "bpm", lambda a, b: a - b >= 3, lambda a, b: b - a >= 3),
                                          ("hrv_avg", "Heart rate variability", "ms", lambda a, b: a < 0.92 * b, lambda a, b: a > 1.08 * b)):
        xs = [float(r[key]) for r in stats if r.get(key) and 0 <= (today - du._d(r["date"])).days < 7]
        usual = _usual(stats, key, today, 7, 34)
        if len(xs) < 4 or not usual:
            continue
        a = mean(xs)
        if off(a, usual) or better(a, usual):
            bad = off(a, usual)
            if not bad and ready["verdict"] not in ("go", "unknown"):
                continue  # a good week is no comfort the morning after a bad night
            add(85 if bad else 55, key, "warn" if bad else "good", f"{label}, last 7 days", ("Your body is working harder than usual" if bad else "You're recovering well"),
                f"It's averaged {a:.0f} {unit} against a usual {usual:.0f}. " + ("Tiredness, stress, alcohol or a cold coming on can all do that." if bad else "That's usually a sign the training is sinking in."),
                ["Keep easy days properly easy", "Get to bed early for the next two nights", "If you feel unwell, rest"] if bad else ["Carry on as you are", "Don't add extra: the plan already builds up"],
                "/health", "See the trend", f"{a:.0f}", unit, _series(stats, key, today, 21), usual, every=2 if bad else 3, slot=1 if bad else 2)
            break  # they tell the same story

    nights = [float(r["sleep_total_hr"]) for r in stats if r.get("sleep_total_hr") and 0 <= (today - du._d(r["date"])).days < 7]
    usual = _usual(stats, "sleep_total_hr", today, 7, 34)
    if len(nights) >= 5 and usual:
        a = mean(nights)
        gap = a - usual
        add(53, "sleep-week", "warn" if a < 6.5 else "good" if gap >= -0.25 else "info", "Sleep, last 7 days", "A better week for sleep" if gap >= 0.25 else "Less sleep than usual" if gap <= -0.25 else "Sleeping about the same",
            f"Your usual is {du.hm(usual)} a night. The best this week was {du.hm(max(nights))} and the shortest {du.hm(min(nights))}.",
            ["Go to bed half an hour earlier tonight", "Keep the same alarm, even on days off"] if a < 7 or gap <= -0.25 else ["Keep the same bedtime this week", "Protect the night before your long day"], "/health", "See your sleep",
            du.hm(a), "a night", _series(stats, "sleep_total_hr", today, 21), usual, every=3, slot=0)

    # ── Food ──
    before = (today - timedelta(days=1)).isoformat()
    ate, fuel = next((r for r in food if str(r["date"])[:10] == before), None), day.get("fuel")
    protein, goal = (ate or {}).get("protein_g"), (fuel or {}).get("protein_g")
    if ate and protein and goal:
        short = goal - float(protein)
        why = f"You had {float(protein):.0f} g of protein against an aim of {goal} g. It protects muscle while you lose weight."
        do = ([f"Get {short:.0f} g more in today than yesterday", "A chicken breast is about 30 g", "A pot of skyr is about 15 g"] if short > 10 else ["Do the same again today", "Spread it over your meals"])
        add(70 if short > 40 else 60, "ate", "warn" if short > 40 else "good" if short <= 10 else "info", "Yesterday's food", "Short on protein" if short > 40 else "Nearly there on protein" if short > 10 else "Protein sorted",
            why, do, "/calories", "Open food", f"{int(ate['calories_eaten']):,}" if ate.get("calories_eaten") else "", "kcal" if ate.get("calories_eaten") else "",
            every=2 if short > 40 else 3, slot=0 if short > 40 else 1)
    if fuel:
        add(65, "fuel", "info", "Food today", fuel["label"], fuel["why"], [f"Aim for about {fuel['kcal']:,} kcal", f"Get {fuel['protein_g']} g of protein, spread over your meals", "Log it as you go"], "/calories", "Log food", f"{fuel['kcal']:,}", "kcal", every=3, slot=0)

    # ── The week ──
    names = {"run": ("run", "runs"), "ride": ("ride", "rides"), "brick": ("brick", "bricks"), "strength": ("strength session", "strength sessions")}
    want = {k: n for k, n in week["targets"].items() if n}
    left = {k: n - week["done"].get(k, 0) for k, n in want.items() if n > week["done"].get(k, 0)}
    days_left = 7 - today.weekday()
    if want and today.weekday() >= 2:
        total, got = sum(want.values()), sum(min(n, week["done"].get(k, 0)) for k, n in want.items())
        said = [f"{n} {names[k][n != 1]}" for k, n in left.items()]
        why = f"Still to go: {', '.join(said)}. {days_left} day{'s' if days_left != 1 else ''} left, counting today." if left else "You've done everything planned. Resting now is what makes it count."
        behind = sum(left.values()) > days_left
        add(62 if today.weekday() >= 4 else 45, "week", "warn" if behind else "good" if not left else "info", "Your week", "All done for the week" if not left else "It's a lot to squeeze in" if behind else "On course for the week",
            why, ["Pick the one that matters most, usually the long one", "Let the rest go", "Don't put two hard days together"] if behind else ["Rest, or go for a walk", "Have a look at next week"] if not left
            else ["Check which day each one is on", "Move one now if a day won't work"], "/training", "See your week", f"{got}/{total}", "sessions", every=2 if behind else 3, slot=0 if behind else 1)

    # ── Weather, when it's about to affect a ride ──
    items = {d["date"]: d["items"] for d in week["days"] + day["next_week"]["days"]}
    for f in day["forecast"][:3]:
        rides = [i for i in items.get(f["date"], []) if i["state"] in ("planned", "suggested", "commute") and i["sport"] in ("ride", "brick")]
        if rides and f["state"] in ("grim", "window"):
            when = "Today" if f["date"] == iso else du._d(f["date"]).strftime("%A")
            add(68 if f["date"] == iso else 58, "weather", "warn", "Riding weather", f"{when}: {f['text'][0].lower()}{f['text'][1:]}",
                f"You have {'the ride to work' if rides[0]['state'] == 'commute' else _in_title(rides[0])} on. " + ("Part of the day is fine, so timing matters." if f["state"] == "window" else "It's not much fun, and less safe, on a bike."),
                _steps(rides[0].get("weather") or "")[:3] or (["Go in the dry spell"] if f["state"] == "window" else ["Ride indoors, or swap it with another day"]), "/training", "See the forecast",
                f"{round(f['high'])}°" if f.get("high") is not None else "", "at best" if f.get("high") is not None else "")
            break

    # ── Slower stories take turns ──
    w = day.get("weight")
    if w and w["status"] != "learning":
        worry = w["status"] in ("too_fast", "up")
        rate = w.get("rate_kg_week")
        text = (f"{'Down' if rate < 0 else 'Up'} {abs(rate):.1f} kg a week. " if rate and abs(rate) >= 0.05 else "") + _steps(w["note"])[0] + "."
        kilos = [v / 2.20462 if v else None for v in _series(stats, "weight_lbs", today, 28)]
        add(72 if worry else 57, "weight", "warn" if worry else "good" if w["status"] in ("on_track", "reached") else "info", "Weight, 7-day average",
            f"{w['to_go_kg']} kg to your goal" if w["to_go_kg"] else "At your goal", text, WEIGHT_DO[w["status"]], "/health", "See the trend", f"{w['kg']}", "kg", kilos, every=2 if worry else 3, slot=1 if worry else 0)
    race = day.get("next_race")
    if race:
        rating = race.get("rating") or {}
        part = next((p for p in rating.get("parts", []) if p["name"] == rating.get("weakest")), None)
        soon = race["days"] <= 14
        add(90 if soon else 56, "race", RAG.get(rating.get("rag"), "info"), "Next race", race["name"],
            f"{part['name']} is what needs the most work. {part['text']}" if part else "Everything is on course.",
            ["Don't try to get fitter now: arrive fresh", "Read through your race plan", "Practise your race breakfast"] if soon else
            {"Consistency": ["Put this week's sessions in your calendar", "Do a short one rather than none"], "Health": ["Put sleep first this week", "Keep easy days easy"],
             "Running": ["Do this week's long run, however slowly", "Build it a little at a time"], "Riding": ["Do this week's long ride", "Eat every half hour on it"]}.get(part["name"] if part else "", ["Keep to the plan", "Do this week's long session"]), "/season", "See your races", str(race["days"]), "day to go" if race["days"] == 1 else "days to go", every=1 if soon else 3, slot=0 if soon else 1)
    lows = sorted((b for b in day["basics"] if b.get("pct") is not None and b["pct"] < 85 and b["label"] != "Strength"), key=lambda b: b["pct"])[:3]
    if lows:
        low = lows[round_ % len(lows)]
        about, do = HABIT.get(low["label"], ("", ["Pick one small change for today"]))
        if low["label"] == "Steps":  # about 100 steps a minute
            do = [x.format(n=max(10, min(45, round((8000 - float(low["have"].replace(",", ""))) / 100 / 5) * 5))) for x in do]
        add(54, "habit", "warn" if low["pct"] < 60 else "info", "Last 7 days", f"{low['label']} is {'the easiest' if low is lows[0] else 'an easy'} win", f"You're at {low['have']}. The aim is {low['goal']}. {about}", do, "/health", "See the detail", low["have"].split()[0], "", every=3, slot=2)
    links = [(h, x) for h in habits for x in h["links"]]
    if links:
        h, x = links[round_ % len(links)]
        add(52, "pattern", "good" if x["good"] else "info", "A pattern in your data", h["label"], f"The next morning: {x['text']}, over {x['days']} days. {x['note'] or 'A link, not proof of a cause.'}",
            PATTERN_DO.get(h.get("key"), (["Change one thing for a week and compare"], ["Keep it up"]))[bool(x["good"])], "/mind", "See the patterns", every=3, slot=1)
    old = [g for g in grateful if (today - du._d(g["date"])).days >= 6]
    if old:
        g = old[round_ % len(old)]
        add(40, "grateful", "good", du._d(g["date"]).strftime("On %A %-d %B you were thankful for"), g["text"][:160], "Looking back at good days makes the next ones easier to notice.", ["Add one from today in tonight's check-in"], "/mind", "See them all", every=3, slot=0)

    # ── Looking back at the training ──
    mine = [(du.sport(a["activity_type"]), (today - du._d(str(a["date"])[:10])).days, a) for a in acts]
    trained = [sum(a.get("duration_s") or 0 for k, ago, a in mine if k != "other" and lo <= ago < lo + 28) / 3600 for lo in (0, 28)]
    if min(trained) >= 2:
        before_ = trained[1]
        up = trained[0] - before_
        add(51, "month", "good" if up >= 0 else "info", "Training, last 4 weeks", "More than the month before" if up >= 1 else "A lighter month" if up <= -1 else "Steady as you go",
            f"That's against {before_:.0f} hours in the four weeks before. " + ("Building up bit by bit is what makes you fitter." if up >= -1 else "Fine if you meant it. Fitness fades slowly, so it's easy to pick back up."),
            ["Add a little at a time", "Take an easier week when your legs feel heavy"] if up >= 1 else ["Do the next easy session, however short", "Put this week's sessions in your calendar"] if up <= -1 else ["Keep turning up", "Make your long day slightly longer"],
            "/training", "See your training", f"{trained[0]:.0f}", "hours", every=3, slot=2)
    far = {k: max(((a.get("distance_m") or 0, ago, a) for kind, ago, a in mine if kind == k and a.get("distance_m")), key=lambda x: x[0], default=None) for k in ("run", "ride")}
    far = {k: v for k, v in far.items() if v}
    if far:
        k = sorted(far)[round_ % len(far)]
        metres, ago, a = far[k]
        add(49, "longest", "good", "Last 8 weeks", f"Your longest {k}", f"On {du._d(str(a['date'])[:10]).strftime('%A %-d %B')}, in {du.hm((a.get('duration_s') or 0) / 3600)}. Your longest session sets how far you can comfortably race.",
            ["Make the next one only a little longer", "Keep the whole thing easy", "Eat and drink on the way" if k == "ride" else "Take walk breaks if you need them"],
            "/running" if k == "run" else "/cycling", f"See your {k}s", f"{metres / 1000:.1f}", "km", every=3, slot=2)

    n = turn % len(TIPS)
    if TIPS[n][0] == KIT_TIP and kit_for:
        n = (n + len(TIPS) // 2) % len(TIPS)  # there's a real one in the deck
    title, why, do, href, link = TIPS[n]
    if title == KIT_TIP and not hours:
        do = [*do, "Add your location in Settings, and this card will say what to wear"]
    add(15, f"tip-{n}", "info", "Worth knowing", title, why, do, href, link)

    cards.sort(key=lambda c: -c[0])
    return [c for _, c in cards[:MOST]]
