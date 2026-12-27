"""
The day's top insights, one card each, for the catch-up deck. Pure: season_data.get_insights
does the reading.

Last night, today's training and anything worrying are always in. The slower stories (weight,
the next race, habits) take turns, so the deck isn't the same seven cards every morning.
A card needs something to say: no data means no card, never a blank one.

Card: {key, tone: good|warn|bad|info, label, title, text, value, unit, spark, usual, link: {href, text}}
"""
from __future__ import annotations

from datetime import date, datetime, timedelta
from statistics import mean, median
from typing import Any, Optional

import duathlon as du

MOST = 7
TONE = {"go": "good", "ease": "warn", "swap": "warn", "rest": "bad"}
RAG = {"green": "good", "amber": "warn", "red": "bad"}


def _series(stats: list[dict], key: str, today: date, days: int = 14) -> list[Optional[float]]:
    """Oldest first, one per day, None where there's nothing."""
    by = {du._d(r["date"]): r.get(key) for r in stats}
    return [float(v) if (v := by.get(today - timedelta(days=i))) else None for i in range(days - 1, -1, -1)]


def _usual(stats: list[dict], key: str, today: date, first: int = 1, last: int = 28) -> Optional[float]:
    xs = [float(r[key]) for r in stats if r.get(key) and first <= (today - du._d(r["date"])).days <= last]
    return median(xs) if len(xs) >= 7 else None


def build(now: datetime, day: dict[str, Any], stats: list[dict], food: list[dict], habits: list[dict], grateful: list[dict]) -> list[dict]:
    """`stats` is newest first, `food` is finished days only, `habits` is from patterns.py."""
    today, iso = now.date(), now.date().isoformat()
    turn = today.toordinal()
    cards: list[tuple[int, dict]] = []

    def add(rank: int, key: str, tone: str, label: str, title: str, text: str, href: str, link: str,
            value: str = "", unit: str = "", spark: Optional[list] = None, usual: Optional[float] = None) -> None:
        enough = spark and sum(v is not None for v in spark) >= 4
        cards.append((rank, {"key": key, "tone": tone, "label": label, "title": title, "text": text.strip(), "value": value, "unit": unit,
                             "spark": spark if enough else None, "usual": usual if enough else None, "link": {"href": href, "text": link}}))

    ready, week = day["readiness"], day["week"]
    latest = stats[0] if stats and str(stats[0]["date"])[:10] == iso else {}

    # ── Last night ──
    slept = latest.get("sleep_total_hr")
    if ready["verdict"] != "unknown":
        usual = _usual(stats, "sleep_total_hr", today)
        # "Keep the session but make it easy" makes no sense with no session.
        free = not day["sessions"] and not day["extras"] and ready["verdict"] == "ease"
        text = f"{ready.get('because') or ''} There's nothing planned, so let it be a proper rest day." if free and not day["done"] else ready["advice"]
        if slept and usual and abs(slept - usual) >= 0.75:
            text += f" Your usual night is {du.hm(usual)}."
        add(100, "ready", TONE.get(ready["verdict"], "info"), "Last night" if slept else "How you are", ready["headline"], text, "/health", "See your sleep",
            du.hm(slept) if slept else "", "asleep" if slept else "", _series(stats, "sleep_total_hr", today) if slept else None, usual)

    # ── Today's training ──
    todo = [s for s in day["sessions"] if s.get("status") != "completed"] + day["extras"]
    done = [d["title"] for d in day["done"]]
    if todo:
        s = todo[0]
        mins, note = s.get("target_duration_min") or s.get("minutes"), s.get("note") or ""
        changed = note.startswith("Instead of")
        text = " ".join(x for x in (note, s.get("how") or s.get("description")) if x)
        if len(todo) > 1:
            text += f" Then: {todo[1]['title']}."
        add(95, "training", "warn" if changed else "info", "Today's plan has changed" if changed else "Today's training", s["title"], text, "/training", "See your week",
            str(mins or ""), "min" if mins else "")
    elif done:
        add(80, "training", "good", "Today's training", f"{done[0]}: done", "That's today's work in the bank. Eat something with protein and take it easy.", "/training", "See your week")
    elif ready["verdict"] != "rest":
        add(80, "training", "info", "Today's training", "Rest day", "Nothing planned. Rest is when the training turns into fitness.", "/training", "See your week")

    # ── Injuries: how it's going, and any pattern behind it ──
    for i in day.get("injuries") or []:
        scores = [r["pain"] for r in i["readings"]][-21:]
        ask = next((a for a in i["actions"] if a["kind"] in ("stage", "score")), None)
        add(84, f"injury-{i['id']}", "bad" if i["pain"] >= 6 or i["trend"] == "worse" else "good" if i["trend"] == "easing" else "warn", f"{i['name']}, day {i['days'] + 1}",
            ask["title"] if ask else i["stage_label"], (ask["why"] + " " if ask else "") + i["effect"], "/injuries", "Open it", str(i["pain"]), "out of 10", scores)
    # New ones lead. The rest take turns, so they aren't nagged about daily.
    known = day.get("injury_trends") or []
    slow = [t for t in known if not t["fresh"]]
    for t in [t for t in known if t["fresh"]][:2] + ([slow[turn % len(slow)]] if slow else []):
        add(88 if t["fresh"] else 59 if turn % 2 else 22, f"injury-{t['key']}", t["tone"], "A pattern in your injuries", t["title"], t["text"], "/injuries", "See the history")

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
                f"It's averaged {a:.0f} {unit} against a usual {usual:.0f}. " + ("Tiredness, stress, alcohol or a cold coming on can all do that. Keep the easy days easy."
                                                                                  if bad else "Usually a sign the training is sinking in."),
                "/health", "See the trend", f"{a:.0f}", unit, _series(stats, key, today, 21), usual)
            break  # they tell the same story

    # ── Food ──
    before = (today - timedelta(days=1)).isoformat()
    ate, fuel = next((r for r in food if str(r["date"])[:10] == before), None), day.get("fuel")
    protein, goal = (ate or {}).get("protein_g"), (fuel or {}).get("protein_g")
    if ate and protein and goal:
        short = goal - float(protein)
        text = f"You had {float(protein):.0f} g of protein. " + (f"The aim is {goal} g, so {short:.0f} g more today: a chicken breast is about 30 g, a pot of skyr about 15 g."
                                                               if short > 10 else f"That covers your {goal} g, which protects muscle while you lose weight.")
        add(70 if short > 40 else 60, "ate", "warn" if short > 40 else "good" if short <= 10 else "info", "Yesterday's food", "Short on protein" if short > 40 else "Nearly there on protein" if short > 10 else "Protein sorted",
            text, "/calories", "Open food", f"{int(ate['calories_eaten']):,}" if ate.get("calories_eaten") else "", "kcal" if ate.get("calories_eaten") else "")
    if fuel:
        add(65, "fuel", "info", "Food today", fuel["label"], f"{fuel['why']} Aim for {fuel['protein_g']} g of protein.", "/calories", "Log food", f"{fuel['kcal']:,}", "kcal")

    # ── The week ──
    names = {"run": ("run", "runs"), "ride": ("ride", "rides"), "brick": ("brick", "bricks"), "strength": ("strength session", "strength sessions")}
    want = {k: n for k, n in week["targets"].items() if n}
    left = {k: n - week["done"].get(k, 0) for k, n in want.items() if n > week["done"].get(k, 0)}
    days_left = 7 - today.weekday()
    if want and today.weekday() >= 2:
        total, got = sum(want.values()), sum(min(n, week["done"].get(k, 0)) for k, n in want.items())
        said = [f"{n} {names[k][n != 1]}" for k, n in left.items()]
        text = f"Still to go: {', '.join(said)}. {days_left} day{'s' if days_left != 1 else ''} left, counting today." if left else "Everything planned for the week is done."
        behind = sum(left.values()) > days_left
        add(62 if today.weekday() >= 4 else 45, "week", "warn" if behind else "good" if not left else "info", "Your week", "All done for the week" if not left else "It's a lot to squeeze in" if behind else "On course for the week",
            text + (" Pick what matters most and let the rest go." if behind else ""), "/training", "See your week", f"{got}/{total}", "sessions")

    # ── Weather, when it's about to affect a ride ──
    items = {d["date"]: d["items"] for d in week["days"] + day["next_week"]["days"]}
    for f in day["forecast"][:3]:
        rides = [i for i in items.get(f["date"], []) if i["state"] in ("planned", "suggested", "commute") and i["sport"] in ("ride", "brick")]
        if rides and f["state"] in ("grim", "window"):
            when = "Today" if f["date"] == iso else du._d(f["date"]).strftime("%A")
            add(68 if f["date"] == iso else 58, "weather", "warn", "Riding weather", f"{when}: {f['text'][0].lower()}{f['text'][1:]}",
                rides[0].get("weather") or f"You have {rides[0]['title'][0].lower()}{rides[0]['title'][1:]} on.", "/training", "See the forecast",
                f"{round(f['high'])}°" if f.get("high") is not None else "", "at best" if f.get("high") is not None else "")
            break

    # ── Slower stories take turns ──
    w = day.get("weight")
    if w and w["status"] != "learning":
        worry = w["status"] in ("too_fast", "up")
        rate = w.get("rate_kg_week")
        text = (f"{'Down' if rate < 0 else 'Up'} {abs(rate):.1f} kg a week. " if rate and abs(rate) >= 0.05 else "") + w["note"]
        kilos = [v / 2.20462 if v else None for v in _series(stats, "weight_lbs", today, 28)]
        add((72 if worry else 57) if turn % 3 == 0 or worry and turn % 2 == 0 else 20, "weight", "warn" if worry else "good" if w["status"] in ("on_track", "reached") else "info", "Weight, 7-day average",
            f"{w['to_go_kg']} kg to your goal" if w["to_go_kg"] else "At your goal", text, "/health", "See the trend", f"{w['kg']}", "kg", kilos)
    race = day.get("next_race")
    if race:
        rating = race.get("rating") or {}
        part = next((p for p in rating.get("parts", []) if p["name"] == rating.get("weakest")), None)
        soon = race["days"] <= 14
        add(90 if soon else 56 if turn % 3 == 1 else 18, "race", RAG.get(rating.get("rag"), "info"), "Next race", race["name"],
            f"{part['name']} is what needs the most work. {part['text']}" if part else "Everything is on course.", "/season", "See your races", str(race["days"]), "day to go" if race["days"] == 1 else "days to go")
    low = min((b for b in day["basics"] if b.get("pct") is not None and b["pct"] < 85 and b["label"] != "Strength"), key=lambda b: b["pct"], default=None)
    if low:
        add(54 if turn % 3 == 2 else 30, "habit", "warn" if low["pct"] < 60 else "info", "Last 7 days", f"{low['label']} is the easiest win", f"You're at {low['have']}. The aim is {low['goal']}.", "/health", "See the detail", low["have"].split()[0], "")
    links = [(h, x) for h in habits for x in h["links"]]
    if links:
        h, x = links[turn % len(links)]
        add(52 if turn % 2 else 25, "pattern", "good" if x["good"] else "info", "A pattern in your data", h["label"], f"The next morning: {x['text']}, over {x['days']} days. {x['note'] or 'A link, not proof of a cause.'}", "/mind", "See the patterns")
    old = [g for g in grateful if (today - du._d(g["date"])).days >= 6]
    if old:
        g = old[turn % len(old)]
        add(40, "grateful", "good", du._d(g["date"]).strftime("On %A %-d %B you were thankful for"), g["text"][:160], "", "/mind", "See them all")

    cards.sort(key=lambda c: -c[0])
    return [c for _, c in cards[:MOST]]
