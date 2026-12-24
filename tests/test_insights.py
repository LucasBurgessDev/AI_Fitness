import os
import sys
from datetime import date, datetime, timedelta

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "adk_cycling"))
import insights  # noqa: E402

NOW = datetime(2026, 12, 24, 7, 55)


def stats(n=30, **today):
    rows = [{"date": (NOW.date() - timedelta(days=i)).isoformat(), "sleep_total_hr": 7.0, "rhr": 50, "hrv_avg": 60, "weight_lbs": 198} for i in range(n)]
    rows[0].update(today)
    return rows


def day(**k):
    monday = date(2026, 12, 21)
    days = lambda m: [{"date": (m + timedelta(days=i)).isoformat(), "items": []} for i in range(7)]
    return {"date": "2026-12-24", "readiness": {"verdict": "ease", "headline": "Take the edge off", "advice": "You only slept 5 h."}, "sessions": [], "extras": [], "done": [],
            "week": {"targets": {"run": 3, "ride": 2, "brick": 0, "strength": 2}, "done": {"run": 1, "ride": 2, "brick": 0, "strength": 1}, "days": days(monday)},
            "next_week": {"days": days(monday + timedelta(days=7))}, "forecast": [], "fuel": None, "weight": None, "next_race": None, "basics": [], **k}


def build(d=None, s=None, food=(), habits=(), old=(), now=NOW):
    return insights.build(now, d or day(), s if s is not None else stats(), list(food), list(habits), list(old))


def by(cards):
    return {c["key"]: c for c in cards}


def test_last_night_leads_with_its_own_usual():
    c = build(s=stats(sleep_total_hr=5.0))[0]
    assert c["key"] == "ready" and c["tone"] == "warn" and c["usual"] == 7.0 and len(c["spark"]) == 14 and c["spark"][-1] == 5.0
    assert "usual night" in c["text"]


def test_a_new_phone_with_no_data_gets_no_blank_cards():
    d = day(readiness={"verdict": "unknown", "headline": "", "advice": ""})
    assert all(c["title"] for c in build(d, [])) and "ready" not in by(build(d, []))


def test_a_changed_session_says_so():
    s = {"title": "Easy ride", "minutes": 40, "how": "Light.", "note": "Instead of: Hard ride. Move that to a day you feel fresher."}
    c = by(build(day(extras=[s])))["training"]
    assert "changed" in c["label"] and c["text"].startswith("Instead of: Hard ride") and c["value"] == "40"


def test_a_rising_resting_heart_rate_is_raised():
    s = stats()
    for r in s[:7]:
        r["rhr"] = 55
    assert by(build(s=s))["rhr"]["tone"] == "warn" and "rhr" not in by(build())


def test_protein_is_compared_with_the_goal():
    fuel = {"protein_g": 162, "kcal": 2100, "label": "Easy day", "why": "Light."}
    ate = {"date": "2026-12-23", "calories_eaten": 1900, "protein_g": 100}
    c = by(build(day(fuel=fuel), food=[ate]))["ate"]
    assert c["tone"] == "warn" and "62 g more" in c["text"]
    assert "ate" not in by(build(day(fuel=fuel), food=[{**ate, "date": "2026-12-22"}]))


def test_the_deck_is_short_and_the_slow_stories_take_turns():
    race = {"name": "Lake 62", "days": 146, "rating": {"rag": "amber", "weakest": "Run distance", "parts": [{"name": "Run distance", "text": "Longest is 5.8 km."}]}}
    weight = {"kg": 90.1, "to_go_kg": 8.1, "rate_kg_week": -0.3, "status": "on_track", "note": "Steady."}
    full = day(next_race=race, weight=weight, basics=[{"label": "Steps", "have": "5,900", "goal": "8,000 a day", "pct": 74}], fuel={"protein_g": 162, "kcal": 2100, "label": "Easy", "why": "Light."})
    old = [{"date": "2026-12-01", "text": "Coffee"}]
    decks = [set(by(build({**full, "date": (NOW + timedelta(days=i)).date().isoformat()}, s=[{**r, "date": (date.fromisoformat(r["date"]) + timedelta(days=i)).isoformat()} for r in stats()],
                          old=old, now=NOW + timedelta(days=i)))) for i in range(6)]
    assert all(3 <= len(d) <= insights.MOST and {"ready", "training"} <= d for d in decks) and len({frozenset(d) for d in decks}) > 1
    assert "race" in by(build(day(next_race={**race, "days": 5})))
