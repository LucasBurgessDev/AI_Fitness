"""Every card and chart in the coach's chat says what, why and how."""
import os
import sys
from datetime import timedelta

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "adk_cycling"))
import advice  # noqa: E402
import coach_cards as cc  # noqa: E402
import season_data as sd  # noqa: E402
from test_injuries import app  # noqa: E402, F401


@pytest.fixture
def data(app, monkeypatch):  # noqa: F811
    """Sixty days of everything the cards read. Change `now` to change the last week."""
    now = {"sleep_total_hr": 7.5, "steps": 9000, "v": 100.0, "calories_eaten": 1500, "protein_g": 90, "from_garmin": False}
    today = sd.today_local()

    def rows(sql):
        out = []
        for i in range(60):
            v = now["v"] if i < 7 else 100.0
            out.append({"date": today - timedelta(days=i), "v": v, "sleep_deep_hr": 1.2, "sleep_rem_hr": 1.5, "sleep_light_hr": 4, "sleep_score": 80, "is_estimated_biometrics": False, **{k: x for k, x in now.items() if k != "v"}})
        return out
    monkeypatch.setattr(sd, "_query", rows)
    day = sd.get_today()
    monkeypatch.setattr(sd, "get_today", lambda: {**day, "fuel": {"label": "Easy", "why": "Light day.", "kcal": 2100, "protein_g": 160}, "weight": {"status": now.get("weight", "on_track")},
                                                  "readiness": {**day["readiness"], "avoid": now.get("avoid", [])}})
    monkeypatch.setattr(sd, "get_review", lambda: {"week": "2026-12-14", "end": "2026-12-20", "good": ["Trained."], "slipped": [], "change": {"title": "Log food on 5 days", "why": "You logged 2."}})
    monkeypatch.setattr(sd, "get_patterns", lambda: {"habits": [{"key": "drinks", "label": "Drinks", "state": "link", "links": [{"text": "slept less", "good": False}]}]})
    sky = {"icon": "", "text": "Dry", "low": 3, "high": 8}
    monkeypatch.setattr(sd, "_outlook", lambda: ({(today + timedelta(days=i)).isoformat(): {**sky, "state": s} for i, s in enumerate(("good", "good", "good", "window", "grim"))}, None))
    return now


def complete(c):
    assert c["title"] and c["why"] and 1 <= len(c["do"]) <= 5 and all(x and not x.endswith(".") for x in c["do"]), c


def test_every_card(data):
    for name, card in cc.CARDS.items():
        complete(card(""))
    sd.save_injury({"area": "knee", "side": "left", "pain": 5, "status": "active"})
    complete(cc.injuries_card(""))


def test_every_chart(data):
    assert set(cc.READING) == set(cc.METRICS)
    for m in cc.METRICS:
        complete(cc.chart([m], 30))
    complete(cc.chart(["sleep", "mood"], 90))


def test_a_chart_only_says_fix_it_when_it_needs_fixing(data):
    data["v"] = 80.0
    fix = lambda m: cc.chart([m], 30)["do"] == cc.READING[m][2]
    assert fix("hrv") and not fix("resting_heart_rate") and not fix("stress")
    data["v"] = 120.0
    assert fix("resting_heart_rate") and fix("stress") and not fix("hrv")
    assert cc._reading([{"key": "sleep", "now": 5.5, "before": 5.5}])[1] == cc.READING["sleep"][2]  # steady, but not enough
    assert cc._reading([{"key": "sleep", "now": None, "before": None}])[1] == cc.READING["sleep"][3]


def test_the_weight_chart_goes_by_the_same_verdict_as_the_app(data):
    data["weight"] = "too_fast"
    assert "Eat a bit more" in cc.chart(["weight"], 30)["do"][0]


def test_food_says_whats_left(data):
    assert "600 kcal left" in cc.food_card("")["do"][0] and "70 g more protein" in cc.food_card("")["do"][1]
    data["calories_eaten"] = 2500
    assert "don't skip meals" in cc.food_card("")["do"][0]


def test_weather_names_the_days(data):
    do = cc.weather_card("")["do"]
    assert do[0].count(",") == 1 and " and " in do[0] and do[2].startswith("Stay indoors")


def test_nobody_is_told_to_run_on_an_injury(data):
    race = {"days": 60, "rating": {"weakest": "Running", "parts": [{"name": "Running", "text": "Longest is 5 km."}]}}
    assert "long run" in advice.race_advice(race)[1][0]
    assert not any("run" in x for x in advice.race_advice(race, ["run"])[1])
    data["avoid"] = ["run"]
    assert "pain-free" in cc.build_up_card("")["do"][0]
