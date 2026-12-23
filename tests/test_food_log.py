import os
import sys
from datetime import date, datetime, timedelta

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "adk_cycling"))
import duathlon as du  # noqa: E402
import food_ai  # noqa: E402
import food_log as fl  # noqa: E402
import season_data  # noqa: E402
import session_store  # noqa: E402

ME, DAY = "me@example.com", "2027-01-20"


def meal(title="Porridge", kcal=380, protein=14, **k):
    return {"title": title, "items": [{"name": title, "kcal": kcal, "protein_g": protein}], "how": "words", **k}


@pytest.fixture
def days(monkeypatch):
    """What the day's total row says; `before` is what it held to start with."""
    state = {"before": [], "row": None}
    monkeypatch.setattr(session_store, "_GCS_BUCKET", "")
    monkeypatch.setattr(fl, "_local", {})
    monkeypatch.setattr(season_data, "_query", lambda sql: state["before"])
    monkeypatch.setattr(season_data, "save_food", lambda day, v, add=False: state.update(row=v))
    return state


def test_meals_add_up_and_saving_twice_does_not_add_twice(days):
    fl.save(ME, DAY, meal(id="aaaaaaaa"))
    fl.save(ME, DAY, meal(id="aaaaaaaa"))
    now = fl.save(ME, DAY, meal("Curry", 800, 40, id="bbbbbbbb"))
    assert [m["title"] for m in now] == ["Porridge", "Curry"]
    assert (days["row"]["calories_eaten"], days["row"]["protein_g"], days["row"]["notes"]) == (1180, 54, season_data.BY_MEAL)
    fl.save(ME, DAY, meal("Curry", 700, 40, id="bbbbbbbb"))
    assert days["row"]["calories_eaten"] == 1080


def test_myfitnesspal_is_never_counted_until_they_say_so(days, monkeypatch):
    mfp = {"kcal": 900}
    monkeypatch.setattr(season_data, "_query", lambda sql: [{"date": DAY, "calories_eaten": mfp["kcal"], "protein_g": None, "from_garmin": True, "notes": None}])
    flagged = lambda: [(b["day"], b["kcal"], b["counted"]) for b in fl.both(ME, date(2027, 1, 21))]
    assert flagged() == []                                        # only MyFitnessPal: nothing to warn about
    fl.save(ME, DAY, meal(id="aaaaaaaa"))
    assert days["row"]["calories_eaten"] == 380 and flagged() == [(DAY, 900, 0)]
    fl.settle_mfp(ME, DAY, True)                                  # different food
    assert days["row"]["calories_eaten"] == 1280 and flagged() == []
    fl.settle_mfp(ME, DAY, True)                                  # tapped twice
    assert days["row"]["calories_eaten"] == 1280
    mfp["kcal"] = 1500                                            # it's grown since
    assert flagged() == [(DAY, 1500, 900)]
    fl.settle_mfp(ME, DAY, True)
    assert days["row"]["calories_eaten"] == 1880
    fl.settle_mfp(ME, DAY, False)
    mfp["kcal"] = 1600
    assert flagged() == []                                        # they've dealt with this day
    fl.remove(ME, DAY, "aaaaaaaa")                                # none of ours left: back to MyFitnessPal alone
    assert days["row"]["calories_eaten"] is None and flagged() == []
    fl.save(ME, DAY, meal(id="cccccccc"))
    assert flagged() == [(DAY, 1600, 0)]                          # starting again asks again


def test_a_typed_total_is_not_lost_when_a_meal_is_added(days):
    days["before"] = [{"calories_eaten": 1500, "protein_g": 90, "from_garmin": False, "notes": ""}]
    fl.save(ME, DAY, meal())
    assert days["row"]["calories_eaten"] == 1880


def test_a_whole_day_total_tops_up_the_meals(days):
    assert fl.set_total(ME, DAY, 2000, 100) is False
    fl.save(ME, DAY, meal())
    assert fl.set_total(ME, DAY, 2000, 100) is True
    assert (days["row"]["calories_eaten"], days["row"]["protein_g"]) == (2000, 100)
    with pytest.raises(ValueError, match="already come to 2,000"):
        fl.set_total(ME, DAY, 1500, None)


@pytest.mark.parametrize("bad", [{"items": []}, meal(kcal=-5), meal(kcal=0), meal(kcal="lots"), meal(kcal=99999), meal(kcal=float("nan"))])
def test_nonsense_is_not_saved(days, bad):
    with pytest.raises(ValueError):
        fl.save(ME, DAY, bad)
    assert days["row"] is None


def test_usuals_put_breakfast_first_in_the_morning():
    made = lambda title, d, hour, **k: {**fl.clean(meal(title, **k)), "at": f"{d}T{hour:02d}:00:00+00:00"}
    past = {}
    for n in range(1, 6):
        d = (date(2027, 1, 20) - timedelta(days=n)).isoformat()
        past[d] = [made("Porridge", d, 8, kcal=300 + n), made("Curry", d, 19)]
    past["2027-01-19"].append({**made("From MyFitnessPal", "2027-01-19", 9), "how": "mfp"})
    at = lambda h: [u["title"] for u in fl.usuals(past, datetime(2027, 1, 20, h))]
    assert at(8) == ["Porridge", "Curry"] and at(19) == ["Curry", "Porridge"]
    assert fl.usuals(past, datetime(2027, 1, 20, 8))[0]["kcal"] == 301  # the latest version


def item(**k):
    return food_ai.Item(**{"name": "Curry", "amount": "a bowl", "kcal": 800, "kcal_low": 600, "kcal_high": 1100, "protein_g": 40, **k})


def test_only_sane_estimates_get_through():
    ask = lambda items, **k: food_ai.shape(food_ai.Meal(**{"kind": "meal", "title": "Curry", "items": items, "question": "", "options": [], **k}))
    assert ask([item(kcal=1e9, protein_g=-3)])["items"][0] | {} == {"name": "Curry", "amount": "a bowl", "kcal": 5000, "protein_g": 0, "low": 600, "high": 5000}
    assert ask([item(kcal=100, protein_g=200)])["items"][0]["protein_g"] <= 26  # protein alone can't outweigh the calories
    assert ask([])["kind"] == "not_food"
    one = [food_ai.Option(label="Yes", kcal=0, protein_g=0, scale=1, item=0)]
    assert ask([item()], question="Oil?", options=one)["question"] == ""
    two = ask([item()], question="Oil?", options=one + [food_ai.Option(label="Lots", kcal=120, protein_g=0, scale=0, item=7)])
    assert two["question"] == "Oil?" and (two["options"][1]["scale"], two["options"][1]["item"]) == (1, -1)


# ── The log against the scales ──
def test_target_only_moves_when_the_scales_clearly_disagree():
    today = date(2027, 2, 20)
    back = lambda n: (today - timedelta(days=n)).isoformat()

    def drift(kg_week, gap=500, every=3, wobble=0.0, days=42):
        stats = [{"date": back(n), "cals_total": 2700, "weight_lbs": (88 + kg_week / 7 * -n + (wobble if n % 2 else -wobble)) * 2.20462 if n % every == 0 else None} for n in range(days + 1)]
        return du.food_drift(stats, [{"date": back(n), "calories_eaten": 2700 - gap} for n in range(1, days + 1)], today)
    assert drift(-0.45) == 0                      # 500 a day is about 0.45 kg a week
    assert 150 <= drift(-0.1) <= 200              # logged 500 under, but hardly losing
    assert drift(-0.9) < 0                        # losing faster than logged: eat more
    assert drift(-0.1, wobble=2.5, every=5) == 0  # too noisy to say
    assert drift(-0.1, days=14) == 0              # too soon
    fuel = lambda d: du.fuel_target("easy", 88, [{"date": back(n), "cals_total": 2700, "cals_active": 900} for n in range(1, 15)], [], [], "foundation", today, None, "", d)
    assert fuel(0)["kcal"] - fuel(100)["kcal"] == 100
    assert fuel(200)["kcal"] >= 1800              # never under resting burn
