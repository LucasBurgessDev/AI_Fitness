import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "pipeline"))
from garmin_food_daily import day_food, shape  # noqa: E402


class Api:
    def __init__(self, summary, log=None):
        self.summary, self.log = summary, log

    def get_user_summary(self, day):
        return self.summary

    def get_nutrition_daily_food_log(self, day):
        if self.log is None:
            raise RuntimeError("403")
        return self.log


def test_calories_from_the_summary_when_there_is_no_nutrition_log():
    assert day_food(Api({"consumedKilocalories": 2104.0}), "2026-12-22") == {
        "date": "2026-12-22", "calories": 2104, "protein_g": None}


def test_nothing_logged_is_nothing_not_zero():
    assert day_food(Api({"consumedKilocalories": None}), "2026-12-22") is None
    assert day_food(Api({"consumedKilocalories": 0}, {}), "2026-12-22") is None


def test_protein_when_garmin_has_it():
    r = day_food(Api({"consumedKilocalories": 2100}, {"dailyNutritionContent": {"calories": 2100, "protein": 131.5}}), "2026-12-22")
    assert r["protein_g"] == 131.5


def test_log_shape_never_contains_values():
    assert shape({"a": 5, "b": [{"name": "toast"}]}) == {"a": "int", "b": [{"name": "str"}]}
