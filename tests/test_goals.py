import os
import sys
from datetime import date, timedelta

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "adk_cycling"))
import achievements as ac  # noqa: E402
import goals  # noqa: E402

MON = date(2027, 1, 11)
OLD = {"weekly_cycling_km": {"target": 120, "enabled": True}, "weekly_active_days": {"target": 4, "enabled": True},
       "weekly_steps": {"target": 70000, "enabled": True}, "target_weight_kg": {"target": 82, "enabled": True},
       "weekly_running_km": {"target": 10, "enabled": True}}
day = lambda n: (MON + timedelta(days=n)).isoformat()


def test_old_settings_become_six_circles_and_later_choices_stand():
    new = goals.upgrade(OLD)
    assert sum(v["enabled"] for v in new.values()) == 6
    assert new["weekly_active_days"]["target"] == 5 and new["weekly_cycling_km"]["target"] == 120
    assert new["weekly_steps"] == {"target": 70000, "enabled": False}
    chosen = {**new, "weekly_active_days": {"target": 4, "enabled": True}, "weekly_steps": {"target": 60000, "enabled": True}}
    assert goals.upgrade(chosen) == chosen


def test_weeks_count_only_their_own_days():
    acts = [{"activity_type": "strength_training", "date": day(n)} for n in (-1, 0, 6, 7)]
    w = goals.weekly(MON, acts, [{"date": day(2), "weight_lbs": 198.416}, {"date": day(3), "weight_lbs": None}], [day(0), day(1), day(1), day(-3)], 1)
    assert [(x["strength"], x["food_days"], x["weight_kg"]) for x in w] == [(1, 1, None), (2, 2, 90.0)]


def test_start_weight_ignores_earlier_attempts():
    assert goals.start_weight([{"date": "2026-08-01", "weight_lbs": 180}] + [{"date": f"2026-12-0{i}", "weight_lbs": 198.416} for i in (1, 4, 7)]) == 90.0
    assert goals.start_weight([]) is None


def test_strength_follows_the_plan_down_and_is_never_a_hit_at_nothing():
    k = goals.upgrade(OLD)
    assert [goals.for_stage(k, p)["weekly_strength"]["target"] for p in ("foundation", "build", "taper")] == [2, 1, 0]
    assert not ac.weekly_hits({"weekly_strength": goals.for_stage(k, "taper")["weekly_strength"]}, {"strength": 0}, day(0))
    assert ac.weekly_hits(k, {"active_days": 5, "strength": 1, "food_days": 6}, day(0))[0]["key"] == "weekly_active_days"
