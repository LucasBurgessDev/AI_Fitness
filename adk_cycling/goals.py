"""
The parts of the Goals page circles that aren't a plain sum of activities. Pure, no I/O.
"""
from __future__ import annotations

from datetime import date, timedelta
from statistics import mean
from typing import Any, Optional

import achievements
import duathlon as du

# Saved settings from before these goals existed get this set once. After the next save
# in Settings, whatever was chosen there stands.
DUATHLON_SET: dict[str, dict[str, Any]] = {
    "weekly_active_days": {"target": 5, "enabled": True},  # what the plan asks for, with two days left to rest
    "weekly_strength": {"target": 2, "enabled": True},
    "weekly_food_days": {"target": 6, "enabled": True},
    "weekly_steps": {"enabled": False},
}


def upgrade(kpis: dict[str, Any]) -> dict[str, Any]:
    if "weekly_strength" in kpis:
        return kpis
    return {**kpis, **{k: {**(kpis.get(k) or {}), **v} for k, v in DUATHLON_SET.items()}}


def weekly(monday: date, acts: list[dict], stats: list[dict], food_days: list[Any], weeks: int = 12) -> list[dict[str, Any]]:
    """Strength sessions, days of food logged and average weight, oldest week first,
    ending with the week starting `monday`."""
    out = []
    for i in range(weeks, -1, -1):
        start = monday - timedelta(weeks=i)
        inside = lambda d: start <= du._d(str(d)[:10]) < start + timedelta(days=7)
        kg = [r["weight_lbs"] / 2.20462 for r in stats if r.get("weight_lbs") and inside(r["date"])]
        out.append({"week_start": start.isoformat(),
                    "strength": sum(1 for a in acts if du.sport(a["activity_type"]) == "strength" and inside(a["date"])),
                    "food_days": len({str(d)[:10] for d in food_days if inside(d)}),
                    "weight_kg": round(mean(kg), 1) if kg else None})
    return out


def start_weight(stats: list[dict]) -> Optional[float]:
    """Where this attempt started: the average of its first three weigh-ins."""
    rows = sorted((str(r["date"])[:10], r["weight_lbs"] / 2.20462) for r in stats if r.get("weight_lbs"))
    first = [kg for d, kg in rows if d >= achievements.WEIGHT_FROM][:3]
    return round(mean(first), 1) if first else None


def for_stage(kpis: dict[str, Any], phase: str) -> dict[str, Any]:
    """Never asks for more strength work than the plan does: it drops as racing nears."""
    s = kpis.get("weekly_strength")
    if not s:
        return kpis
    return {**kpis, "weekly_strength": {**s, "target": min(s.get("target") or 0, du.PHASES[phase]["targets"]["strength"])}}
