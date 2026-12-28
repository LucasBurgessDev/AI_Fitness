"""
What to wear outside, from the hour-by-hour forecast for when they're going. Pure.

It goes by the feels-like temperature, which already counts wind and damp. Runs and rides
have their own tables: a runner warms up quickly, a cyclist makes their own wind.
"""
from __future__ import annotations

from typing import Any, Optional

import weather

# ASSUMPTION: ordinary advice for an average person. (feels at least, top, legs, hands and head)
RUN = [
    (18, "Your lightest T-shirt or a vest", "Shorts", "A cap if it's sunny"),
    (12, "T-shirt", "Shorts", ""),
    (7, "Long-sleeved top", "Shorts or thin tights", ""),
    (2, "Long-sleeved top, with a thin layer you can take off", "Tights", "Light gloves"),
    (-3, "Thermal top and a light jacket", "Tights", "Gloves and a hat or headband"),
    (-99, "Thermal top, a mid layer and a windproof jacket", "Your warmest tights", "Warm gloves, a hat and a neck warmer"),
]
RIDE = [
    (20, "Short-sleeved jersey", "Shorts", ""),
    (15, "Short-sleeved jersey, with arm warmers or a gilet in your pocket", "Shorts", ""),
    (10, "Base layer and a long-sleeved jersey", "Shorts with knee warmers, or light tights", "Thin full-finger gloves"),
    (5, "Base layer, long-sleeved jersey and a windproof jacket or gilet", "Tights", "Full gloves and toe covers or overshoes"),
    (0, "Thermal base layer and a winter jacket", "Thermal tights", "Winter gloves, overshoes and a thin hat under your helmet"),
    (-99, "Thermal base layer, a mid layer and a winter jacket", "Thermal tights", "Your warmest gloves, overshoes, a hat under your helmet and a neck warmer"),
]
SHIFT = {"warm": 3, "cold": -3}  # ASSUMPTION: degrees, about half a row either way
MAYBE_PCT = 40
UV_CREAM = 3


def clock(minute: int) -> str:
    h, m = divmod(minute % 1440, 60)
    return f"{(h - 1) % 12 + 1}{f':{m:02d}' if m else ''} {'am' if h < 12 else 'pm'}"


def during(hours: list[dict], start: int, minutes: int) -> list[dict]:
    """The forecast hours a session touches. start is minutes past midnight."""
    return [h for h in hours if h["hour"] * 60 < start + max(minutes, 1) and (h["hour"] + 1) * 60 > start]


def kit(sport: str, out: list[dict], runs: str = "") -> Optional[dict[str, Any]]:
    """What to put on for these hours: {feels, why, do}, or None without a forecast.
    Dressed for the coldest part, so there's a layer to take off rather than one missing.
    runs: "warm" or "cold" moves the layers, but not the gloves: hands get cold either way."""
    known = [h for h in out if h.get("temp") is not None]
    if not known:
        return None
    feel = lambda h: h["feels"] if h.get("feels") is not None else h["temp"]
    cold = min(known, key=feel)
    feels, real, warm = round(feel(cold)), round(cold["temp"]), round(max(map(feel, known)))
    riding = sport in ("ride", "brick")
    row = lambda at: next(r for r in (RIDE if riding else RUN) if at >= r[0])
    shift = SHIFT.get(runs, 0)
    (_, top, legs, _), hands = row(feels + shift), row(min(feels, feels + shift))[3]
    faults = {weather._why(h) for h in known}
    wet, chance = "rain" in faults, max(h["pct"] for h in known)
    dark, gust = any(h.get("day") == 0 for h in known), max(h["gust"] for h in known)

    why = f"It should feel like {feels}°"
    why += f", though the thermometer will say {real}°." if abs(real - feels) >= 2 else "."
    if shift:
        why += f" You run {runs}, so your layers are picked for {feels + shift}°."
    if warm - feels >= 4:
        why += f" It gets up to {warm}° while you're out, so wear layers."
    if wet:
        why += " Rain is likely."
    elif chance >= MAYBE_PCT:
        why += f" There's a {chance:.0f}% chance of rain."
    if gust >= 40:
        why += f" Gusts reach {gust:.0f} km/h."
    why += " You make your own wind on a bike, so hands and feet get cold first." if riding and feels < 12 else \
           " You'll warm up within ten minutes, so it's right to feel a little cold at the start." if not riding and feels < 15 else ""

    also = []
    if wet:
        also.append("waterproof jacket" if riding or feels < 10 else "cap with a peak to keep the rain off your face")
    elif chance >= MAYBE_PCT and riding:
        also.append("packable waterproof")
    if dark:
        also.append("front and rear lights" if riding else "something reflective and a light")
    if max(h.get("uv") or 0 for h in known) >= UV_CREAM:
        also.append("sun cream")
    if warm >= 20:
        also.append("water")
    if sport == "brick":
        also.append("running shoes ready for when you get off")
    do = [f"Top: {top[0].lower()}{top[1:]}", f"Legs: {legs[0].lower()}{legs[1:]}"] + ([f"{'Hands, feet and head' if riding else 'Hands and head'}: {hands[0].lower()}{hands[1:]}"] if hands else [])
    if also:
        do.append("Also: " + ", ".join(also))
    risk = "storm" if "storm" in faults else "snow" if "snow" in faults else "ice" if "ice" in faults else ""
    if risk:
        what = {"storm": "Thunderstorms are forecast", "snow": "Snow or freezing rain is forecast", "ice": "It could be icy"}[risk]
        do.insert(0, f"{what}: " + ("ride indoors or move it" if riding else "wait for it to pass or move it" if risk == "storm" else "stick to gritted paths, or move it"))
    return {"feels": feels, "why": why, "do": do, "risk": bool(risk)}
