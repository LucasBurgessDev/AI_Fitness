"""
Forward-looking weather forecast + geocoding via Open-Meteo (no API key required).

Used by the training-plan feature to adjust session suggestions (e.g. swap an
outdoor hill session for an indoor one if heavy rain is forecast). This is
distinct from `pipeline/garmin_activities_daily.py`'s `fetch_activity_weather`,
which records *past* per-activity conditions from the Garmin device — this
module looks *forward* from a lat/lon.

Synchronous (httpx.Client, not AsyncClient) to match agent.py's tool functions,
which are all plain `def` — an async call from inside one of those risks a
nested-event-loop error since ADK's function-calling isn't guaranteed to run
tools off the main loop's thread. app.py's async routes wrap these in
asyncio.to_thread(...) instead, the same pattern _compute_goals_data uses.
"""
from __future__ import annotations

import logging
from typing import Any, Optional

import httpx

LOGGER = logging.getLogger(__name__)

_FORECAST_URL = "https://api.open-meteo.com/v1/forecast"
_GEOCODE_URL = "https://geocoding-api.open-meteo.com/v1/search"

# WMO weather codes → short human description (subset covering common cases).
_WEATHER_CODE_DESC = {
    0: "clear sky", 1: "mainly clear", 2: "partly cloudy", 3: "overcast",
    45: "fog", 48: "depositing rime fog",
    51: "light drizzle", 53: "drizzle", 55: "dense drizzle",
    61: "light rain", 63: "rain", 65: "heavy rain",
    71: "light snow", 73: "snow", 75: "heavy snow",
    80: "light rain showers", 81: "rain showers", 82: "violent rain showers",
    95: "thunderstorm",
}


def describe_code(code: Optional[int]) -> str:
    if code is None:
        return "unknown conditions"
    return _WEATHER_CODE_DESC.get(int(code), "mixed conditions")


def get_forecast(lat: float, lon: float, days: int = 3) -> dict[str, Any]:
    """Fetch a daily forecast for the given coordinates.

    Returns:
        {"days": {"YYYY-MM-DD": {"temp_max_c", "temp_min_c", "precip_prob_pct",
         "wind_kph", "code", "description"}, ...}}
        or {"error": "..."} on failure — callers should treat a missing/empty
        result as "no forecast available" rather than crash.
    """
    days = max(1, min(int(days), 7))
    params = {
        "latitude": lat,
        "longitude": lon,
        "daily": ",".join([
            "temperature_2m_max",
            "temperature_2m_min",
            "precipitation_probability_max",
            "windspeed_10m_max",
            "weathercode",
        ]),
        "forecast_days": days,
        "timezone": "auto",
    }
    try:
        with httpx.Client(timeout=10) as client:
            resp = client.get(_FORECAST_URL, params=params)
            resp.raise_for_status()
            data = resp.json()
    except Exception as exc:
        LOGGER.warning("weather.get_forecast failed for (%s, %s): %s", lat, lon, exc)
        return {"error": str(exc)}

    daily = data.get("daily") or {}
    dates = daily.get("time") or []
    out: dict[str, Any] = {}
    for i, date_str in enumerate(dates):
        code = (daily.get("weathercode") or [None] * len(dates))[i]
        out[date_str] = {
            "temp_max_c": (daily.get("temperature_2m_max") or [None] * len(dates))[i],
            "temp_min_c": (daily.get("temperature_2m_min") or [None] * len(dates))[i],
            "precip_prob_pct": (daily.get("precipitation_probability_max") or [None] * len(dates))[i],
            "wind_kph": (daily.get("windspeed_10m_max") or [None] * len(dates))[i],
            "code": code,
            "description": describe_code(code),
        }
    return {"days": out}


def geocode(place_name: str) -> Optional[dict[str, Any]]:
    """Resolve a free-text place name to coordinates.

    Returns {"place_name": "<resolved name, country>", "lat": float, "lon": float}
    or None if nothing matched / the request failed.
    """
    place_name = (place_name or "").strip()
    if not place_name:
        return None
    try:
        with httpx.Client(timeout=10) as client:
            resp = client.get(
                _GEOCODE_URL,
                params={"name": place_name, "count": 1, "language": "en", "format": "json"},
            )
            resp.raise_for_status()
            data = resp.json()
    except Exception as exc:
        LOGGER.warning("weather.geocode failed for %r: %s", place_name, exc)
        return None

    results = data.get("results") or []
    if not results:
        return None
    r = results[0]
    name_parts = [r.get("name", place_name)]
    if r.get("admin1"):
        name_parts.append(r["admin1"])
    if r.get("country"):
        name_parts.append(r["country"])
    return {
        "place_name": ", ".join(name_parts),
        "lat": r.get("latitude"),
        "lon": r.get("longitude"),
    }


# ── Is it a day for the bike? ────────────────────────────────────────────────

# ASSUMPTION: what counts as grim on a bike. Runs have no such rule.
WET_MM, WET_LIKELY_MM, LIKELY_PCT, GUST_KPH, ICE_C = 0.5, 0.2, 50, 55, 1.0
SNOW = {56, 57, 66, 67, 71, 73, 75, 77, 85, 86}
STORM = {95, 96, 99}
_OUTLOOK_TTL_S, _FAILED_TTL_S = 1800, 120
_outlooks: dict[tuple, tuple[float, dict]] = {}


_ICONS = ((1, "☀️"), (2, "⛅"), (3, "☁️"), (48, "🌫️"), (67, "🌧️"), (77, "🌨️"), (82, "🌦️"), (86, "🌨️"), (99, "⛈️"))


def _hour_name(h: int) -> str:
    return "noon" if h == 12 else f"{(h - 1) % 12 + 1} {'am' if h < 12 else 'pm'}"


def _why(h: dict) -> str:
    """What's wrong with an hour, or nothing."""
    if h["code"] in STORM:
        return "storm"
    if h["code"] in SNOW:
        return "snow"
    if h["temp"] is not None and h["temp"] <= ICE_C:
        return "ice"
    if h["mm"] >= WET_MM or (h["mm"] >= WET_LIKELY_MM and h["pct"] >= LIKELY_PCT):
        return "rain"
    return "wind" if h["gust"] >= GUST_KPH else ""


def judge(hours: list[dict], working: bool) -> Optional[dict]:
    """One day's verdict for riding, from its hours: good, window (part of it is fine) or
    grim. `working` leaves only before and after work to ride in. Pure."""
    slots = [(6, 9), (17, 21)] if working else [(8, 18)]
    usable = [[h for h in hours if a <= h["hour"] < b] for a, b in slots]
    every = [h for part in usable for h in part]
    if not every:
        return None
    bad = [(h, w) for h in every if (w := _why(h))]
    danger = {"storm": "Thunderstorms about, so check before you run.", "ice": "It could be icy, so watch your footing."}
    found = {w for _, w in bad}
    code = max(h["code"] for h in every)
    out = {"state": "good", "text": "Fine for riding", "danger": next((danger[k] for k in ("storm", "ice") if k in found), ""),
           "icon": next((i for to, i in _ICONS if code <= to), "🌡️"), "low": min(h["temp"] for h in every if h["temp"] is not None) if any(h["temp"] is not None for h in every) else None,
           "high": max((h["temp"] for h in every if h["temp"] is not None), default=None),
           "to_work": next((w for h, w in bad if h["hour"] == 8), ""), "home": next((w for h, w in bad if h["hour"] in (17, 18)), "")}
    if not bad:
        return out
    best: list[dict] = []
    for part in usable:
        run: list[dict] = []
        for h in part:
            run = [] if _why(h) else run + [h]
            if len(run) > len(best):
                best = run
    names = [w for _, w in bad]
    main = "storm" if "storm" in found else "snow" if "snow" in found else max(sorted(found), key=names.count)
    gust, cold = max(h["gust"] for h in every), out["low"]
    most = len(bad) >= len(every) * 0.6
    text = {"storm": "Thunderstorms", "snow": "Snow or freezing rain", "rain": "Wet most of the day" if most and not working else "Rain when you'd be riding" if most else "Rain about",
            "wind": f"Gusts up to {gust:.0f} km/h", "ice": f"Down to {cold:.0f}°, so ice is likely" if cold is not None else "Icy"}[main]
    if len(best) >= (1 if working else 2):
        return {**out, "state": "window", "hours": len(best), "text": f"{text}, but {_hour_name(best[0]['hour'])} to {_hour_name(best[-1]['hour'] + 1)} looks fine"}
    return {**out, "state": "grim", "text": text}


def by_hour(lat: Optional[float], lon: Optional[float]) -> dict[str, list[dict]]:
    """{date: hours} as outlook() last read them, so call that first."""
    kept = _outlooks.get((round(lat, 3), round(lon, 3))) if lat is not None and lon is not None else None
    return kept[1] if kept else {}


def outlook(lat: Optional[float], lon: Optional[float], off_work: Any, now: Any) -> dict[str, dict]:
    """{date: judge()} for the next seven days, or {} when there's no forecast. Hours that
    have gone don't count. off_work(date) says whether a day has no work in it."""
    import time
    if lat is None or lon is None:
        return {}
    key = (round(lat, 3), round(lon, 3))
    kept = _outlooks.get(key)
    if kept is None or time.monotonic() > kept[0]:
        try:
            with httpx.Client(timeout=4) as client:  # pages wait for this
                resp = client.get(_FORECAST_URL, params={"latitude": lat, "longitude": lon, "forecast_days": 7, "timezone": "Europe/London",
                                                         "hourly": "temperature_2m,precipitation,precipitation_probability,wind_gusts_10m,weather_code,apparent_temperature,is_day,uv_index"})
                resp.raise_for_status()
                h = resp.json()["hourly"]
            days: dict[str, list[dict]] = {}
            blank = [None] * len(h["time"])
            for t, temp, mm, pct, gust, code, feels, lit, uv in zip(h["time"], h["temperature_2m"], h["precipitation"], h["precipitation_probability"], h["wind_gusts_10m"], h["weather_code"],
                                                                    h.get("apparent_temperature") or blank, h.get("is_day") or blank, h.get("uv_index") or blank):
                days.setdefault(t[:10], []).append({"hour": int(t[11:13]), "temp": temp, "mm": mm or 0, "pct": pct or 0, "gust": gust or 0, "code": code or 0, "feels": feels, "day": lit, "uv": uv})
            kept = (time.monotonic() + _OUTLOOK_TTL_S, days)
        except Exception as exc:
            LOGGER.warning("Riding forecast unavailable: %s", exc)
            kept = (time.monotonic() + _FAILED_TTL_S, kept[1] if kept else {})
        _outlooks[key] = kept
    from datetime import date
    today, out = now.date().isoformat(), {}
    for iso, hours in kept[1].items():
        if iso < today:
            continue
        left = [x for x in hours if iso > today or x["hour"] >= now.hour]
        if verdict := judge(left, not off_work(date.fromisoformat(iso))):
            out[iso] = verdict
    return out
