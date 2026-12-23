"""
Meals logged in the app: what was eaten, item by item. One private file per month:
  gs://{bucket}/cycling-coach/food/{email_safe}/{YYYY-MM}.json
  {"days": {date: [meal]}, "settled": [dates where MyFitnessPal was looked at and left out]}

The day's total goes to calorie_entries, which is what everything else reads. A day with
any meal here uses only these meals. MyFitnessPal is never added on top by itself: the
same food would count twice. both() finds days that have the two, so the user can say.
"""
from __future__ import annotations

import json
import logging
import re
import threading
import time
from collections import defaultdict
from datetime import date, datetime, timedelta
from typing import Any, Callable, Optional
from uuid import uuid4

import season_data

LOGGER = logging.getLogger(__name__)
MAX_ITEMS, MAX_KCAL = 20, 6000
_ID = re.compile(r"[A-Za-z0-9-]{8,64}")
_CARRIED = ("mfp", "total")  # lines that weren't logged as a meal
_lock = threading.Lock()
_local: dict[str, dict] = {}  # only without a bucket


def clean(meal: dict[str, Any]) -> dict[str, Any]:
    """A meal fit to save, or ValueError with something to show."""
    items = []
    for i in (meal.get("items") or [])[:MAX_ITEMS]:
        name = str(i.get("name") or "").strip()[:80]
        try:
            kcal, protein = round(float(i.get("kcal") or 0)), round(float(i.get("protein_g") or 0), 1)
        except (TypeError, ValueError, OverflowError):
            raise ValueError("Check those numbers and try again.")
        if not (0 <= kcal <= MAX_KCAL and 0 <= protein <= 400):
            raise ValueError("Check those numbers and try again.")
        if name:
            items.append({"name": name, "amount": str(i.get("amount") or "").strip()[:60], "kcal": kcal, "protein_g": protein})
    if not items:
        raise ValueError("Add at least one thing you ate.")
    if not 0 < sum(i["kcal"] for i in items) <= MAX_KCAL * 2:
        raise ValueError("Add the calories first.")
    meal_id = str(meal.get("id") or "")
    return {"id": meal_id if _ID.fullmatch(meal_id) else uuid4().hex,
            "title": str(meal.get("title") or "").strip()[:80] or items[0]["name"], "items": items,
            "kcal": sum(i["kcal"] for i in items), "protein_g": round(sum(i["protein_g"] for i in items), 1),
            "how": meal.get("how") if meal.get("how") in ("photo", "words", "usual", "coach", "typed", *_CARRIED) else "typed",
            "at": season_data.now_local().isoformat(timespec="minutes")}


def totals(meals: list[dict]) -> dict[str, Any]:
    return {"kcal": sum(m["kcal"] for m in meals), "protein_g": round(sum(m["protein_g"] for m in meals), 1)}


def _blob(email: str, month: str):
    import session_store
    _, bucket = session_store._get_client()
    return bucket and bucket.blob(f"cycling-coach/food/{re.sub(r'[^a-zA-Z0-9_-]', '_', email)}/{month}.json")


def _read(email: str, month: str) -> tuple[dict[str, Any], int, Any]:
    """Raises if it can't be read, so a failed read never becomes an empty save."""
    blob = _blob(email, month)
    if blob is None:
        return {"days": {}, "settled": [], **json.loads(json.dumps(_local.get(email + month, {})))}, 0, None
    from google.cloud.exceptions import NotFound
    try:
        return {"settled": [], **json.loads(blob.download_as_text())}, blob.generation, blob
    except NotFound:
        return {"days": {}, "settled": []}, 0, blob


def meals(email: str, day: str) -> list[dict]:
    return _read(email, day[:7])[0]["days"].get(day, [])


def _change(email: str, day: str, mutate: Callable[[list[dict]], list[dict]], settled: Optional[bool] = None) -> list[dict]:
    """Dev and live share the file, so a write only lands if nobody else has written since
    the read. The total is saved after, so repeating a change that half failed is safe."""
    from google.api_core.exceptions import PreconditionFailed
    with _lock:
        for attempt in range(5):
            doc, version, blob = _read(email, day[:7])
            days = doc["days"]
            now = mutate(days.get(day, []))
            if all(m["how"] == "mfp" for m in now):
                now = []  # nothing of ours left: hand the day back to MyFitnessPal
            days[day] = now
            if settled is not None or not now:
                doc["settled"] = [d for d in doc["settled"] if d != day] + ([day] if settled and now else [])
            if not now:
                del days[day]
            if blob is None:
                _local[email + day[:7]] = doc
                break
            try:
                blob.upload_from_string(json.dumps(doc, ensure_ascii=False), content_type="application/json", if_generation_match=version)
                break
            except PreconditionFailed:
                if attempt == 4:
                    raise
                time.sleep(0.2 * (attempt + 1))
        t = totals(now)
        season_data.save_food(day, {"calories_eaten": t["kcal"], "protein_g": t["protein_g"], "sugar_g": None, "notes": season_data.BY_MEAL}
                              if now else {"calories_eaten": None, "protein_g": None, "sugar_g": None, "notes": ""})
        return now


def _already(day: str) -> Optional[dict]:
    """A total typed in for the day before its first meal here, as a line."""
    r = next(iter(season_data._query(f"SELECT calories_eaten, protein_g, from_garmin, notes FROM {season_data.food_days()} WHERE date = '{day}'")), None)
    if not r or not r.get("calories_eaten") or r["from_garmin"] or r.get("notes") == season_data.BY_MEAL:
        return None
    return _line("total", "Logged earlier", r)


def _line(how: str, name: str, r: dict) -> dict:
    return clean({"title": name, "how": how, "items": [{"name": name, "kcal": min(r["calories_eaten"], MAX_KCAL), "protein_g": min(r.get("protein_g") or 0, 400)}]})


def both(email: str, today: date, days: int = 14) -> list[dict]:
    """Days with meals here and a MyFitnessPal total that hasn't been dealt with: {"day",
    "kcal", "counted"}, newest first. counted is how much of it is in the day's total."""
    first = today - timedelta(days=days)
    logged: dict[str, list[dict]] = {}
    settled: set[str] = set()
    for month in {first.isoformat()[:7], today.isoformat()[:7]}:
        doc = _read(email, month)[0]
        logged.update(doc["days"])
        settled |= set(doc["settled"])
    logged = {d: ms for d, ms in logged.items() if first.isoformat() <= d <= today.isoformat() and d not in settled}
    if not logged:
        return []
    out = []
    for d, r in _from_mfp(min(logged)).items():
        counted = sum(m["kcal"] for m in logged.get(d, []) if m["how"] == "mfp")
        if d in logged and r["calories_eaten"] != counted:
            out.append({"day": d, "kcal": r["calories_eaten"], "counted": counted})
    return sorted(out, key=lambda x: x["day"], reverse=True)


def _from_mfp(since: str) -> dict[str, dict]:
    return {str(r["date"])[:10]: r for r in season_data._query(
        f"SELECT date, calories AS calories_eaten, protein_g FROM `{season_data.PROJECT_ID}.garmin.garmin_food` WHERE date >= '{since}' AND calories > 0")}


def settle_mfp(email: str, day: str, add: bool) -> list[dict]:
    """They've said whether MyFitnessPal's total is food they haven't logged here."""
    if not add:
        return _change(email, day, lambda now: now, settled=True)
    r = _from_mfp(day).get(day)
    if not r:
        raise ValueError("MyFitnessPal has nothing for that day any more.")
    line = _line("mfp", "From MyFitnessPal", r)
    return _change(email, day, lambda now: [line, *(m for m in now if m["how"] != "mfp")] if now else now, settled=False)


def save(email: str, day: str, meal: dict[str, Any]) -> list[dict]:
    """Add a meal, or replace the one with the same id. Safe to repeat."""
    meal = clean(meal)
    before = None if meals(email, day) else _already(day)

    def put(now: list[dict]) -> list[dict]:
        old = next((m for m in now if m["id"] == meal["id"]), None)
        if old:
            return [{**meal, "at": old["at"], "how": old["how"]} if m is old else m for m in now]
        return [*(now or [before] if before else now), meal]
    return _change(email, day, put)


def remove(email: str, day: str, meal_id: str) -> list[dict]:
    return _change(email, day, lambda now: [m for m in now if m["id"] != meal_id])


def set_total(email: str, day: str, kcal: int, protein_g: Optional[float]) -> bool:
    """Someone typed a whole-day total. False if the day isn't logged by meal; otherwise
    the difference becomes a line."""
    now = meals(email, day)
    if not now:
        return False
    t = totals(now)
    if kcal < t["kcal"]:
        raise ValueError(f"The meals you've logged already come to {t['kcal']:,} kcal. Change them on the Food page.")
    more = max((protein_g or 0) - t["protein_g"], 0)
    if kcal > t["kcal"]:
        save(email, day, {"title": "Everything else", "items": [{"name": "Everything else", "kcal": kcal - t["kcal"], "protein_g": more}], "how": "typed"})
    return True


def usuals(days: dict[str, list[dict]], now: datetime, most: int = 6) -> list[dict]:
    """Meals worth one tap: eaten often, recently, and around this time of day."""
    seen: dict[str, list[dict]] = defaultdict(list)
    for day in sorted(days):
        if (now.date() - date.fromisoformat(day)).days <= 45:
            for m in days[day]:
                if m["how"] not in _CARRIED and m["title"] != "Everything else":
                    seen[m["title"].lower()].append({**m, "day": day})

    def score(ms: list[dict]) -> float:
        hours = [datetime.fromisoformat(m["at"]) for m in ms]
        near = sum(1 for h in hours if abs(h.hour + h.minute / 60 - now.hour - now.minute / 60) <= 2)
        return near * 2 + len(ms) + (1 if (now.date() - date.fromisoformat(ms[-1]["day"])).days <= 3 else 0)
    best = sorted(seen.values(), key=lambda ms: -score(ms))[:most]
    return [{k: ms[-1][k] for k in ("title", "items", "kcal", "protein_g")} | {"times": len(ms)} for ms in best]


def recent(email: str, today: date) -> dict[str, list[dict]]:
    months = {today.isoformat()[:7], (today - timedelta(days=45)).isoformat()[:7], (today - timedelta(days=20)).isoformat()[:7]}
    out: dict[str, list[dict]] = {}
    for m in months:
        try:
            out.update(_read(email, m)[0]["days"])
        except Exception as exc:
            LOGGER.warning("Could not read past meals: %s", exc)
    return out
