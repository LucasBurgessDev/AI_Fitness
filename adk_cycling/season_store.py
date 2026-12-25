"""
GCS-backed store for the duathlon season: races and the daily body check.

Deliberately NOT part of profile.json — settings_post rebuilds that document from
its form fields, so anything the Settings page doesn't know about gets dropped.

Unlike the other stores, writes re-read the live blob first and refuse to proceed
if that read fails. A transient GCS error must never turn into "save the defaults
over the user's race calendar".
"""
from __future__ import annotations

import copy
import json
import logging
import os
import threading
import time
from typing import Any, Callable

LOGGER = logging.getLogger(__name__)

_GCS_BUCKET = os.environ.get("GCS_PROFILE_BUCKET", "")
_GCS_OBJECT = "cycling-coach/duathlon_season.json"
_CACHE_TTL_S = 30
_BODY_LOG_KEEP_DAYS = 400

DEFAULTS: dict[str, Any] = {
    "races": [],     # see app.py's _clean_race for the shape
    "week": {},      # {"days": {date: {"commute", "event"}}, "set": {monday: [sessions]}}, see arrange.py
    "injuries": [],  # see injuries.py
    "planned": [],   # Mondays of the weeks they've planned, so the Sunday reminder can stay quiet
    "body_log": {},  # {"YYYY-MM-DD": {"legs", "ill", "niggles": [{"area", "pain"}], "note"}}
}

_lock = threading.Lock()
_cache: dict[str, Any] | None = None
_cache_ts: float = 0.0


def _blob():
    from google.cloud import storage
    return storage.Client().bucket(_GCS_BUCKET).blob(_GCS_OBJECT)


def _read_live() -> tuple[dict[str, Any], int]:
    """The blob and its version. A missing blob is a normal first run (version 0);
    other errors raise."""
    if not _GCS_BUCKET:
        return copy.deepcopy(_cache) if _cache is not None else copy.deepcopy(DEFAULTS), 0
    from google.cloud.exceptions import NotFound
    blob = _blob()
    try:
        text = blob.download_as_text()
        return {**copy.deepcopy(DEFAULTS), **json.loads(text)}, blob.generation
    except NotFound:
        return copy.deepcopy(DEFAULTS), 0


def _in_order(race: dict) -> dict:
    """An event with a bike and one run is ridden first. If the run was typed into the
    first box, move it, so the plan, estimate and result don't have it back to front."""
    if race.get("bike_km", 0) > 0.2 and race.get("run1_km", 0) > 0.2 and race.get("run2_km", 0) <= 0.2:
        return {**race, "run1_km": 0.0, "run2_km": race["run1_km"]}
    return race


def load() -> dict[str, Any]:
    """Current season data, with every race's legs in the order they're raced."""
    data = _load()
    return {**data, "races": [_in_order(r) for r in data["races"]]}


def _load() -> dict[str, Any]:
    """Current season data. Falls back to the last good copy if GCS is down."""
    global _cache, _cache_ts
    if _cache is not None and time.monotonic() - _cache_ts < _CACHE_TTL_S:
        return copy.deepcopy(_cache)
    try:
        _cache, _ = _read_live()
        _cache_ts = time.monotonic()
    except Exception as exc:
        LOGGER.warning("Could not load season data (%s)", exc)
        if _cache is None:
            return copy.deepcopy(DEFAULTS)
    return copy.deepcopy(_cache)


def update(mutate: Callable[[dict[str, Any]], None]) -> dict[str, Any]:
    """Apply `mutate` to a fresh copy and persist it. Raises if GCS is unavailable.

    The live and dev apps share this blob, so the write only lands if nobody else has
    written since the read; otherwise `mutate` runs again on the newer copy.
    """
    global _cache, _cache_ts
    with _lock:
        for attempt in range(5):
            data, version = _read_live()
            mutate(data)
            log = data["body_log"]
            for old in sorted(log)[:-_BODY_LOG_KEEP_DAYS]:
                del log[old]
            if _GCS_BUCKET:
                from google.api_core.exceptions import PreconditionFailed
                try:
                    _blob().upload_from_string(
                        json.dumps(data, indent=2, ensure_ascii=False), content_type="application/json",
                        if_generation_match=version,
                    )
                except PreconditionFailed:
                    if attempt == 4:
                        raise
                    time.sleep(0.2 * (attempt + 1))
                    continue
            else:
                LOGGER.warning("GCS_PROFILE_BUCKET not set — season data kept in memory only")
            _cache = data
            _cache_ts = time.monotonic()
            return copy.deepcopy(data)
    raise RuntimeError("unreachable")


def invalidate_cache() -> None:
    """Make the next load() read the saved copy."""
    global _cache_ts
    _cache_ts = float("-inf")


def claim_once(item: str) -> bool:
    """True for exactly one caller. Dev and live both run the reminders against the same
    phone, and the scheduler can fire twice inside one reminder's window."""
    won = False

    def mutate(data: dict[str, Any]) -> None:
        nonlocal won
        sent = data.setdefault("sent", [])
        won = item not in sent
        if won:
            data["sent"] = (sent + [item])[-60:]

    try:
        update(mutate)
    except Exception as exc:  # a doubled reminder beats a missing one
        LOGGER.warning("Could not claim %s: %s", item, exc)
        return True
    return won


def note_push(push_id: str, **what: Any) -> None:
    """Keep what's known about a notification: when it went ("at"), its title, repeats
    ("tries"), and when the phone showed it ("seen"). Never worth failing a send over."""
    def mutate(data: dict[str, Any]) -> None:
        kept = data.setdefault("pushes", {})
        kept[push_id] = {**kept.pop(push_id, {}), **what}
        data["pushes"] = dict(list(kept.items())[-20:])
        if what.get("seen"):
            data["push_confirms"] = True  # this phone's copy of the app knows how to
    try:
        update(mutate)
    except Exception as exc:
        LOGGER.warning("Could not note notification %s: %s", push_id, exc)


def claim(key: str, items: list[dict[str, Any]], known: list[str]) -> list[dict[str, Any]]:
    """Return the items whose id nobody has claimed yet, and claim them. The very first
    call claims everything, `known` included, and returns nothing, so switching this on
    doesn't announce years of history."""
    seen = load().get(key)
    if seen is not None and all(i["id"] in seen for i in items):
        return []  # the usual case: nothing to write
    fresh: list[dict[str, Any]] = []

    def mutate(data: dict[str, Any]) -> None:
        fresh.clear()  # may run more than once
        if data.get(key) is None:
            data[key] = sorted({*known, *(i["id"] for i in items)})
            return
        fresh.extend(i for i in items if i["id"] not in data[key])
        data[key] += [i["id"] for i in fresh]

    update(mutate)
    return fresh
