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
    "body_log": {},  # {"YYYY-MM-DD": {"legs", "ill", "niggles": [{"area", "pain"}], "note"}}
}

_lock = threading.Lock()
_cache: dict[str, Any] | None = None
_cache_ts: float = 0.0


def _read_live() -> dict[str, Any]:
    """Read the blob. A missing blob is a normal first run; other errors raise."""
    if not _GCS_BUCKET:
        return copy.deepcopy(_cache) if _cache is not None else copy.deepcopy(DEFAULTS)
    from google.cloud import storage
    from google.cloud.exceptions import NotFound
    blob = storage.Client().bucket(_GCS_BUCKET).blob(_GCS_OBJECT)
    try:
        return {**copy.deepcopy(DEFAULTS), **json.loads(blob.download_as_text())}
    except NotFound:
        return copy.deepcopy(DEFAULTS)


def load() -> dict[str, Any]:
    """Current season data. Falls back to the last good copy if GCS is down."""
    global _cache, _cache_ts
    if _cache is not None and time.monotonic() - _cache_ts < _CACHE_TTL_S:
        return copy.deepcopy(_cache)
    try:
        _cache = _read_live()
        _cache_ts = time.monotonic()
    except Exception as exc:
        LOGGER.warning("Could not load season data (%s)", exc)
        if _cache is None:
            return copy.deepcopy(DEFAULTS)
    return copy.deepcopy(_cache)


def update(mutate: Callable[[dict[str, Any]], None]) -> dict[str, Any]:
    """Apply `mutate` to a fresh copy and persist it. Raises if GCS is unavailable."""
    global _cache, _cache_ts
    with _lock:
        data = _read_live()
        mutate(data)
        log = data["body_log"]
        for old in sorted(log)[:-_BODY_LOG_KEEP_DAYS]:
            del log[old]
        if _GCS_BUCKET:
            from google.cloud import storage
            storage.Client().bucket(_GCS_BUCKET).blob(_GCS_OBJECT).upload_from_string(
                json.dumps(data, indent=2, ensure_ascii=False), content_type="application/json",
            )
        else:
            LOGGER.warning("GCS_PROFILE_BUCKET not set — season data kept in memory only")
        _cache = data
        _cache_ts = time.monotonic()
        return copy.deepcopy(data)
