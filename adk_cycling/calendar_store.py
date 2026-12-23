"""
GCS-backed store for per-user Google OAuth2 credentials (Calendar scope).

Tokens are saved after the OAuth callback. Everything that talks to Google Calendar
goes through call(), which keeps one signed-in connection per user in memory, so only
the first request after a start pays for loading the tokens and connecting.
"""
from __future__ import annotations

import datetime
import json
import logging
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Optional
from uuid import uuid4

LOGGER = logging.getLogger(__name__)

_GCS_BUCKET = os.environ.get("GCS_PROFILE_BUCKET", "")
_PREFIX = "cycling-coach/calendar-tokens"
_API = "https://www.googleapis.com/calendar/v3"
MAIN = {"id": "primary", "name": "Main calendar"}
_LIST_TTL_S = 300
_TIMEOUT = (5, 15)  # seconds to connect, and to wait for an answer
_signed_in: dict[str, Any] = {}  # email -> AuthorizedSession
_lists: dict[str, tuple[float, list]] = {}  # email -> (when, calendars)
_lock = threading.Lock()


class NotConnected(Exception):
    """There are no calendar tokens for this user, or Google no longer accepts them."""


def _key_for(email: str) -> str:
    safe = email.replace("@", "_").replace(".", "_")
    return f"{_PREFIX}/{safe}.json"


def save_tokens(email: str, credentials) -> None:
    """Serialise and persist OAuth2 credentials to GCS."""
    if not _GCS_BUCKET:
        LOGGER.warning("GCS_PROFILE_BUCKET not set — calendar tokens not persisted")
        return
    try:
        from google.cloud import storage
        data = {
            "token": credentials.token,
            "refresh_token": credentials.refresh_token,
            "token_uri": credentials.token_uri,
            "client_id": credentials.client_id,
            "client_secret": credentials.client_secret,
            "scopes": list(credentials.scopes) if credentials.scopes else [],
            "expiry": credentials.expiry.isoformat() if credentials.expiry else None,
        }
        _signed_in.pop(email, None)
        _lists.pop(email, None)
        client = storage.Client()
        blob = client.bucket(_GCS_BUCKET).blob(_key_for(email))
        blob.upload_from_string(
            json.dumps(data, indent=2),
            content_type="application/json",
        )
        LOGGER.info("Calendar tokens saved to gs://%s/%s", _GCS_BUCKET, _key_for(email))
    except Exception as exc:
        LOGGER.error("Could not save calendar tokens: %s", exc)


def load_tokens(email: str) -> Optional[object]:
    """Load and return google.oauth2.credentials.Credentials, or None if not found.

    Expired ones are renewed by the session that uses them, on its first request.
    """
    if not _GCS_BUCKET:
        return None
    try:
        from google.cloud import storage
        from google.api_core.exceptions import NotFound
        from google.oauth2.credentials import Credentials

        client = storage.Client()
        blob = client.bucket(_GCS_BUCKET).blob(_key_for(email))
        try:
            data = json.loads(blob.download_as_text())
        except NotFound:
            return None
        # Without an expiry the token can't be known to be stale: every request would
        # be refused once before being renewed. So with none saved, treat it as expired.
        expiry = data.get("expiry")
        creds = Credentials(
            token=data.get("token"),
            refresh_token=data.get("refresh_token"),
            token_uri=data.get("token_uri", "https://oauth2.googleapis.com/token"),
            client_id=data.get("client_id"),
            client_secret=data.get("client_secret"),
            scopes=data.get("scopes"),
            expiry=datetime.datetime.fromisoformat(expiry) if expiry else datetime.datetime(2000, 1, 1),
        )

        return creds
    except Exception as exc:
        LOGGER.error("Could not load calendar tokens for %s: %s", email, exc)
        return None


def _session(email: str):
    with _lock:
        if email not in _signed_in:
            from google.auth.transport.requests import AuthorizedSession
            creds = load_tokens(email)
            if creds is None:
                raise NotConnected()
            _signed_in[email] = AuthorizedSession(creds)
        return _signed_in[email]


def call(email: str, method: str, path: str, **kwargs) -> dict[str, Any]:
    """One Google Calendar request. Raises NotConnected, or
    requests' own errors. Tries once more on a dropped connection, so a request that
    adds something must carry its own id (see create_event_for_session)."""
    import requests
    from google.auth.exceptions import RefreshError, TransportError
    for last in (False, True):
        try:
            res = _session(email).request(method, _API + path, timeout=_TIMEOUT, **kwargs)
            break
        except RefreshError as exc:  # signed in again elsewhere, or access was withdrawn
            _signed_in.pop(email, None)
            if last:
                raise NotConnected() from exc
        except (requests.ConnectionError, requests.Timeout, TransportError):
            _signed_in.pop(email, None)
            if last:
                raise
    res.raise_for_status()
    return res.json() if res.content else {}


def events_path(calendar_id: str, event_id: str = "") -> str:
    from urllib.parse import quote
    return f"/calendars/{quote(calendar_id, safe='')}/events" + (f"/{quote(event_id, safe='')}" if event_id else "")


def calendars(email: str, fresh: bool = False) -> list[dict[str, Any]]:
    """The user's calendars, main one first: {"id", "name", "writable"}."""
    kept = _lists.get(email)
    if kept and not fresh and time.monotonic() - kept[0] < _LIST_TTL_S:
        return kept[1]
    items = call(email, "GET", "/users/me/calendarList", params={
        "maxResults": 250, "fields": "items(id,summary,summaryOverride,primary,accessRole)"}).get("items", [])
    found = [{**MAIN, "writable": True} if c.get("primary") else
             {"id": c["id"], "name": c.get("summaryOverride") or c.get("summary") or c["id"], "writable": c.get("accessRole") in ("owner", "writer")}
             for c in items]
    found.sort(key=lambda c: (c["id"] != "primary", c["name"].lower()))
    _lists[email] = (time.monotonic(), found)
    return found


def default_calendar() -> dict[str, Any]:
    """Where events go unless told otherwise, from Settings."""
    import profile as profile_store
    kept = profile_store.load().get("calendar") or {}
    return {"id": kept["id"], "name": kept.get("name") or "your calendar"} if kept.get("id") else dict(MAIN)


def find_calendar(email: str, name: str) -> dict[str, Any]:
    """The calendar they mean, by name or id. Raises ValueError with something to say if
    there isn't exactly one, or they can't add to it."""
    want = name.strip().lower()
    if want in ("primary", "main", "main calendar"):
        return dict(MAIN)
    for fresh in (False, True):  # it may have been shared a moment ago
        have = calendars(email, fresh)
        found = [c for c in have if want in (c["name"].lower(), c["id"].lower())] or [c for c in have if want in c["name"].lower()]
        if len(found) == 1 and found[0]["writable"]:
            return found[0]
    if len(found) == 1:
        raise ValueError(f"They can see {found[0]['name']} but not add to it. Its owner needs to change their access to \"Make changes to events\".")
    names = ", ".join(c["name"] for c in (found or have) if c["writable"])
    if found:
        raise ValueError(f"More than one calendar matches \"{name}\". Ask which: {names}.")
    raise ValueError(f"There's no calendar called \"{name}\". They can add to: {names}. A newly shared one has to be accepted in Google Calendar first.")


def upcoming(email: str, days: int) -> tuple[list[dict[str, Any]], list[str]]:
    """Events on every calendar they can add to, soonest first, each with its "calendar"
    name, and the names of any calendars that couldn't be read."""
    now = datetime.datetime.now(datetime.timezone.utc)
    params = {"timeMin": now.isoformat(), "timeMax": (now + datetime.timedelta(days=days)).isoformat(), "singleEvents": "true",
              "orderBy": "startTime", "maxResults": 50, "fields": "items(id,summary,description,start)"}

    def read(c):
        try:
            return c, call(email, "GET", events_path(c["id"]), params=params).get("items", [])
        except NotConnected:
            raise
        except Exception as exc:
            LOGGER.warning("Could not read a calendar: %s", exc)
            return c, None
    with ThreadPoolExecutor(max_workers=4) as pool:
        read_all = list(pool.map(read, [c for c in calendars(email) if c["writable"]]))
    events = [{**ev, "calendar": c["name"]} for c, evs in read_all for ev in evs or []]
    return sorted(events, key=lambda e: e["start"].get("dateTime") or e["start"].get("date", "")), [c["name"] for c, evs in read_all if evs is None]


def create_event_for_session(email: str, session: dict[str, Any], start_time: str = "07:00", event_id: str = "", calendar_id: str = "primary") -> dict[str, Any]:
    """Create a Google Calendar event for one plan session.

    Args:
        email: The signed-in user's email (calendar tokens are keyed on this).
        session: A plan session dict: uses "title", "date", "target_duration_min"
            (defaults to 60 if missing), and "note" (used as the event description).
        start_time: HH:MM (24-hour). Plan sessions don't carry a time of day, so
            callers pick one.
        event_id: Lowercase hex. Google refuses a second event with the same id, so
            passing the same one again can't add it twice.
        calendar_id: Which calendar, from calendars().

    Returns:
        {"ok": True, "event_id": str} on success, or
        {"ok": False, "not_connected": bool, "error": str | None} otherwise, with
        "denied" when that calendar is gone or can't be added to.
    """
    import requests
    event_id = event_id or uuid4().hex
    try:
        start = datetime.datetime.fromisoformat(f"{session['date']}T{start_time}:00")
        end = start + datetime.timedelta(minutes=session.get("target_duration_min") or 60)
        call(email, "POST", events_path(calendar_id), json={
            "id": event_id,
            "summary": session.get("title") or "Training session",
            "description": session.get("note", "") or "",
            "start": {"dateTime": start.isoformat(), "timeZone": "Europe/London"},
            "end": {"dateTime": end.isoformat(), "timeZone": "Europe/London"},
        })
    except NotConnected:
        return {"ok": False, "not_connected": True, "error": None}
    except requests.HTTPError as exc:
        if exc.response.status_code != 409:  # 409: an earlier try got through
            LOGGER.error("create_event_for_session error: %s %s", exc, exc.response.text[:300])
            return {"ok": False, "not_connected": False, "error": str(exc), "denied": exc.response.status_code in (403, 404)}
    except Exception as exc:
        LOGGER.error("create_event_for_session error: %s", exc)
        return {"ok": False, "not_connected": False, "error": str(exc)}
    return {"ok": True, "event_id": event_id}


def create_events(email: str, sessions: list[dict[str, Any]], calendar_id: str = "primary") -> list[dict[str, Any]]:
    """create_event_for_session for several, a few at a time. Results are in order."""
    if not sessions:
        return []
    first = create_event_for_session(email, sessions[0], calendar_id=calendar_id)  # signs in once for the rest
    if first.get("not_connected"):
        return [first] * len(sessions)
    with ThreadPoolExecutor(max_workers=4) as pool:
        return [first, *pool.map(lambda s: create_event_for_session(email, s, calendar_id=calendar_id), sessions[1:])]
