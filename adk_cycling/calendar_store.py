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
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Optional
from uuid import uuid4

LOGGER = logging.getLogger(__name__)

_GCS_BUCKET = os.environ.get("GCS_PROFILE_BUCKET", "")
_PREFIX = "cycling-coach/calendar-tokens"
_API = "https://www.googleapis.com/calendar/v3/calendars/primary/events"
_TIMEOUT = (5, 15)  # seconds to connect, and to wait for an answer
_signed_in: dict[str, Any] = {}  # email -> AuthorizedSession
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


def call(email: str, method: str, path: str = "", **kwargs) -> dict[str, Any]:
    """One Google Calendar request on the user's main calendar. Raises NotConnected, or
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


def create_event_for_session(email: str, session: dict[str, Any], start_time: str = "07:00", event_id: str = "") -> dict[str, Any]:
    """Create a Google Calendar event for one plan session.

    Args:
        email: The signed-in user's email (calendar tokens are keyed on this).
        session: A plan session dict: uses "title", "date", "target_duration_min"
            (defaults to 60 if missing), and "note" (used as the event description).
        start_time: HH:MM (24-hour). Plan sessions don't carry a time of day, so
            callers pick one.
        event_id: Lowercase hex. Google refuses a second event with the same id, so
            passing the same one again can't add it twice.

    Returns:
        {"ok": True, "event_id": str} on success, or
        {"ok": False, "not_connected": bool, "error": str | None} otherwise.
    """
    import requests
    event_id = event_id or uuid4().hex
    try:
        start = datetime.datetime.fromisoformat(f"{session['date']}T{start_time}:00")
        end = start + datetime.timedelta(minutes=session.get("target_duration_min") or 60)
        call(email, "POST", json={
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
            return {"ok": False, "not_connected": False, "error": str(exc)}
    except Exception as exc:
        LOGGER.error("create_event_for_session error: %s", exc)
        return {"ok": False, "not_connected": False, "error": str(exc)}
    return {"ok": True, "event_id": event_id}


def create_events(email: str, sessions: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """create_event_for_session for several, a few at a time. Results are in order."""
    if not sessions:
        return []
    first = create_event_for_session(email, sessions[0])  # signs in once for the rest
    if first.get("not_connected"):
        return [first] * len(sessions)
    with ThreadPoolExecutor(max_workers=4) as pool:
        return [first, *pool.map(lambda s: create_event_for_session(email, s), sessions[1:])]
