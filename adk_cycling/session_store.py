"""
GCS-backed conversation session store.

Sessions are stored at:
  gs://{GCS_PROFILE_BUCKET}/cycling-coach/sessions/{email_safe}/{session_id}.json

Session JSON shape:
{
  "session_id": "uuid4",
  "email": "...",
  "title": "First 60 chars of first user message",
  "created_at": "ISO8601",
  "updated_at": "ISO8601",
  "messages": [{"role": "user|assistant", "content": "...", "timestamp": "ISO8601",
                "cards": [...], "photos": ["id"], "next": ["follow-up question"]}]
}
"""
from __future__ import annotations

import functools
import json
import logging
import os
import re
import threading
from datetime import datetime, timezone
from typing import Any

LOGGER = logging.getLogger(__name__)

_GCS_BUCKET = os.environ.get("GCS_PROFILE_BUCKET", "")
_SESSION_PREFIX = "cycling-coach/sessions"
_MAX_SESSIONS = 100
_RESTORE_MESSAGES = 20
_client = None  # shared: a new one signs in and connects from scratch
_writing = threading.Lock()  # a tapped button and a finished answer can save at the same moment


def _email_safe(email: str) -> str:
    return re.sub(r"[^a-zA-Z0-9_-]", "_", email)


def _blob_path(email: str, session_id: str) -> str:
    return f"{_SESSION_PREFIX}/{_email_safe(email)}/{session_id}.json"


def _get_client():
    if not _GCS_BUCKET:
        return None, None
    global _client
    try:
        if _client is None:
            from google.cloud import storage
            _client = storage.Client()
        return _client, _client.bucket(_GCS_BUCKET)
    except Exception as exc:
        LOGGER.warning("GCS unavailable: %s", exc)
        return None, None


def _one_at_a_time(fn):
    @functools.wraps(fn)
    def locked(*args, **kwargs):
        with _writing:
            return fn(*args, **kwargs)
    return locked


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _save(blob, session: dict) -> None:
    from google.cloud.storage.retry import DEFAULT_RETRY
    blob.upload_from_string(json.dumps(session, indent=2, ensure_ascii=False), content_type="application/json", retry=DEFAULT_RETRY)


def create_session(email: str, session_id: str) -> dict:
    """Create an empty session in GCS and return it."""
    session: dict[str, Any] = {
        "session_id": session_id,
        "email": email,
        "title": "New conversation",
        "created_at": _now_iso(),
        "updated_at": _now_iso(),
        "messages": [],
    }
    _, bucket = _get_client()
    if bucket is not None:
        try:
            blob = bucket.blob(_blob_path(email, session_id))
            _save(blob, session)
        except Exception as exc:
            LOGGER.error("session_store.create_session error: %s", exc)
    return session


def load_session(email: str, session_id: str) -> dict | None:
    """Load a session from GCS. Returns None if not found."""
    _, bucket = _get_client()
    if bucket is None:
        return None
    from google.api_core.exceptions import NotFound
    try:
        return json.loads(bucket.blob(_blob_path(email, session_id)).download_as_text())
    except NotFound:
        return None
    except Exception as exc:
        LOGGER.error("session_store.load_session error: %s", exc)
        return None


@_one_at_a_time
def append_exchange(email: str, session_id: str, messages: list[dict]) -> None:
    """Read-modify-write: add messages ({role, content, and maybe cards, photos, next})."""
    _, bucket = _get_client()
    if bucket is None:
        return
    try:
        blob = bucket.blob(_blob_path(email, session_id))
        if blob.exists():
            session = json.loads(blob.download_as_text())
        else:
            session = {
                "session_id": session_id,
                "email": email,
                "title": "New conversation",
                "created_at": _now_iso(),
                "updated_at": _now_iso(),
                "messages": [],
            }
        for m in messages:
            session["messages"].append({**{k: v for k, v in m.items() if v or k in ("role", "content")}, "timestamp": _now_iso()})
            if m["role"] == "user" and session.get("title") == "New conversation":
                session["title"] = m["content"][:60] or "Photo"
        session["updated_at"] = _now_iso()
        _save(blob, session)
    except Exception as exc:
        LOGGER.error("session_store.append_exchange error: %s", exc)


@_one_at_a_time
def update_card(email: str, session_id: str, card: dict) -> None:
    """Replace a card in a saved conversation, matched on its id."""
    _, bucket = _get_client()
    if bucket is None:
        return
    blob = bucket.blob(_blob_path(email, session_id))
    session = json.loads(blob.download_as_text())
    for m in session["messages"]:
        if m.get("cards"):
            m["cards"] = [card if c["id"] == card["id"] else c for c in m["cards"]]
    _save(blob, session)


def list_sessions(email: str) -> list[dict]:
    """List sessions for email sorted by updated_at desc, capped at 100."""
    client, bucket = _get_client()
    if client is None or bucket is None:
        return []
    try:
        prefix = f"{_SESSION_PREFIX}/{_email_safe(email)}/"
        blobs = list(client.list_blobs(_GCS_BUCKET, prefix=prefix))
        if not blobs:
            return []

        from concurrent.futures import ThreadPoolExecutor, as_completed

        def _read_blob(blob):
            try:
                data = json.loads(blob.download_as_text())
                return {
                    "session_id": data.get("session_id", ""),
                    "title": data.get("title", "New conversation"),
                    "created_at": data.get("created_at", ""),
                    "updated_at": data.get("updated_at", ""),
                }
            except Exception:
                return None

        sessions = []
        with ThreadPoolExecutor(max_workers=10) as executor:
            futures = [executor.submit(_read_blob, blob) for blob in blobs]
            for future in as_completed(futures):
                result = future.result()
                if result:
                    sessions.append(result)

        sessions.sort(key=lambda s: s.get("updated_at", ""), reverse=True)
        return sessions[:_MAX_SESSIONS]
    except Exception as exc:
        LOGGER.error("session_store.list_sessions error: %s", exc)
        return []


@_one_at_a_time
def rename_session(email: str, session_id: str, new_title: str) -> None:
    """Update the title of a session in GCS."""
    _, bucket = _get_client()
    if bucket is None:
        return
    try:
        blob = bucket.blob(_blob_path(email, session_id))
        if not blob.exists():
            return
        session = json.loads(blob.download_as_text())
        session["title"] = new_title[:80]
        session["updated_at"] = _now_iso()
        _save(blob, session)
    except Exception as exc:
        LOGGER.error("session_store.rename_session error: %s", exc)


def delete_session(email: str, session_id: str) -> None:
    """Delete the GCS blob for a session."""
    _, bucket = _get_client()
    if bucket is None:
        return
    try:
        blob = bucket.blob(_blob_path(email, session_id))
        if blob.exists():
            blob.delete()
    except Exception as exc:
        LOGGER.error("session_store.delete_session error: %s", exc)


def get_restore_context(email: str, session_id: str) -> str:
    """Return the last 20 messages as a plain-text block for cold-start context restore.

    Returns empty string if no prior history exists.
    """
    session = load_session(email, session_id)
    if not session or not session.get("messages"):
        return ""
    import coach_cards
    messages = session["messages"][-_RESTORE_MESSAGES:]
    lines = ["[Prior conversation context — continue naturally from here]"]
    for msg in messages:
        role_label = "User" if msg["role"] == "user" else "Assistant"
        extras = [coach_cards.as_text(c) for c in msg.get("cards") or []] + ["[Sent a photo]"] * len(msg.get("photos") or [])
        lines.append(" ".join([f"{role_label}: {msg['content']}", *extras]))
    lines.append("[End of prior context]")
    return "\n".join(lines)
