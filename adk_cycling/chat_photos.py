"""
Photos sent to the coach. Kept with the conversation in the private bucket, with location
data stripped, served only through the signed-in app, and deleted with the conversation:
  gs://{bucket}/cycling-coach/chat-photos/{email_safe}/{session_id}/{photo_id}.jpg
"""
from __future__ import annotations

import logging
import os
import re
from uuid import uuid4

LOGGER = logging.getLogger(__name__)

_GCS_BUCKET = os.environ.get("GCS_PROFILE_BUCKET", "")
_ID = re.compile(r"[A-Za-z0-9-]{8,64}")
MAX_BYTES = 15 * 1024 * 1024
MAX_PER_MESSAGE = 4


def _folder(email: str, session_id: str) -> str:
    if not _ID.fullmatch(session_id):
        raise ValueError("bad id")
    return f"cycling-coach/chat-photos/{re.sub(r'[^a-zA-Z0-9_-]', '_', email)}/{session_id}/"


def _bucket():
    from google.cloud import storage
    return storage.Client().bucket(_GCS_BUCKET)


def save(email: str, session_id: str, raw: bytes) -> str:
    """Raises ValueError if it isn't a picture."""
    import skin_image
    full, _, _, _ = skin_image.process_upload(raw)
    photo_id = uuid4().hex
    _bucket().blob(f"{_folder(email, session_id)}{photo_id}.jpg").upload_from_string(full, content_type="image/jpeg")
    return photo_id


def load(email: str, session_id: str, photo_id: str) -> bytes | None:
    if not _ID.fullmatch(photo_id):
        return None
    blob = _bucket().blob(f"{_folder(email, session_id)}{photo_id}.jpg")
    return blob.download_as_bytes() if blob.exists() else None


def delete_all(email: str, session_id: str) -> None:
    for blob in _bucket().list_blobs(prefix=_folder(email, session_id)):
        blob.delete()
