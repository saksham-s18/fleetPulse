"""Opaque keyset cursors over ``(timestamp, uuid)`` orderings.

Shared by every newest-first list endpoint that pages with a keyset instead of
``OFFSET`` (DLQ messages and replays, retention runs). The cursor is URL-safe
base64 of ``"<ISO-8601 UTC timestamp>|<uuid>"``; it is opaque to clients and
validated strictly on the way back in.
"""

from __future__ import annotations

import base64
import binascii
from datetime import UTC, datetime
from uuid import UUID

from app.core.exceptions import InvalidQueryError


def encode_cursor(timestamp: datetime, identifier: UUID) -> str:
    raw = f"{timestamp.astimezone(UTC).isoformat()}|{identifier}"
    return base64.urlsafe_b64encode(raw.encode("ascii")).decode("ascii").rstrip("=")


def decode_cursor(value: str | None) -> tuple[datetime, UUID] | None:
    if value is None:
        return None
    try:
        padded = value + "=" * (-len(value) % 4)
        raw = base64.urlsafe_b64decode(padded.encode("ascii")).decode("ascii")
        timestamp_text, identifier_text = raw.rsplit("|", 1)
        timestamp = datetime.fromisoformat(timestamp_text)
        if timestamp.tzinfo is None:
            timestamp = timestamp.replace(tzinfo=UTC)
        return timestamp, UUID(identifier_text)
    except (ValueError, UnicodeDecodeError, binascii.Error) as exc:
        raise InvalidQueryError("cursor is malformed or no longer valid") from exc
