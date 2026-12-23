"""Opaque per-device credentials.

A device token has the form ``fpd_<key id>.<secret>``:

- ``key id`` is 16 lowercase hex characters (64 random bits). It is public:
  it identifies the credential for lookup, audit and rate limiting, and it
  appears in logs as ``device:<key id>``.
- ``secret`` is 43 URL-safe base64 characters (256 random bits). Only its
  SHA-256 digest is persisted. A slow password hash is unnecessary because the
  secret is uniformly random, never chosen by a person; SHA-256 keeps the
  per-request verification cheap enough for GPS-rate traffic.

The full token is returned exactly once, when the credential is issued.
Parsing is strict and length-bounded before any regular expression runs, so an
oversized or malformed header is rejected without database work.
"""

from __future__ import annotations

import hashlib
import hmac
import re
import secrets
from dataclasses import dataclass

TOKEN_PREFIX = "fpd_"
KEY_ID_BYTES = 8
SECRET_BYTES = 32
_KEY_ID_LENGTH = KEY_ID_BYTES * 2
_SECRET_LENGTH = 43  # len(token_urlsafe(32))
TOKEN_LENGTH = len(TOKEN_PREFIX) + _KEY_ID_LENGTH + 1 + _SECRET_LENGTH
_TOKEN_PATTERN = re.compile(
    rf"^{TOKEN_PREFIX}(?P<key_id>[0-9a-f]{{{_KEY_ID_LENGTH}}})\.(?P<secret>[A-Za-z0-9_-]{{{_SECRET_LENGTH}}})$"
)
#: Digest compared against when the key id is unknown, so a miss costs the
#: same constant-time comparison as a hit.
_DUMMY_DIGEST = hashlib.sha256(b"fleetpulse-unknown-device-credential").hexdigest()


@dataclass(frozen=True, slots=True)
class ParsedDeviceToken:
    key_id: str
    secret: str


@dataclass(frozen=True, slots=True)
class NewDeviceToken:
    key_id: str
    token: str
    secret_hash: str


def new_device_token() -> NewDeviceToken:
    """Return a fresh token, its public key id and the digest to persist."""
    key_id = secrets.token_hex(KEY_ID_BYTES)
    secret = secrets.token_urlsafe(SECRET_BYTES)
    return NewDeviceToken(
        key_id=key_id,
        token=f"{TOKEN_PREFIX}{key_id}.{secret}",
        secret_hash=hash_device_secret(secret),
    )


def parse_device_token(value: str) -> ParsedDeviceToken | None:
    """Return the token's parts, or ``None`` when it is not well formed."""
    if len(value) != TOKEN_LENGTH:
        return None
    match = _TOKEN_PATTERN.match(value)
    if match is None:
        return None
    return ParsedDeviceToken(key_id=match.group("key_id"), secret=match.group("secret"))


def hash_device_secret(secret: str) -> str:
    return hashlib.sha256(secret.encode("ascii")).hexdigest()


def secret_matches(secret: str, stored_hash: str | None) -> bool:
    """Constant-time comparison; ``None`` (unknown key id) never matches."""
    expected = stored_hash if stored_hash is not None else _DUMMY_DIGEST
    matched = hmac.compare_digest(hash_device_secret(secret), expected)
    return matched and stored_hash is not None
