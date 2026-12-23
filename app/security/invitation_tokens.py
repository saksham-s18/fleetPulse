"""One-time invitation tokens: ``fpi_`` plus 256 random bits.

Only the SHA-256 digest is stored (the value is uniformly random, so a slow
hash adds nothing). The token is returned once, to whoever created the
invitation, and is accepted in request bodies only, never in a URL, where it
would end up in access logs.
"""

import hashlib
import re
import secrets

TOKEN_PREFIX = "fpi_"
_PATTERN = re.compile(rf"^{TOKEN_PREFIX}[A-Za-z0-9_-]{{43}}$")


def new_invitation_token() -> str:
    return f"{TOKEN_PREFIX}{secrets.token_urlsafe(32)}"


def hash_invitation_token(token: str) -> str | None:
    """The stored digest, or ``None`` when the value is not a token at all."""
    if not _PATTERN.fullmatch(token):
        return None
    return hashlib.sha256(token.encode("ascii")).hexdigest()
