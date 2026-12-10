"""Email normalisation shared by registration, login and provisioning."""

import re

_MAX_EMAIL_LENGTH = 320
_EMAIL_PATTERN = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")


class InvalidEmailError(ValueError):
    """The supplied value cannot be used as an account identifier."""


def normalize_email(value: str) -> str:
    """Return the canonical lower-case form used for uniqueness and lookup."""
    candidate = value.strip().lower()
    if not candidate or len(candidate) > _MAX_EMAIL_LENGTH or not _EMAIL_PATTERN.match(candidate):
        raise InvalidEmailError("a valid email address is required")
    return candidate
