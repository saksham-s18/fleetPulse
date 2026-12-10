"""Argon2id password hashing and verification.

Argon2id is used with an explicit memory/time/parallelism profile; the encoded
hash is the only value ever persisted. Verification is constant-time with
respect to the compared hash, and malformed stored hashes are treated as a
normal verification failure instead of leaking an internal exception.
"""

from argon2 import PasswordHasher
from argon2.exceptions import InvalidHashError, VerificationError, VerifyMismatchError

_HASHER = PasswordHasher(
    time_cost=3,
    memory_cost=65_536,
    parallelism=4,
    hash_len=32,
    salt_len=16,
)


def hash_password(password: str) -> str:
    """Return a salted Argon2id encoded hash for ``password``."""
    return _HASHER.hash(password)


def verify_password(password: str, password_hash: str) -> bool:
    """Return ``True`` only when ``password`` matches ``password_hash``."""
    try:
        return bool(_HASHER.verify(password_hash, password))
    except (VerifyMismatchError, VerificationError, InvalidHashError):
        return False


def password_needs_rehash(password_hash: str) -> bool:
    """Return ``True`` when the stored hash uses outdated parameters."""
    try:
        return bool(_HASHER.check_needs_rehash(password_hash))
    except InvalidHashError:
        return True


#: A valid Argon2id hash of a random throw-away value. Verifying against it for
#: unknown accounts keeps failed-login timing closer to a real password check.
DUMMY_PASSWORD_HASH = _HASHER.hash("fleetpulse-dummy-password-not-a-credential")
