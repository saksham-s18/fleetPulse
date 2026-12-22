"""``Idempotency-Key`` support shared by create routes without a natural key."""

from typing import Annotated

from fastapi import Header

from app.core.exceptions import ConflictError
from app.security.context import current_actor_label
from app.services.idempotency import HEADER, MAX_KEY_LENGTH

IDEMPOTENCY_REPLAYED_HEADER = "Idempotent-Replayed"

IdempotencyKeyHeader = Annotated[
    str | None,
    Header(
        alias=HEADER,
        max_length=MAX_KEY_LENGTH,
        description=(
            "Optional client-chosen key (1-200 visible ASCII characters, e.g. a UUID). "
            "Resending the same request with the same key within the retention period "
            "returns the recorded outcome instead of creating a second resource; "
            "reusing a key for a different request is rejected with 422."
        ),
    ),
]


class IdempotentResourceGoneError(ConflictError):
    """The key's recorded resource was deleted after it was created."""

    code = "idempotency_resource_gone"


class IdempotentReplayUnavailableError(ConflictError):
    """The recorded outcome contained a secret that is never stored."""

    code = "idempotency_replay_unavailable"


def idempotency_scope(operation: str) -> str:
    """Keys are private to the caller: one caller's key never matches another's."""
    return f"{current_actor_label() or 'anonymous'}:{operation}"
