"""Request-scoped identity used by services for attribution and auditing.

Services must not depend on FastAPI. A reusable dependency binds the current
principal here for the duration of the request; direct service calls (tests,
workers) simply see no actor and keep their historical fallback labels.
"""

from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from uuid import UUID

_actor_user_id: ContextVar[UUID | None] = ContextVar("actor_user_id", default=None)
_actor_label: ContextVar[str | None] = ContextVar("actor_label", default=None)
_actor_email: ContextVar[str | None] = ContextVar("actor_email", default=None)


def current_actor_user_id() -> UUID | None:
    return _actor_user_id.get()


def current_actor_label() -> str | None:
    return _actor_label.get()


def current_actor_email() -> str | None:
    return _actor_email.get()


@contextmanager
def actor_scope(
    *,
    user_id: UUID | None,
    label: str | None,
    email: str | None = None,
) -> Iterator[None]:
    """Bind the authenticated identity for the duration of a request."""
    user_token = _actor_user_id.set(user_id)
    label_token = _actor_label.set(label)
    email_token = _actor_email.set(email)
    try:
        yield
    finally:
        _actor_user_id.reset(user_token)
        _actor_label.reset(label_token)
        _actor_email.reset(email_token)
