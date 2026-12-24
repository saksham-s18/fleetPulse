"""Correlation identifiers carried through logs, HTTP and Kafka.

A correlation id ties together the log lines of one API request and, through a
Kafka message header, the consumer-side processing of the event it produced.
The value lives in a :class:`~contextvars.ContextVar`, so concurrent asyncio
tasks never see each other's identifier.
"""

import re
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar

CORRELATION_HEADER = "X-Correlation-ID"
KAFKA_CORRELATION_HEADER = "x-correlation-id"
#: Set on a record re-published by the DLQ replay worker: the registry id of
#: the quarantined message being replayed, and the replay attempt's id. A
#: consumer that quarantines the replayed record again stores both, so the new
#: DLQ row links back to the original one (lineage) and the replay worker can
#: tell that its replay failed downstream.
KAFKA_DLQ_MESSAGE_ID_HEADER = "x-fleetpulse-dlq-message-id"
KAFKA_DLQ_REPLAY_ID_HEADER = "x-fleetpulse-dlq-replay-id"

_MAX_LENGTH = 64
_SAFE = re.compile(r"^[A-Za-z0-9._:\-]+$")

_correlation_id: ContextVar[str | None] = ContextVar("correlation_id", default=None)

#: What a log line may say it is about. Identifiers only: never a name, an
#: address, a token or a position.
LOG_CONTEXT_FIELDS = frozenset(
    {
        "organization_id",
        "user_id",
        "event_id",
        "vehicle_id",
        "shipment_id",
        "notification_id",
        "delivery_id",
    }
)
#: Mutable on purpose: an identifier learnt deep inside a request (the
#: organization, say) also has to reach the lines logged further out.
_log_context: ContextVar[dict[str, str] | None] = ContextVar("log_context", default=None)


def new_correlation_id() -> str:
    return uuid.uuid4().hex


def sanitize_correlation_id(value: str | None) -> str | None:
    """Return ``value`` when it is safe to log and echo, otherwise ``None``.

    Externally supplied ids are restricted to a conservative character set and
    length so they can never inject log lines or oversized headers.
    """
    if value is None:
        return None
    candidate = value.strip()
    if not candidate or len(candidate) > _MAX_LENGTH or not _SAFE.match(candidate):
        return None
    return candidate


def get_correlation_id() -> str | None:
    return _correlation_id.get()


@contextmanager
def correlation_scope(value: str | None = None) -> Iterator[str]:
    """Bind a correlation id for the duration of the block.

    A missing or unsafe ``value`` is replaced by a freshly generated id.
    """
    correlation_id = sanitize_correlation_id(value) or new_correlation_id()
    token = _correlation_id.set(correlation_id)
    context_token = _log_context.set({})
    try:
        yield correlation_id
    finally:
        _log_context.reset(context_token)
        _correlation_id.reset(token)


def bind_log_context(**identifiers: object) -> None:
    """Attach identifiers to every further log line of the current scope.

    ``None`` values are skipped. Outside a :func:`correlation_scope` this does
    nothing, so an identifier can never outlive the work it belongs to.
    """
    unknown = identifiers.keys() - LOG_CONTEXT_FIELDS
    if unknown:
        raise ValueError(f"not a log context field: {', '.join(sorted(unknown))}")
    context = _log_context.get()
    if context is not None:
        context.update({k: str(v) for k, v in identifiers.items() if v is not None})


def get_log_context() -> dict[str, str]:
    return dict(_log_context.get() or {})
