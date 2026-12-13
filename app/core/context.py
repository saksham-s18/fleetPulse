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
    try:
        yield correlation_id
    finally:
        _correlation_id.reset(token)
