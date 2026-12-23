"""Event-time integrity: the one rule every GPS path enforces.

A device reports ``recorded_at``; FleetPulse assigns the receive time itself.
An observation is *invalid* when

- ``recorded_at`` is later than the trusted receive time plus the configured
  skew (``GPS_MAX_FUTURE_SKEW_SECONDS``, default 300 s, at most 3600 s), or
- ``speed_kmph`` exceeds ``GPS_MAX_SPEED_KMH`` (default 400 km/h).

Both boundaries are inclusive: exactly ``received_at + skew`` and exactly the
maximum speed are valid; one millisecond (or any amount) more is not.

Timestamp trust contract
------------------------
``received_at`` is never read from a device payload. It is established by
trusted server-side code only:

- The ingestion API stamps every published record with the Kafka header
  :data:`INGESTED_AT_HEADER` (UTC, ISO-8601) at the moment it accepted the
  request.
- A consumer validates against ``min(header, consumer clock)``. A header can
  therefore only make validation *stricter*: a forged header in the future is
  capped by the consumer clock, and a record without the header (a direct Kafka
  producer, or an API pod older than this contract) is validated against the
  consumer clock.
- A dead-lettered record keeps its trusted reference time in the DLQ registry
  (``original_ingested_at``, falling back to the server-side first quarantine
  time), and a DLQ replay re-validates and re-publishes against that time, so
  an event can never become valid merely because wall-clock time passed while
  it waited in the DLQ.
- PostgreSQL stores its own ``now()`` as ``gps_telemetry.received_at``.

This module has no I/O. Readers of PostgreSQL apply the same rule in SQL via
:func:`valid_telemetry_clause` and the Redis Lua scripts receive the skew as an
argument.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from sqlalchemy.sql.elements import ColumnElement

    from app.core.config import Settings
    from app.schemas.gps import GpsEvent

DEFAULT_MAX_FUTURE_SKEW_SECONDS = 300
#: The database constraint allows one hour; the setting may never exceed it,
#: otherwise the API would accept events PostgreSQL then refuses.
MAX_FUTURE_SKEW_CEILING_SECONDS = 3_600
DEFAULT_MAX_SPEED_KMH = 400.0

#: Kafka header carrying the trusted server ingestion time.
INGESTED_AT_HEADER = "x-fleetpulse-ingested-at"
_MAX_HEADER_LENGTH = 64


class EventTimeViolation(StrEnum):
    """Permanent rejection reasons (also the DLQ ``error_type``)."""

    FUTURE_TIMESTAMP = "invalid_event_time"
    SPEED = "invalid_speed"


@dataclass(frozen=True, slots=True)
class EventTimeIssue:
    """Why an observation was rejected. ``message`` is safe for logs and APIs."""

    violation: EventTimeViolation
    message: str


def _require_aware(value: datetime, name: str) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{name} must include a timezone offset")
    return value.astimezone(UTC)


@dataclass(frozen=True, slots=True)
class EventTimePolicy:
    """Validation limits; construct from settings with :func:`configured_policy`."""

    max_future_skew_seconds: int = DEFAULT_MAX_FUTURE_SKEW_SECONDS
    max_speed_kmh: float = DEFAULT_MAX_SPEED_KMH

    def __post_init__(self) -> None:
        if not 0 <= self.max_future_skew_seconds <= MAX_FUTURE_SKEW_CEILING_SECONDS:
            raise ValueError(
                f"max_future_skew_seconds must be between 0 and {MAX_FUTURE_SKEW_CEILING_SECONDS}"
            )
        if not self.max_speed_kmh > 0:
            raise ValueError("max_speed_kmh must be positive")

    @property
    def max_future_skew(self) -> timedelta:
        return timedelta(seconds=self.max_future_skew_seconds)

    @property
    def max_future_skew_ms(self) -> int:
        return self.max_future_skew_seconds * 1000

    def latest_acceptable(self, received_at: datetime) -> datetime:
        """The newest ``recorded_at`` still valid for ``received_at``."""
        return _require_aware(received_at, "received_at") + self.max_future_skew

    def is_future_dated(self, recorded_at: datetime, received_at: datetime) -> bool:
        return _require_aware(recorded_at, "recorded_at") > self.latest_acceptable(received_at)

    def check(
        self,
        *,
        recorded_at: datetime,
        speed_kmph: float,
        received_at: datetime,
    ) -> EventTimeIssue | None:
        """Return the first violation, or ``None`` for a valid observation."""
        if self.is_future_dated(recorded_at, received_at):
            return EventTimeIssue(
                EventTimeViolation.FUTURE_TIMESTAMP,
                f"recorded_at {_iso(recorded_at)} is more than "
                f"{self.max_future_skew_seconds} s after the server receive time "
                f"{_iso(received_at)}",
            )
        # ``not <=`` also rejects NaN should a caller bypass the schema.
        if not speed_kmph <= self.max_speed_kmh:
            return EventTimeIssue(
                EventTimeViolation.SPEED,
                f"speed_kmph {speed_kmph:g} exceeds the maximum of {self.max_speed_kmh:g} km/h",
            )
        return None

    def check_event(self, event: GpsEvent, *, received_at: datetime) -> EventTimeIssue | None:
        return self.check(
            recorded_at=event.recorded_at,
            speed_kmph=event.speed_kmph,
            received_at=received_at,
        )


def policy_from_settings(settings: Settings) -> EventTimePolicy:
    """The policy described by ``settings`` (pass the worker's own settings)."""
    return EventTimePolicy(
        max_future_skew_seconds=settings.gps_max_future_skew_seconds,
        max_speed_kmh=settings.gps_max_speed_kmh,
    )


def configured_policy() -> EventTimePolicy:
    """The policy described by the process-wide settings (``get_settings()``)."""
    from app.core.config import get_settings

    settings = get_settings()
    return EventTimePolicy(
        max_future_skew_seconds=settings.gps_max_future_skew_seconds,
        max_speed_kmh=settings.gps_max_speed_kmh,
    )


def utc_now() -> datetime:
    return datetime.now(UTC)


def trusted_received_at(ingested_at: datetime | None, now: datetime) -> datetime:
    """``min(ingested_at, now)``: a header may only tighten validation."""
    now = _require_aware(now, "now")
    if ingested_at is None:
        return now
    return min(_require_aware(ingested_at, "ingested_at"), now)


def format_ingested_at(value: datetime) -> bytes:
    """Header encoding of a trusted ingestion time (UTC, microseconds)."""
    return _require_aware(value, "ingested_at").isoformat(timespec="microseconds").encode("ascii")


def parse_ingested_at(raw: bytes | str | None) -> datetime | None:
    """Parse a header value; anything malformed or naive counts as absent.

    Absent means "validate against the consumer clock", which is never more
    lenient than any well-formed header, so ignoring garbage is safe.
    """
    if raw is None:
        return None
    try:
        text = raw.decode("ascii") if isinstance(raw, bytes) else raw
    except UnicodeDecodeError:
        return None
    if not text or len(text) > _MAX_HEADER_LENGTH:
        return None
    try:
        value = datetime.fromisoformat(text)
    except ValueError:
        return None
    if value.tzinfo is None or value.utcoffset() is None:
        return None
    return value.astimezone(UTC)


def valid_telemetry_clause(skew_seconds: int) -> ColumnElement[bool]:
    """SQL predicate selecting ``gps_telemetry`` rows that obey the skew rule.

    Rows written before the database constraint (or within its one-hour
    ceiling but beyond the configured skew) are excluded from every reader
    that decides "latest", replays or rebuilds a projection.
    """
    from app.models.gps_telemetry import GpsTelemetry

    return GpsTelemetry.recorded_at <= GpsTelemetry.received_at + timedelta(seconds=skew_seconds)


def _iso(value: datetime) -> str:
    return value.astimezone(UTC).isoformat(timespec="milliseconds")
