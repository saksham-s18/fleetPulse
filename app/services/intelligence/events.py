"""Intelligence events: versioned schemas, deduplication keys and the event log.

Every meaningful change the engine detects is recorded as one row of
``intelligence_events`` *in the same transaction* as the state change that
caused it, so state and history can never disagree. The table is the source of
truth; a relay that forwards rows to Kafka is a consumer of it (``published_at``),
not a second source of truth.

Contract
--------
* ``event_type`` is one of :class:`EventType`; ``schema_version`` is the
  payload version (``"1"``). Payload fields are only ever *added* within a
  version; renaming or removing one needs a new version.
* ``dedupe_key`` is deterministic - derived from the entity (trip, stop,
  shipment) and the triggering observation - so redelivering or replaying the
  same GPS event writes nothing new (``INSERT ... ON CONFLICT DO NOTHING``).
* ``correlation_id`` is the triggering GPS ``event_id``, the sweep run, or the
  API request that caused the change.
* Ordering: events of one vehicle are produced by one consumer partition in
  ``recorded_at`` order; ``occurred_at`` is the domain time (GPS time), and
  ``created_at`` the processing time. Delivery to any downstream consumer is
  at-least-once; consumers deduplicate on ``id`` or ``dedupe_key``.
"""

from __future__ import annotations

from datetime import datetime
from enum import StrEnum
from typing import Any
from uuid import UUID, uuid4

from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.enums import DelayStatus, EtaBasis, EtaConfidence
from app.models.intelligence import IntelligenceEvent
from app.observability.metrics import INTELLIGENCE_EVENTS

SCHEMA_VERSION = "1"


class EventType(StrEnum):
    ETA_UPDATED = "shipment.eta.updated"
    AT_RISK = "shipment.at_risk"
    DELAYED = "shipment.delayed"
    SEVERELY_DELAYED = "shipment.severely_delayed"
    DELAY_RECOVERED = "shipment.delay_recovered"
    ROUTE_DEVIATION = "vehicle.route_deviation"
    ROUTE_REJOINED = "vehicle.route_rejoined"
    TRIP_STARTED = "vehicle.trip_started"
    TRIP_COMPLETED = "vehicle.trip_completed"
    STOP_STARTED = "vehicle.stop_started"
    PROLONGED_STOP = "vehicle.prolonged_stop"
    STOP_COMPLETED = "vehicle.stop_completed"


class _Payload(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class Position(_Payload):
    latitude: float = Field(ge=-90, le=90)
    longitude: float = Field(ge=-180, le=180)


class EtaUpdated(_Payload):
    eta: datetime | None
    previous_eta: datetime | None
    confidence: EtaConfidence
    basis: EtaBasis
    remaining_meters: float | None
    change_seconds: float | None
    factors: list[dict[str, str]]


class DelayChanged(_Payload):
    """Payload of ``at_risk``, ``delayed``, ``severely_delayed`` and ``delay_recovered``."""

    status: DelayStatus
    previous_status: DelayStatus
    deadline: datetime | None
    eta: datetime | None
    delay_seconds: float | None
    reasons: list[str]


class RouteDeviation(_Payload):
    route_revision_id: UUID | None
    route_kind: str
    deviation_meters: float
    threshold_meters: float
    position: Position
    alert_id: UUID | None = None


class RouteRejoined(_Payload):
    route_revision_id: UUID | None
    route_kind: str
    deviation_meters: float
    position: Position
    resolved_alerts: int


class TripStarted(_Payload):
    trip_id: UUID
    started_at: datetime
    position: Position


class TripCompleted(_Payload):
    trip_id: UUID
    started_at: datetime
    ended_at: datetime
    reason: str
    distance_meters: float
    position: Position


class StopStarted(_Payload):
    stop_id: UUID
    trip_id: UUID | None
    started_at: datetime
    position: Position
    gap_inferred: bool


class ProlongedStop(_Payload):
    stop_id: UUID
    started_at: datetime
    stopped_seconds: float
    threshold_seconds: float
    position: Position


class StopCompleted(_Payload):
    stop_id: UUID
    started_at: datetime
    ended_at: datetime
    duration_seconds: float
    position: Position


PAYLOADS: dict[EventType, type[_Payload]] = {
    EventType.ETA_UPDATED: EtaUpdated,
    EventType.AT_RISK: DelayChanged,
    EventType.DELAYED: DelayChanged,
    EventType.SEVERELY_DELAYED: DelayChanged,
    EventType.DELAY_RECOVERED: DelayChanged,
    EventType.ROUTE_DEVIATION: RouteDeviation,
    EventType.ROUTE_REJOINED: RouteRejoined,
    EventType.TRIP_STARTED: TripStarted,
    EventType.TRIP_COMPLETED: TripCompleted,
    EventType.STOP_STARTED: StopStarted,
    EventType.PROLONGED_STOP: ProlongedStop,
    EventType.STOP_COMPLETED: StopCompleted,
}

DELAY_EVENT_BY_STATUS: dict[DelayStatus, EventType] = {
    DelayStatus.AT_RISK: EventType.AT_RISK,
    DelayStatus.DELAYED: EventType.DELAYED,
    DelayStatus.SEVERELY_DELAYED: EventType.SEVERELY_DELAYED,
}


def payload_schema(event_type: EventType) -> dict[str, Any]:
    """The JSON schema of one event type's payload (for documentation)."""
    return PAYLOADS[event_type].model_json_schema()


async def record_event(
    session: AsyncSession,
    *,
    event_type: EventType,
    dedupe_key: str,
    occurred_at: datetime,
    payload: _Payload,
    vehicle_id: UUID | None,
    shipment_id: UUID | None,
    correlation_id: str | None,
) -> bool:
    """Append one event unless its ``dedupe_key`` exists; ``True`` if written."""
    expected = PAYLOADS[event_type]
    if not isinstance(payload, expected):
        raise TypeError(f"{event_type} needs a {expected.__name__} payload")
    if len(dedupe_key) > 200:
        raise ValueError("dedupe_key is longer than 200 characters")
    statement = (
        pg_insert(IntelligenceEvent)
        .values(
            id=uuid4(),
            event_type=event_type.value,
            schema_version=SCHEMA_VERSION,
            dedupe_key=dedupe_key,
            vehicle_id=vehicle_id,
            shipment_id=shipment_id,
            occurred_at=occurred_at,
            correlation_id=None if correlation_id is None else correlation_id[:100],
            payload=payload.model_dump(mode="json"),
        )
        .on_conflict_do_nothing(index_elements=["dedupe_key"])
        .returning(IntelligenceEvent.id)
    )
    written = (await session.execute(statement)).scalar_one_or_none() is not None
    if written:
        INTELLIGENCE_EVENTS.labels(event_type.value).inc()
    return written
