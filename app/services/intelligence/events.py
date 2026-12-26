"""Intelligence events: versioned schemas, deduplication keys and the event log.

Every meaningful change the engine detects is recorded as one row of
``intelligence_events`` *in the same transaction* as the state change that
caused it, so state and history can never disagree. The table is the source of
truth and a transactional outbox: the notification worker drains the rows marked
``notification_pending`` (see :mod:`app.services.notifications`), and a relay that
forwards rows to Kafka would be another consumer (``published_at``), not a second
source of truth.

Not only the engine writes events: deliveries, geofence crossings, silent vehicles
and devices, due maintenance and expiring licences are recorded here too, so there is one log of
what happened to a fleet.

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
* Ownership: ``organization_id`` is read from the vehicle, shipment or driver row
  by the insert itself. No caller, message or payload can choose it.
"""

from __future__ import annotations

from datetime import date, datetime
from enum import StrEnum
from typing import Any
from uuid import UUID, uuid4

from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import ScalarSelect, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.models.driver import Driver
from app.models.enums import DelayStatus, EtaBasis, EtaConfidence
from app.models.intelligence import IntelligenceEvent
from app.models.shipment import Shipment
from app.models.vehicle import Vehicle
from app.observability.metrics import INTELLIGENCE_EVENTS, NOTIFICATION_EVENTS_QUEUED

SCHEMA_VERSION = "1"


class EventType(StrEnum):
    ETA_UPDATED = "shipment.eta.updated"
    AT_RISK = "shipment.at_risk"
    DELAYED = "shipment.delayed"
    SEVERELY_DELAYED = "shipment.severely_delayed"
    DELAY_RECOVERED = "shipment.delay_recovered"
    ROUTE_DEVIATION = "vehicle.route_deviation"
    ROUTE_REJOINED = "vehicle.route_rejoined"
    GEOFENCE_ENTERED = "vehicle.geofence_entered"
    GEOFENCE_LEFT = "vehicle.geofence_left"
    TRIP_STARTED = "vehicle.trip_started"
    TRIP_COMPLETED = "vehicle.trip_completed"
    STOP_STARTED = "vehicle.stop_started"
    PROLONGED_STOP = "vehicle.prolonged_stop"
    STOP_COMPLETED = "vehicle.stop_completed"
    SHIPMENT_DELIVERED = "shipment.delivered"
    VEHICLE_INACTIVE = "vehicle.inactive"
    DEVICE_DISCONNECTED = "device.disconnected"
    DEVICE_SUSPICIOUS = "device.suspicious_activity"
    MAINTENANCE_DUE = "maintenance.due"
    MAINTENANCE_OVERDUE = "maintenance.overdue"
    LICENSE_EXPIRING = "driver.license_expiring"
    LICENSE_EXPIRED = "driver.license_expired"


class EventPayload(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class Position(EventPayload):
    latitude: float = Field(ge=-90, le=90)
    longitude: float = Field(ge=-180, le=180)


class EtaUpdated(EventPayload):
    eta: datetime | None
    previous_eta: datetime | None
    confidence: EtaConfidence
    basis: EtaBasis
    remaining_meters: float | None
    change_seconds: float | None
    factors: list[dict[str, str]]


class DelayChanged(EventPayload):
    """Payload of ``at_risk``, ``delayed``, ``severely_delayed`` and ``delay_recovered``."""

    status: DelayStatus
    previous_status: DelayStatus
    deadline: datetime | None
    eta: datetime | None
    delay_seconds: float | None
    reasons: list[str]


class RouteDeviation(EventPayload):
    route_revision_id: UUID | None
    route_kind: str
    deviation_meters: float
    threshold_meters: float
    position: Position
    alert_id: UUID | None = None


class RouteRejoined(EventPayload):
    route_revision_id: UUID | None
    route_kind: str
    deviation_meters: float
    position: Position
    resolved_alerts: int


class GeofenceCrossed(EventPayload):
    """Payload of ``vehicle.geofence_entered`` and ``vehicle.geofence_left``."""

    geofence_id: UUID
    #: As it was called then: the geofence may be renamed or deleted later.
    geofence_name: str
    position: Position
    alert_id: UUID


class TripStarted(EventPayload):
    trip_id: UUID
    started_at: datetime
    position: Position


class TripCompleted(EventPayload):
    trip_id: UUID
    started_at: datetime
    ended_at: datetime
    reason: str
    distance_meters: float
    position: Position


class StopStarted(EventPayload):
    stop_id: UUID
    trip_id: UUID | None
    started_at: datetime
    position: Position
    gap_inferred: bool


class ProlongedStop(EventPayload):
    stop_id: UUID
    started_at: datetime
    stopped_seconds: float
    threshold_seconds: float
    position: Position


class StopCompleted(EventPayload):
    stop_id: UUID
    started_at: datetime
    ended_at: datetime
    duration_seconds: float
    position: Position


class ShipmentDelivered(EventPayload):
    delivered_at: datetime
    deadline: datetime | None


class VehicleInactive(EventPayload):
    last_seen_at: datetime
    threshold_seconds: int


class DeviceDisconnected(EventPayload):
    device_id: UUID
    #: ``None``: never heard from since it was fitted.
    last_heard_at: datetime | None
    offline_after_seconds: int


class DeviceSuspicious(EventPayload):
    device_id: UUID | None
    credential_id: UUID
    failures: int
    reasons: dict[str, int]


class MaintenanceReminder(EventPayload):
    """Payload of ``maintenance.due`` and ``maintenance.overdue``."""

    maintenance_id: UUID
    scheduled_for: datetime


class LicenseReminder(EventPayload):
    """Payload of ``driver.license_expiring`` and ``driver.license_expired``."""

    driver_id: UUID
    expires_on: date


PAYLOADS: dict[EventType, type[EventPayload]] = {
    EventType.ETA_UPDATED: EtaUpdated,
    EventType.AT_RISK: DelayChanged,
    EventType.DELAYED: DelayChanged,
    EventType.SEVERELY_DELAYED: DelayChanged,
    EventType.DELAY_RECOVERED: DelayChanged,
    EventType.ROUTE_DEVIATION: RouteDeviation,
    EventType.ROUTE_REJOINED: RouteRejoined,
    EventType.GEOFENCE_ENTERED: GeofenceCrossed,
    EventType.GEOFENCE_LEFT: GeofenceCrossed,
    EventType.TRIP_STARTED: TripStarted,
    EventType.TRIP_COMPLETED: TripCompleted,
    EventType.STOP_STARTED: StopStarted,
    EventType.PROLONGED_STOP: ProlongedStop,
    EventType.STOP_COMPLETED: StopCompleted,
    EventType.SHIPMENT_DELIVERED: ShipmentDelivered,
    EventType.VEHICLE_INACTIVE: VehicleInactive,
    EventType.DEVICE_DISCONNECTED: DeviceDisconnected,
    EventType.DEVICE_SUSPICIOUS: DeviceSuspicious,
    EventType.MAINTENANCE_DUE: MaintenanceReminder,
    EventType.MAINTENANCE_OVERDUE: MaintenanceReminder,
    EventType.LICENSE_EXPIRING: LicenseReminder,
    EventType.LICENSE_EXPIRED: LicenseReminder,
}

#: Events somebody may want to be told about; the others are history only.
NOTIFIABLE: frozenset[EventType] = frozenset(
    {
        EventType.DELAYED,
        EventType.SEVERELY_DELAYED,
        EventType.DELAY_RECOVERED,
        EventType.SHIPMENT_DELIVERED,
        EventType.ROUTE_DEVIATION,
        EventType.GEOFENCE_ENTERED,
        EventType.GEOFENCE_LEFT,
        EventType.PROLONGED_STOP,
        EventType.VEHICLE_INACTIVE,
        EventType.DEVICE_DISCONNECTED,
        EventType.DEVICE_SUSPICIOUS,
        EventType.MAINTENANCE_DUE,
        EventType.MAINTENANCE_OVERDUE,
        EventType.LICENSE_EXPIRING,
        EventType.LICENSE_EXPIRED,
    }
)

DELAY_EVENT_BY_STATUS: dict[DelayStatus, EventType] = {
    DelayStatus.AT_RISK: EventType.AT_RISK,
    DelayStatus.DELAYED: EventType.DELAYED,
    DelayStatus.SEVERELY_DELAYED: EventType.SEVERELY_DELAYED,
}


def payload_schema(event_type: EventType) -> dict[str, Any]:
    """The JSON schema of one event type's payload (for documentation)."""
    return PAYLOADS[event_type].model_json_schema()


def _owner(
    vehicle_id: UUID | None, shipment_id: UUID | None, driver_id: UUID | None
) -> ScalarSelect[UUID] | None:
    """The organization of the row the event is about, read by the database."""
    for model, identifier in ((Vehicle, vehicle_id), (Shipment, shipment_id), (Driver, driver_id)):
        if identifier is not None:
            # The table, not the entity: this must not depend on a bound tenant.
            columns = model.__table__.c
            return select(columns.organization_id).where(columns.id == identifier).scalar_subquery()
    return None


async def record_event(
    session: AsyncSession,
    *,
    event_type: EventType,
    dedupe_key: str,
    occurred_at: datetime,
    payload: EventPayload,
    vehicle_id: UUID | None,
    shipment_id: UUID | None,
    correlation_id: str | None,
    driver_id: UUID | None = None,
    notify: bool = True,
) -> bool:
    """Append one event unless its ``dedupe_key`` exists; ``True`` if written.

    ``notify=False`` keeps a notifiable event as history that is not announced.
    """
    expected = PAYLOADS[event_type]
    if not isinstance(payload, expected):
        raise TypeError(f"{event_type} needs a {expected.__name__} payload")
    if len(dedupe_key) > 200:
        raise ValueError("dedupe_key is longer than 200 characters")
    pending = notify and event_type in NOTIFIABLE and get_settings().notifications_enabled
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
            organization_id=_owner(vehicle_id, shipment_id, driver_id),
            notification_pending=pending,
        )
        .on_conflict_do_nothing(index_elements=["dedupe_key"])
        .returning(IntelligenceEvent.id)
    )
    written = (await session.execute(statement)).scalar_one_or_none() is not None
    if written:
        INTELLIGENCE_EVENTS.labels(event_type.value).inc()
        if pending:
            NOTIFICATION_EVENTS_QUEUED.inc()
    return written
