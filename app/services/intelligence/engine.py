"""Per-event shipment and vehicle intelligence (the evaluation worker's third stage).

For each GPS event, in **one** PostgreSQL transaction:

1. lock the vehicle's ``vehicle_movement`` row (created on first sight) - the
   per-vehicle serialisation point;
2. drop the event if it is not newer than the last one applied (duplicate or
   out of order: at-least-once delivery makes both normal);
3. advance the trip/stop state machine (:mod:`.movement`) and persist trips,
   stops, events and ``PROLONGED_STOP`` alerts for its transitions;
4. if the vehicle carries an in-transit shipment, lock that shipment's
   ``shipment_intelligence`` row, project the position onto the shipment's
   route, compute the ETA (:mod:`.eta`) and the delay status (:mod:`.delay`),
   and record ``shipment.*`` events and ``SHIPMENT_DELAY`` alerts on change.

Everything is derived from the event and PostgreSQL state, with ``as_of`` set
to the event's ``recorded_at``: processing the same events again (redelivery,
replay, a restarted worker) reaches the same rows, and every write is guarded
by a deduplication key or a row version. Only the periodic sweep
(:mod:`.sweeper`) evaluates "now".

Shipment attribution
--------------------
The vehicle's assignment active at ``recorded_at`` decides which shipment an
event belongs to. Without one, a device-declared ``shipment_id`` is accepted
only if that shipment's *current* assignment is this vehicle (store-and-forward
devices upload buffered fixes after the fact). A spoofed or stale shipment id
is therefore never attributed. Only ``in_transit`` shipments are evaluated.

Lock order is always ``vehicle_movement`` then ``shipment_intelligence``; the
sweep locks only the latter (``SKIP LOCKED``), so they cannot deadlock.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable
from dataclasses import dataclass, fields
from datetime import datetime
from enum import StrEnum
from typing import Any
from uuid import UUID, uuid5

from sqlalchemy import and_, or_, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.models.enums import (
    AlertSeverity,
    AlertStatus,
    AlertType,
    DelayStatus,
    MovementState,
    ShipmentStatus,
    StopStatus,
    TripStatus,
)
from app.models.intelligence import (
    ShipmentIntelligence,
    VehicleMovement,
    VehicleStop,
    VehicleTrip,
)
from app.models.route import RouteRevision, ShipmentRouteAssignment
from app.models.shipment import Shipment
from app.models.vehicle import Vehicle
from app.models.vehicle_assignment import VehicleAssignment
from app.observability.metrics import (
    ALERTS_CREATED,
    ALERTS_RESOLVED_BY_SYSTEM,
    INTELLIGENCE_DELAY_TRANSITIONS,
    INTELLIGENCE_DURATION,
    INTELLIGENCE_EVALUATIONS,
)
from app.repositories.alert import AlertRepository, NewAlert
from app.schemas.gps import GpsEvent
from app.services.geometry import GeometryError, Point, haversine_meters
from app.services.intelligence import events as ev
from app.services.intelligence.config import IntelligenceConfig
from app.services.intelligence.delay import DelayAssessment, DeliveryWindow, classify
from app.services.intelligence.eta import (
    EtaInputs,
    EtaResult,
    RouteKind,
    estimate,
    is_significant_change,
    stabilise,
)
from app.services.intelligence.movement import (
    MovementSnapshot,
    Observation,
    ObservationOutcome,
    Transition,
    TransitionKind,
    advance,
)
from app.services.intelligence.route_geometry import RouteGeometry

logger = logging.getLogger(__name__)

#: Namespace of the deterministic trip and stop ids (uuid5 of vehicle + start).
ENTITY_NAMESPACE = UUID("8a0c7f8e-5f1d-4c39-9d6e-2b7a4f0e9c11")
SNAPSHOT_VERSION = 1
ROUTE_CACHE_LIMIT = 2_000

_DELAY_RANK = {
    DelayStatus.ON_TIME: 0,
    DelayStatus.AT_RISK: 1,
    DelayStatus.DELAYED: 2,
    DelayStatus.SEVERELY_DELAYED: 3,
}
_SEVERITY_RANK = {AlertSeverity.INFO: 0, AlertSeverity.WARNING: 1, AlertSeverity.CRITICAL: 2}


class IntelligenceOutcome(StrEnum):
    DISABLED = "disabled"
    UNKNOWN_VEHICLE = "unknown_vehicle"
    DUPLICATE = "duplicate"
    OUT_OF_ORDER = "out_of_order"
    IMPLAUSIBLE = "implausible"
    APPLIED = "applied"


@dataclass(frozen=True, slots=True)
class IntelligenceResult:
    outcome: IntelligenceOutcome
    shipment_id: UUID | None = None
    transitions: tuple[TransitionKind, ...] = ()
    events_written: int = 0


# ---------------------------------------------------------------------------
# snapshot persistence
# ---------------------------------------------------------------------------
_DATETIME_FIELDS = {
    "state_since",
    "last_recorded_at",
    "rest_since",
    "move_since",
    "trip_started_at",
    "stop_started_at",
    "rejected_at",
}
_POINT_FIELDS = {"last_point", "rest_point", "move_point", "stop_point", "rejected_point"}


def snapshot_to_json(snapshot: MovementSnapshot) -> dict[str, Any]:
    data: dict[str, Any] = {"v": SNAPSHOT_VERSION}
    for item in fields(snapshot):
        value = getattr(snapshot, item.name)
        if value is None:
            data[item.name] = None
        elif item.name in _DATETIME_FIELDS:
            data[item.name] = value.isoformat()
        elif item.name in _POINT_FIELDS:
            data[item.name] = [value[0], value[1]]
        elif item.name == "last_event_id":
            data[item.name] = str(value)
        elif item.name == "state":
            data[item.name] = value.value
        else:
            data[item.name] = value
    return data


def snapshot_from_json(data: dict[str, Any] | None) -> MovementSnapshot:
    """Rebuild a snapshot; unknown keys are ignored and missing ones default."""
    if not data:
        return MovementSnapshot()
    values: dict[str, Any] = {}
    for item in fields(MovementSnapshot):
        if item.name not in data:
            continue
        raw = data[item.name]
        if raw is None:
            values[item.name] = None
        elif item.name in _DATETIME_FIELDS:
            values[item.name] = datetime.fromisoformat(raw)
        elif item.name in _POINT_FIELDS:
            values[item.name] = (float(raw[0]), float(raw[1]))
        elif item.name == "last_event_id":
            values[item.name] = UUID(raw)
        elif item.name == "state":
            values[item.name] = MovementState(raw)
        else:
            values[item.name] = raw
    return MovementSnapshot(**values)


def entity_id(kind: str, vehicle_id: UUID, started_at: datetime) -> UUID:
    """Deterministic trip/stop id: a replay recreates the same rows."""
    return uuid5(ENTITY_NAMESPACE, f"{kind}:{vehicle_id}:{started_at.isoformat()}")


# ---------------------------------------------------------------------------
# routes
# ---------------------------------------------------------------------------
@dataclass(frozen=True, slots=True)
class ShipmentRoute:
    geometry: RouteGeometry
    kind: RouteKind
    revision_id: UUID | None
    planned_distance_m: float | None
    planned_duration_s: float | None


def coordinates(location: object) -> Point | None:
    if not isinstance(location, dict):
        return None
    latitude, longitude = location.get("latitude"), location.get("longitude")
    if isinstance(latitude, bool) or isinstance(longitude, bool):
        return None
    if not isinstance(latitude, int | float) or not isinstance(longitude, int | float):
        return None
    if not (-90 <= latitude <= 90 and -180 <= longitude <= 180):
        return None
    return float(latitude), float(longitude)


#: The shipment's active route revision, as a column of a query on ``shipments``
#: (at most one active route assignment per shipment: a partial unique index).
ACTIVE_ROUTE_REVISION = (
    select(ShipmentRouteAssignment.route_revision_id)
    .where(
        ShipmentRouteAssignment.shipment_id == Shipment.id,
        ShipmentRouteAssignment.ended_at.is_(None),
    )
    .correlate(Shipment)
    .scalar_subquery()
)


class RouteResolver:
    """Shipment -> route geometry. Revisions are immutable, so they cache forever.

    Only the immutable geometry of a revision is cached. *Which* revision a
    shipment follows is read from PostgreSQL for every evaluation, so a
    re-planned route takes effect with the next event.
    """

    def __init__(self) -> None:
        self._revisions: dict[UUID, ShipmentRoute] = {}

    async def for_shipment(self, session: AsyncSession, shipment: Shipment) -> ShipmentRoute | None:
        revision_id = (
            await session.execute(
                select(ShipmentRouteAssignment.route_revision_id).where(
                    ShipmentRouteAssignment.shipment_id == shipment.id,
                    ShipmentRouteAssignment.ended_at.is_(None),
                )
            )
        ).scalar_one_or_none()
        return await self.for_revision(session, shipment, revision_id)

    async def for_revision(
        self, session: AsyncSession, shipment: Shipment, revision_id: UUID | None
    ) -> ShipmentRoute | None:
        """The route of ``shipment`` given its active ``revision_id``, read by the caller."""
        if revision_id is not None:
            cached = self._revisions.get(revision_id)
            if cached is not None:
                return cached
            revision = await session.get(RouteRevision, revision_id)
            if revision is not None:
                try:
                    route = ShipmentRoute(
                        geometry=RouteGeometry.from_points(
                            [(point[0], point[1]) for point in revision.path()]
                        ),
                        kind=RouteKind.PLANNED,
                        revision_id=revision.id,
                        planned_distance_m=revision.distance_m,
                        planned_duration_s=float(revision.duration_s),
                    )
                except (GeometryError, ValueError, TypeError, IndexError, KeyError):
                    logger.warning("Route revision %s has unusable geometry", revision_id)
                else:
                    if len(self._revisions) >= ROUTE_CACHE_LIMIT:
                        self._revisions.clear()
                    self._revisions[revision_id] = route
                    return route
        return straight_line_route(shipment)


def straight_line_route(shipment: Shipment) -> ShipmentRoute | None:
    origin, destination = coordinates(shipment.origin), coordinates(shipment.destination)
    if origin is None or destination is None:
        return None
    try:
        geometry = RouteGeometry.from_points([origin, destination])
    except GeometryError:
        return None  # origin == destination: nothing to project onto
    return ShipmentRoute(geometry, RouteKind.STRAIGHT_LINE, None, None, None)


def delivery_window(shipment: Shipment) -> DeliveryWindow:
    return DeliveryWindow(
        earliest=shipment.earliest_delivery_at,
        expected=shipment.expected_delivery_at,
        latest=shipment.latest_delivery_at,
    )


# ---------------------------------------------------------------------------
# delay changes: events and alerts (shared with the sweep and delivery hook)
# ---------------------------------------------------------------------------
def _alert_severity(status: DelayStatus, *, at_risk_alerts: bool) -> AlertSeverity | None:
    if status is DelayStatus.SEVERELY_DELAYED:
        return AlertSeverity.CRITICAL
    if status is DelayStatus.DELAYED:
        return AlertSeverity.WARNING
    if status is DelayStatus.AT_RISK and at_risk_alerts:
        return AlertSeverity.WARNING
    return None


async def apply_delay_change(
    session: AsyncSession,
    intelligence: ShipmentIntelligence,
    assessment: DelayAssessment,
    *,
    eta: datetime | None,
    occurred_at: datetime,
    evaluated_at: datetime,
    correlation_id: str,
    config: IntelligenceConfig,
) -> int:
    """Store ``assessment``; on a status change record the event and alert.

    Alerts follow *changes* only: an operator who resolves a delay alert is not
    re-alerted until the status changes again, and a stable status never writes
    anything but the row itself (no event or alert storms). Returns the number
    of events written.
    """
    previous = intelligence.delay_status
    intelligence.delay_status = assessment.status
    intelligence.delay_seconds = assessment.delay_seconds
    intelligence.deadline_at = assessment.deadline
    intelligence.delay_evaluated_at = evaluated_at
    intelligence.delay_explanation = assessment.explanation()
    if assessment.status is previous:
        return 0

    INTELLIGENCE_DELAY_TRANSITIONS.labels(assessment.status.value).inc()
    shipment_id = intelligence.shipment_id
    vehicle_id = intelligence.vehicle_id
    written = 0
    event_type: ev.EventType | None = None
    if assessment.status in ev.DELAY_EVENT_BY_STATUS and _DELAY_RANK[assessment.status] > (
        _DELAY_RANK.get(previous, -1)
    ):
        event_type = ev.DELAY_EVENT_BY_STATUS[assessment.status]
    elif (
        previous in (DelayStatus.AT_RISK, DelayStatus.DELAYED, DelayStatus.SEVERELY_DELAYED)
        and assessment.status in _DELAY_RANK
        and _DELAY_RANK[assessment.status] < _DELAY_RANK[previous]
    ):
        event_type = ev.EventType.DELAY_RECOVERED
    if event_type is not None:
        written += await ev.record_event(
            session,
            event_type=event_type,
            dedupe_key=f"delay:{shipment_id}:{assessment.status.value}:{correlation_id}"[:200],
            occurred_at=occurred_at,
            payload=ev.DelayChanged(
                status=assessment.status,
                previous_status=previous,
                deadline=assessment.deadline,
                eta=eta,
                delay_seconds=assessment.delay_seconds,
                reasons=[str(reason.get("code")) for reason in assessment.reasons],
            ),
            vehicle_id=vehicle_id,
            shipment_id=shipment_id,
            correlation_id=correlation_id,
        )

    if assessment.status is DelayStatus.UNKNOWN:
        return written  # no evidence either way: leave any alert as it is
    alerts = AlertRepository(session)
    severity = _alert_severity(assessment.status, at_risk_alerts=config.at_risk_alerts)
    existing = await alerts.find_unresolved(type=AlertType.SHIPMENT_DELAY, shipment_id=shipment_id)
    details = {
        "status": assessment.status.value,
        "deadline": None if assessment.deadline is None else assessment.deadline.isoformat(),
        "eta": None if eta is None else eta.isoformat(),
        "delay_seconds": None
        if assessment.delay_seconds is None
        else round(assessment.delay_seconds),
        "reasons": list(assessment.reasons),
    }
    if severity is None:
        if existing is not None:
            note = (
                "the shipment was delivered"
                if assessment.status is DelayStatus.DELIVERED
                else f"the shipment recovered ({assessment.status.value})"
            )
            alerts.apply_transition(
                existing,
                AlertStatus.RESOLVED,
                actor="system",
                note=note,
                now=evaluated_at,
            )
            ALERTS_RESOLVED_BY_SYSTEM.labels(AlertType.SHIPMENT_DELAY.value).inc()
        return written
    if existing is not None:
        if _SEVERITY_RANK[severity] > _SEVERITY_RANK[existing.severity]:
            alerts.escalate(
                existing,
                severity,
                note=f"escalated: shipment is {assessment.status.value}",
                details=details,
            )
        return written
    if vehicle_id is None:
        logger.info("Shipment %s is %s but has no vehicle to alert on", shipment_id, assessment)
        return written
    created = await alerts.create_if_absent(
        NewAlert(
            type=AlertType.SHIPMENT_DELAY,
            severity=severity,
            vehicle_id=vehicle_id,
            shipment_id=shipment_id,
            event_id=None,
            dedupe_key=f"delay:{shipment_id}:{assessment.status.value}:{correlation_id}"[:200],
            title=_DELAY_TITLES[assessment.status],
            message=_delay_message(assessment, eta),
            occurred_at=occurred_at,
            details=details,
        )
    )
    if created is not None:
        ALERTS_CREATED.labels(AlertType.SHIPMENT_DELAY.value, severity.value).inc()
    return written


_DELAY_TITLES = {
    DelayStatus.AT_RISK: "Shipment at risk of missing its delivery window",
    DelayStatus.DELAYED: "Shipment delayed",
    DelayStatus.SEVERELY_DELAYED: "Shipment severely delayed",
}


def _delay_message(assessment: DelayAssessment, eta: datetime | None) -> str:
    deadline = "no deadline" if assessment.deadline is None else assessment.deadline.isoformat()
    estimate_text = "unknown" if eta is None else eta.isoformat()
    lateness = (
        ""
        if assessment.delay_seconds is None
        else f" ({assessment.delay_seconds / 60:+.0f} min against the deadline)"
    )
    return f"Deadline {deadline}; estimated arrival {estimate_text}{lateness}."


# ---------------------------------------------------------------------------
# the engine
# ---------------------------------------------------------------------------
class IntelligenceEngine:
    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        config: IntelligenceConfig,
        *,
        routes: RouteResolver | None = None,
        clock: Callable[[], float] = time.perf_counter,
    ) -> None:
        self._session_factory = session_factory
        self._config = config
        self._routes = routes or RouteResolver()
        self._clock = clock

    async def evaluate(self, event: GpsEvent) -> IntelligenceResult:
        if not self._config.enabled:
            return self._done(IntelligenceResult(IntelligenceOutcome.DISABLED))
        started = self._clock()
        async with self._session_factory() as session:
            result = await self._evaluate(session, event)
            await session.commit()
        INTELLIGENCE_DURATION.labels("event").observe(self._clock() - started)
        return self._done(result)

    @staticmethod
    def _done(result: IntelligenceResult) -> IntelligenceResult:
        INTELLIGENCE_EVALUATIONS.labels(result.outcome.value).inc()
        return result

    async def _evaluate(self, session: AsyncSession, event: GpsEvent) -> IntelligenceResult:
        movement = await _lock_movement(session, event.vehicle_id)
        if movement is None:
            return IntelligenceResult(IntelligenceOutcome.UNKNOWN_VEHICLE)
        if movement.last_recorded_at is not None and event.recorded_at <= movement.last_recorded_at:
            outcome = (
                IntelligenceOutcome.DUPLICATE
                if movement.last_event_id == event.event_id
                else IntelligenceOutcome.OUT_OF_ORDER
            )
            return IntelligenceResult(outcome)

        point: Point = (event.latitude, event.longitude)
        attributed = await self._attributed_shipment(session, event)
        shipment = None if attributed is None else attributed[0]
        route = (
            None
            if attributed is None
            else await self._routes.for_revision(session, attributed[0], attributed[1])
        )
        at_destination = (
            route is not None
            and haversine_meters(point, route.geometry.destination)
            <= self._config.movement.arrival_radius_m
        )
        before = snapshot_from_json(movement.snapshot)
        step = advance(
            before,
            Observation(
                event_id=event.event_id,
                recorded_at=event.recorded_at,
                point=point,
                speed_kmph=event.speed_kmph,
                at_destination=at_destination,
            ),
            self._config.movement,
        )
        # The row watermark advances for every processed event - including a
        # rejected one - so a redelivery is always recognised as such.
        movement.last_event_id = event.event_id
        movement.last_recorded_at = event.recorded_at
        movement.snapshot = snapshot_to_json(step.snapshot)
        if step.outcome is ObservationOutcome.IMPLAUSIBLE:
            return IntelligenceResult(IntelligenceOutcome.IMPLAUSIBLE)

        snapshot = step.snapshot
        movement.state = snapshot.state
        movement.state_since = snapshot.state_since
        movement.latitude, movement.longitude = point
        movement.speed_kmph = snapshot.speed_kmph
        correlation = str(event.event_id)
        written = 0
        for transition in step.transitions:
            written += await self._apply_transition(
                session, movement, transition, snapshot, shipment, correlation
            )

        if shipment is not None and route is not None:
            written += await self._update_shipment(
                session, event, shipment, route, snapshot, correlation
            )
        return IntelligenceResult(
            IntelligenceOutcome.APPLIED,
            shipment_id=None if shipment is None else shipment.id,
            transitions=tuple(item.kind for item in step.transitions),
            events_written=written,
        )

    async def _attributed_shipment(
        self, session: AsyncSession, event: GpsEvent
    ) -> tuple[Shipment, UUID | None] | None:
        """The in-transit shipment the event belongs to, with its active route revision.

        Each lookup reads the shipment, the assignment that attributes it and
        the shipment's active route revision in one statement. The rules are
        those of the module docstring: the assignment active at ``recorded_at``
        decides; only when there is none may a declared shipment be accepted,
        and only if its current assignment is this vehicle (at most one
        active assignment per shipment: a partial unique index).
        """
        at = event.recorded_at
        row = (
            await session.execute(
                select(Shipment, ACTIVE_ROUTE_REVISION)
                .join(VehicleAssignment, VehicleAssignment.shipment_id == Shipment.id)
                .where(
                    VehicleAssignment.vehicle_id == event.vehicle_id,
                    VehicleAssignment.assigned_at <= at,
                    or_(VehicleAssignment.ended_at.is_(None), VehicleAssignment.ended_at > at),
                )
                .order_by(VehicleAssignment.assigned_at.desc())
                .limit(1)
            )
        ).one_or_none()
        if row is None and event.shipment_id is not None:
            row = (
                await session.execute(
                    select(Shipment, ACTIVE_ROUTE_REVISION)
                    .join(VehicleAssignment, VehicleAssignment.shipment_id == Shipment.id)
                    .where(
                        VehicleAssignment.shipment_id == event.shipment_id,
                        VehicleAssignment.ended_at.is_(None),
                        VehicleAssignment.vehicle_id == event.vehicle_id,
                    )
                )
            ).one_or_none()
        if row is None:
            return None
        shipment, revision_id = row
        if shipment.status is not ShipmentStatus.IN_TRANSIT:
            return None
        return shipment, revision_id

    # -- trips and stops ---------------------------------------------------
    async def _apply_transition(
        self,
        session: AsyncSession,
        movement: VehicleMovement,
        transition: Transition,
        snapshot: MovementSnapshot,
        shipment: Shipment | None,
        correlation: str,
    ) -> int:
        vehicle_id = movement.vehicle_id
        shipment_id = None if shipment is None else shipment.id
        position = ev.Position(latitude=transition.point[0], longitude=transition.point[1])
        kind = transition.kind

        if kind is TransitionKind.TRIP_STARTED:
            trip_id = entity_id("trip", vehicle_id, transition.at)
            # A trip left open by an earlier, lost snapshot is closed first so
            # the one-active-trip invariant holds.
            await session.execute(
                update(VehicleTrip)
                .where(
                    VehicleTrip.vehicle_id == vehicle_id,
                    VehicleTrip.status == TripStatus.ACTIVE,
                    VehicleTrip.id != trip_id,
                )
                .values(
                    status=TripStatus.COMPLETED,
                    ended_at=transition.at,
                    end_reason="superseded",
                )
            )
            await session.execute(
                pg_insert(VehicleTrip)
                .values(
                    id=trip_id,
                    vehicle_id=vehicle_id,
                    shipment_id=shipment_id,
                    status=TripStatus.ACTIVE,
                    started_at=transition.at,
                    start_latitude=transition.point[0],
                    start_longitude=transition.point[1],
                    distance_m=0.0,
                )
                .on_conflict_do_nothing(index_elements=["id"])
            )
            movement.current_trip_id = trip_id
            return int(
                await ev.record_event(
                    session,
                    event_type=ev.EventType.TRIP_STARTED,
                    dedupe_key=f"trip_started:{trip_id}",
                    occurred_at=transition.at,
                    payload=ev.TripStarted(
                        trip_id=trip_id, started_at=transition.at, position=position
                    ),
                    vehicle_id=vehicle_id,
                    shipment_id=shipment_id,
                    correlation_id=correlation,
                )
            )

        if kind is TransitionKind.TRIP_COMPLETED:
            trip = await _active(session, VehicleTrip, vehicle_id)
            if trip is None:
                return 0
            ended_at = max(transition.at, trip.started_at)
            trip.status = TripStatus.COMPLETED
            trip.ended_at = ended_at
            trip.end_latitude, trip.end_longitude = transition.point
            trip.end_reason = str(transition.details.get("reason", "unknown"))
            trip.distance_m = float(transition.details.get("distance_m", 0.0))
            movement.current_trip_id = None
            return int(
                await ev.record_event(
                    session,
                    event_type=ev.EventType.TRIP_COMPLETED,
                    dedupe_key=f"trip_completed:{trip.id}",
                    occurred_at=ended_at,
                    payload=ev.TripCompleted(
                        trip_id=trip.id,
                        started_at=trip.started_at,
                        ended_at=ended_at,
                        reason=trip.end_reason,
                        distance_meters=trip.distance_m,
                        position=position,
                    ),
                    vehicle_id=vehicle_id,
                    shipment_id=trip.shipment_id,
                    correlation_id=correlation,
                )
            )

        if kind is TransitionKind.STOP_STARTED:
            stop_id = entity_id("stop", vehicle_id, transition.at)
            await session.execute(
                update(VehicleStop)
                .where(
                    VehicleStop.vehicle_id == vehicle_id,
                    VehicleStop.status == StopStatus.ACTIVE,
                    VehicleStop.id != stop_id,
                )
                .values(status=StopStatus.COMPLETED, ended_at=transition.at)
            )
            gap_inferred = bool(transition.details.get("gap_inferred", False))
            await session.execute(
                pg_insert(VehicleStop)
                .values(
                    id=stop_id,
                    vehicle_id=vehicle_id,
                    trip_id=movement.current_trip_id,
                    shipment_id=shipment_id,
                    status=StopStatus.ACTIVE,
                    started_at=transition.at,
                    latitude=transition.point[0],
                    longitude=transition.point[1],
                    gap_inferred=gap_inferred,
                )
                .on_conflict_do_nothing(index_elements=["id"])
            )
            movement.current_stop_id = stop_id
            return int(
                await ev.record_event(
                    session,
                    event_type=ev.EventType.STOP_STARTED,
                    dedupe_key=f"stop_started:{stop_id}",
                    occurred_at=transition.at,
                    payload=ev.StopStarted(
                        stop_id=stop_id,
                        trip_id=movement.current_trip_id,
                        started_at=transition.at,
                        position=position,
                        gap_inferred=gap_inferred,
                    ),
                    vehicle_id=vehicle_id,
                    shipment_id=shipment_id,
                    correlation_id=correlation,
                )
            )

        stop = await _active(session, VehicleStop, vehicle_id)
        if stop is None:
            return 0

        if kind is TransitionKind.PROLONGED_STOP:
            stopped = float(transition.details.get("duration_seconds", 0.0))
            threshold = float(transition.details.get("threshold_seconds", 0.0))
            stop.prolonged = True
            stop.prolonged_at = transition.at
            written = await ev.record_event(
                session,
                event_type=ev.EventType.PROLONGED_STOP,
                dedupe_key=f"prolonged_stop:{stop.id}",
                occurred_at=transition.at,
                payload=ev.ProlongedStop(
                    stop_id=stop.id,
                    started_at=stop.started_at,
                    stopped_seconds=stopped,
                    threshold_seconds=threshold,
                    position=position,
                ),
                vehicle_id=vehicle_id,
                shipment_id=stop.shipment_id,
                correlation_id=correlation,
            )
            created = await AlertRepository(session).create_if_absent(
                NewAlert(
                    type=AlertType.PROLONGED_STOP,
                    severity=AlertSeverity.WARNING,
                    vehicle_id=vehicle_id,
                    shipment_id=stop.shipment_id,
                    event_id=None,
                    dedupe_key=f"prolonged_stop:{stop.id}",
                    title="Vehicle stopped for an unusually long time",
                    message=(
                        f"Vehicle {vehicle_id} has been stopped for {stopped / 60:.0f} min "
                        f"(limit {threshold / 60:.0f} min) away from its destination."
                    ),
                    occurred_at=transition.at,
                    details={
                        "stop_id": str(stop.id),
                        "stop_started_at": stop.started_at.isoformat(),
                        "stopped_seconds": stopped,
                        "threshold_seconds": threshold,
                        "latitude": transition.point[0],
                        "longitude": transition.point[1],
                        "gap_inferred": stop.gap_inferred,
                    },
                )
            )
            if created is not None:
                ALERTS_CREATED.labels(
                    AlertType.PROLONGED_STOP.value, AlertSeverity.WARNING.value
                ).inc()
            return int(written)

        if kind is TransitionKind.STOP_COMPLETED:
            ended_at = max(transition.at, stop.started_at)
            stop.status = StopStatus.COMPLETED
            stop.ended_at = ended_at
            movement.current_stop_id = None
            resolved = await AlertRepository(session).resolve_unresolved(
                type=AlertType.PROLONGED_STOP,
                vehicle_id=vehicle_id,
                shipment_id=None,
                note="the vehicle is moving again",
                now=ended_at,
            )
            if resolved:
                ALERTS_RESOLVED_BY_SYSTEM.labels(AlertType.PROLONGED_STOP.value).inc(len(resolved))
            return int(
                await ev.record_event(
                    session,
                    event_type=ev.EventType.STOP_COMPLETED,
                    dedupe_key=f"stop_completed:{stop.id}",
                    occurred_at=ended_at,
                    payload=ev.StopCompleted(
                        stop_id=stop.id,
                        started_at=stop.started_at,
                        ended_at=ended_at,
                        duration_seconds=(ended_at - stop.started_at).total_seconds(),
                        position=position,
                    ),
                    vehicle_id=vehicle_id,
                    shipment_id=stop.shipment_id,
                    correlation_id=correlation,
                )
            )
        return 0

    # -- shipment ----------------------------------------------------------
    async def _update_shipment(
        self,
        session: AsyncSession,
        event: GpsEvent,
        shipment: Shipment,
        route: ShipmentRoute,
        snapshot: MovementSnapshot,
        correlation: str,
    ) -> int:
        intelligence = await lock_intelligence(session, shipment.id)
        assert intelligence is not None  # waited for the lock
        if (
            intelligence.last_recorded_at is not None
            and event.recorded_at <= intelligence.last_recorded_at
        ):
            return 0  # a newer fix (e.g. from a previous vehicle) was applied already

        same_plan = (
            intelligence.vehicle_id == event.vehicle_id
            and intelligence.route_revision_id == route.revision_id
            and intelligence.route_kind == route.kind.value
        )
        hint = intelligence.along_m if same_plan else None
        projection = route.geometry.project((event.latitude, event.longitude), hint_along_m=hint)

        intelligence.vehicle_id = event.vehicle_id
        intelligence.route_revision_id = route.revision_id
        intelligence.route_kind = route.kind.value
        intelligence.last_event_id = event.event_id
        intelligence.last_recorded_at = event.recorded_at
        intelligence.latitude, intelligence.longitude = event.latitude, event.longitude
        intelligence.along_m = projection.along_m
        intelligence.remaining_m = projection.remaining_m
        intelligence.progress = min(1.0, max(0.0, projection.progress))
        intelligence.off_route_m = projection.distance_m

        result = estimate(
            EtaInputs(
                as_of=event.recorded_at,
                position_at=event.recorded_at,
                remaining_m=projection.remaining_m,
                route_kind=route.kind,
                planned_distance_m=route.planned_distance_m,
                planned_duration_s=route.planned_duration_s,
                observed_speed_kmph=snapshot.speed_kmph,
                speed_samples=snapshot.speed_samples,
                movement_state=snapshot.state,
                stopped_since=snapshot.rest_since
                if snapshot.state is MovementState.STOPPED
                else None,
                transit_started_at=snapshot.trip_started_at,
            ),
            self._config.eta,
        )
        written = await store_eta(
            session,
            intelligence,
            result,
            occurred_at=event.recorded_at,
            correlation_id=correlation,
            config=self._config,
        )
        assessment = classify(
            as_of=event.recorded_at,
            window=delivery_window(shipment),
            eta=intelligence.eta_at,
            confidence=result.confidence,
            delivered_at=shipment.delivered_at,
            previous=intelligence.delay_status,
            config=self._config.delay,
        )
        written += await apply_delay_change(
            session,
            intelligence,
            assessment,
            eta=intelligence.eta_at,
            occurred_at=event.recorded_at,
            evaluated_at=event.recorded_at,
            correlation_id=correlation,
            config=self._config,
        )
        return written


async def store_eta(
    session: AsyncSession,
    intelligence: ShipmentIntelligence,
    result: EtaResult,
    *,
    occurred_at: datetime,
    correlation_id: str,
    config: IntelligenceConfig,
) -> int:
    """Store a fresh ETA (smoothed) and emit ``shipment.eta.updated`` on a real change."""
    eta = stabilise(intelligence.eta_at, result.eta, config.eta)
    intelligence.eta_at = eta
    intelligence.eta_computed_at = result.computed_at
    intelligence.eta_confidence = result.confidence
    intelligence.eta_basis = result.basis
    intelligence.eta_explanation = result.explanation()
    published = intelligence.published_eta_at
    if not is_significant_change(published, eta, config.eta):
        return 0
    intelligence.published_eta_at = eta
    change = None if published is None or eta is None else (eta - published).total_seconds()
    return int(
        await ev.record_event(
            session,
            event_type=ev.EventType.ETA_UPDATED,
            dedupe_key=f"eta:{intelligence.shipment_id}:{correlation_id}"[:200],
            occurred_at=occurred_at,
            payload=ev.EtaUpdated(
                eta=eta,
                previous_eta=published,
                confidence=result.confidence,
                basis=result.basis,
                remaining_meters=None if result.remaining_m is None else round(result.remaining_m),
                change_seconds=change,
                factors=[factor.as_dict() for factor in result.factors],
            ),
            vehicle_id=intelligence.vehicle_id,
            shipment_id=intelligence.shipment_id,
            correlation_id=correlation_id,
        )
    )


# ---------------------------------------------------------------------------
# row helpers
# ---------------------------------------------------------------------------
async def _lock_movement(session: AsyncSession, vehicle_id: UUID) -> VehicleMovement | None:
    """Lock the vehicle's movement row, creating it first (only for a known vehicle).

    The row exists from a vehicle's first event on, so the locking read comes
    first and the insert runs only when it finds nothing. Two transactions that
    both miss both insert with ``ON CONFLICT DO NOTHING`` (the second waits for
    the first) and then both lock the one row, as before.
    """
    statement = (
        select(VehicleMovement)
        .where(VehicleMovement.vehicle_id == vehicle_id)
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    movement = (await session.execute(statement)).scalar_one_or_none()
    if movement is not None:
        return movement
    await session.execute(
        pg_insert(VehicleMovement)
        .from_select(["vehicle_id"], select(Vehicle.id).where(Vehicle.id == vehicle_id))
        .on_conflict_do_nothing(index_elements=["vehicle_id"])
    )
    return (await session.execute(statement)).scalar_one_or_none()


async def lock_intelligence(
    session: AsyncSession, shipment_id: UUID, *, skip_locked: bool = False
) -> ShipmentIntelligence | None:
    """Create (if absent) and lock a shipment's intelligence row.

    Returns ``None`` only with ``skip_locked`` when another transaction holds it.
    Without ``skip_locked`` an existing row is locked by one read and the insert
    runs only when it is missing. With ``skip_locked`` an empty read cannot tell
    "missing" from "locked", so the insert always runs first.
    """
    statement = (
        select(ShipmentIntelligence)
        .where(ShipmentIntelligence.shipment_id == shipment_id)
        .with_for_update(skip_locked=skip_locked)
        .execution_options(populate_existing=True)
    )
    if not skip_locked:
        intelligence = (await session.execute(statement)).scalar_one_or_none()
        if intelligence is not None:
            return intelligence
    await session.execute(
        pg_insert(ShipmentIntelligence)
        .values(shipment_id=shipment_id)
        .on_conflict_do_nothing(index_elements=["shipment_id"])
    )
    return (await session.execute(statement)).scalar_one_or_none()


async def _active[T: (VehicleTrip, VehicleStop)](
    session: AsyncSession, model: type[T], vehicle_id: UUID
) -> T | None:
    status = TripStatus.ACTIVE if model is VehicleTrip else StopStatus.ACTIVE
    statement = select(model).where(and_(model.vehicle_id == vehicle_id, model.status == status))
    return (await session.execute(statement.with_for_update())).scalar_one_or_none()


__all__ = [
    "IntelligenceEngine",
    "IntelligenceOutcome",
    "IntelligenceResult",
    "RouteResolver",
    "ShipmentRoute",
    "apply_delay_change",
    "delivery_window",
    "entity_id",
    "lock_intelligence",
    "snapshot_from_json",
    "snapshot_to_json",
    "store_eta",
    "straight_line_route",
]
