"""Evaluate GPS events against geofences and raise enter/exit alerts.

This runs in the evaluation worker (its own Kafka consumer group), never in the
ingestion API, so geofence cost cannot slow event acceptance.

For one event the evaluator, inside a single PostgreSQL transaction:

1. decides for every applicable active geofence whether the point is inside
   (pure geometry, bounding-box pre-filter for polygons);
2. locks the vehicle's state rows (``SELECT ... FOR UPDATE``, ordered by id, so
   concurrent evaluations of the same vehicle serialise instead of
   deadlocking);
3. feeds each observation to the pure state machine
   (:mod:`app.services.geofence_state`);
4. persists the new state, any resulting alert and the event in the event log
   together, so a crash can never leave a transition recorded without its alert
   or the reverse. The notification worker announces the event if the geofence
   asks for that.

Reprocessing an event (Kafka redelivery, worker restart) is harmless: the state
machine skips an observation that is not newer than the stored one, and the
alert's ``dedupe_key`` contains the confirming event id.

Geofence *definitions* are cached for a few seconds (``geofence_cache_ttl_seconds``)
so the hot path does not query them per event; whether a geofence is still
active is always re-checked against PostgreSQL inside the transaction.
"""

import asyncio
import logging
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta
from uuid import UUID

from sqlalchemy import DateTime, String, Uuid, literal, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.models.enums import AlertSeverity, AlertType, GeofenceShape, ZoneState
from app.models.geofence import Geofence, GeofenceVehicleState
from app.models.shipment import Shipment
from app.models.vehicle import Vehicle
from app.observability.metrics import (
    ALERTS_CREATED,
    GEOFENCE_EVALUATIONS,
    GEOFENCE_TRANSITIONS,
)
from app.repositories.alert import AlertRepository, NewAlert
from app.repositories.geofence import GeofenceRepository
from app.schemas.gps import GpsEvent
from app.services.event_time import configured_policy, utc_now
from app.services.geofence_state import (
    EPOCH,
    NIL_EVENT_ID,
    Advance,
    SkipReason,
    ZoneSnapshot,
    advance,
    heal_future_snapshot,
)
from app.services.geometry import (
    Point,
    in_bounding_box,
    point_in_circle,
    point_in_polygon,
)
from app.services.intelligence.events import (
    EventType,
    GeofenceCrossed,
    Position,
    record_event,
)

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class GeofenceDefinition:
    """Immutable copy of the parts of a geofence the evaluator needs."""

    id: UUID
    organization_id: UUID
    name: str
    shape: GeofenceShape
    vehicle_id: UUID | None
    dwell_seconds: int
    notify_on_enter: bool
    notify_on_exit: bool
    center: Point | None
    radius_meters: float | None
    vertices: tuple[Point, ...]
    bounding_box: tuple[float, float, float, float]

    @classmethod
    def from_model(cls, geofence: Geofence) -> "GeofenceDefinition":
        center = (
            (geofence.center_latitude, geofence.center_longitude)
            if geofence.center_latitude is not None and geofence.center_longitude is not None
            else None
        )
        return cls(
            id=geofence.id,
            organization_id=geofence.organization_id,
            name=geofence.name,
            shape=geofence.shape,
            vehicle_id=geofence.vehicle_id,
            dwell_seconds=geofence.dwell_seconds,
            notify_on_enter=geofence.notify_on_enter,
            notify_on_exit=geofence.notify_on_exit,
            center=center,
            radius_meters=geofence.radius_meters,
            vertices=tuple((lat, lon) for lat, lon in (geofence.vertices or [])),
            bounding_box=(
                geofence.min_latitude,
                geofence.max_latitude,
                geofence.min_longitude,
                geofence.max_longitude,
            ),
        )

    def applies_to(self, vehicle_id: UUID) -> bool:
        """Whether it concerns the vehicle, provided the organization matches too."""
        return self.vehicle_id is None or self.vehicle_id == vehicle_id

    def contains(self, point: Point) -> bool:
        if not in_bounding_box(point, self.bounding_box):
            return False
        if self.shape is GeofenceShape.CIRCLE:
            assert self.center is not None and self.radius_meters is not None
            return point_in_circle(point, self.center, self.radius_meters)
        return point_in_polygon(point, self.vertices)


class GeofenceCache:
    """Short-lived cache of every active geofence definition."""

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        *,
        ttl_seconds: float,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._session_factory = session_factory
        self._ttl = ttl_seconds
        self._clock = clock
        self._definitions: list[GeofenceDefinition] = []
        self._loaded_at: float | None = None
        self._lock = asyncio.Lock()

    def invalidate(self) -> None:
        self._loaded_at = None

    async def for_vehicle(self, vehicle_id: UUID) -> list[GeofenceDefinition]:
        await self._refresh()
        return [definition for definition in self._definitions if definition.applies_to(vehicle_id)]

    async def _refresh(self) -> None:
        if self._loaded_at is not None and self._clock() - self._loaded_at < self._ttl:
            return
        async with self._lock:
            if self._loaded_at is not None and self._clock() - self._loaded_at < self._ttl:
                return
            async with self._session_factory() as session:
                geofences = await GeofenceRepository(session).list_active()
                self._definitions = [GeofenceDefinition.from_model(item) for item in geofences]
            self._loaded_at = self._clock()


@dataclass(slots=True)
class EvaluationResult:
    """What one evaluation did (for the consumer's statistics and for tests)."""

    evaluated: int = 0
    transitions: int = 0
    alerts_created: int = 0
    duplicates: int = 0
    out_of_order: int = 0
    unknown_vehicle: bool = False

    @property
    def advanced(self) -> bool:
        return self.evaluated > 0


_SEVERITY = {
    AlertType.GEOFENCE_ENTER: AlertSeverity.INFO,
    AlertType.GEOFENCE_EXIT: AlertSeverity.WARNING,
}


class GeofenceEvaluator:
    """Applies one GPS event to every geofence that concerns its vehicle."""

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        *,
        cache_ttl_seconds: float = 5.0,
        cache: GeofenceCache | None = None,
        max_future_skew_seconds: int | None = None,
        now: Callable[[], datetime] = utc_now,
    ) -> None:
        self._session_factory = session_factory
        self._cache = cache or GeofenceCache(session_factory, ttl_seconds=cache_ttl_seconds)
        self._max_future_skew = timedelta(
            seconds=configured_policy().max_future_skew_seconds
            if max_future_skew_seconds is None
            else max_future_skew_seconds
        )
        self._now = now

    @property
    def cache(self) -> GeofenceCache:
        return self._cache

    async def evaluate(self, event: GpsEvent) -> EvaluationResult:
        definitions = await self._cache.for_vehicle(event.vehicle_id)
        result = EvaluationResult()
        if not definitions:
            return result
        point: Point = (event.latitude, event.longitude)

        created_alert_types: list[tuple[AlertType, AlertSeverity]] = []
        async with self._session_factory() as session:
            vehicle = await session.get(Vehicle, event.vehicle_id)
            if vehicle is None:
                # Unknown vehicles are quarantined by the persistence worker; evaluating
                # them here would only fail on a foreign key.
                logger.warning("Geofence evaluation skipped: unknown vehicle %s", event.vehicle_id)
                result.unknown_vehicle = True
                return result

            # An organization-wide geofence concerns that organization's fleet only.
            by_id = {
                definition.id: definition
                for definition in definitions
                if definition.organization_id == vehicle.organization_id
            }
            if not by_id:
                return result
            states = await self._lock_states(session, event.vehicle_id, sorted(by_id))
            alerts = AlertRepository(session)
            shipment_id: UUID | None = None
            shipment_checked = False

            now = self._now()
            for state in states:
                definition = by_id[state.geofence_id]
                snapshot = ZoneSnapshot(
                    zone_state=state.zone_state,
                    pending_state=state.pending_state,
                    pending_since=state.pending_since,
                    last_recorded_at=state.last_recorded_at,
                    last_event_id=state.last_event_id,
                    state_changed_at=state.state_changed_at,
                )
                healed = heal_future_snapshot(
                    snapshot, now=now, max_future_skew=self._max_future_skew
                )
                if healed is not None:
                    # Legacy state poisoned by a future-dated event: recover
                    # instead of skipping every valid event as out of order.
                    GEOFENCE_EVALUATIONS.labels("healed").inc()
                    logger.warning(
                        "Repaired future-dated geofence state (geofence %s, vehicle %s)",
                        state.geofence_id,
                        event.vehicle_id,
                    )
                    snapshot = healed
                outcome = advance(
                    snapshot,
                    inside=definition.contains(point),
                    recorded_at=event.recorded_at,
                    event_id=event.event_id,
                    dwell_seconds=definition.dwell_seconds,
                )
                if outcome.skipped is not None:
                    if healed is not None:
                        self._store(state, Advance(healed))
                    self._count_skip(result, outcome.skipped)
                    continue
                result.evaluated += 1
                GEOFENCE_EVALUATIONS.labels("evaluated").inc()
                self._store(state, outcome)
                if outcome.transition is None:
                    continue

                if not shipment_checked:
                    shipment_checked = True
                    if event.shipment_id is not None:
                        shipment = await session.get(Shipment, event.shipment_id)
                        if (
                            shipment is not None
                            and shipment.organization_id == vehicle.organization_id
                        ):
                            shipment_id = shipment.id
                transition = outcome.transition
                result.transitions += 1
                entering = transition.alert_type is AlertType.GEOFENCE_ENTER
                dedupe_key = (
                    f"geofence:{definition.id}:{event.vehicle_id}:"
                    f"{'enter' if entering else 'exit'}:{event.event_id}"
                )
                created = await alerts.create_if_absent(
                    NewAlert(
                        type=transition.alert_type,
                        severity=_SEVERITY[transition.alert_type],
                        vehicle_id=event.vehicle_id,
                        shipment_id=shipment_id,
                        geofence_id=definition.id,
                        event_id=event.event_id,
                        dedupe_key=dedupe_key,
                        title=(
                            f"Vehicle {'entered' if entering else 'left'} geofence "
                            f"'{definition.name}'"
                        ),
                        message=(
                            f"Vehicle {event.vehicle_id} {'entered' if entering else 'left'} "
                            f"'{definition.name}' at {event.recorded_at.isoformat()}."
                        ),
                        occurred_at=event.recorded_at,
                        details={
                            "geofence_name": definition.name,
                            "latitude": event.latitude,
                            "longitude": event.longitude,
                            "first_seen_at": transition.first_seen_at.isoformat(),
                            "dwell_seconds": definition.dwell_seconds,
                        },
                    )
                )
                GEOFENCE_TRANSITIONS.labels("enter" if entering else "exit").inc()
                if created is not None:
                    await record_event(
                        session,
                        event_type=(
                            EventType.GEOFENCE_ENTERED if entering else EventType.GEOFENCE_LEFT
                        ),
                        dedupe_key=dedupe_key,
                        occurred_at=event.recorded_at,
                        payload=GeofenceCrossed(
                            geofence_id=definition.id,
                            geofence_name=definition.name,
                            position=Position(latitude=event.latitude, longitude=event.longitude),
                            alert_id=created,
                        ),
                        vehicle_id=event.vehicle_id,
                        shipment_id=shipment_id,
                        correlation_id=str(event.event_id),
                        notify=(
                            definition.notify_on_enter if entering else definition.notify_on_exit
                        ),
                    )
                    result.alerts_created += 1
                    created_alert_types.append(
                        (transition.alert_type, _SEVERITY[transition.alert_type])
                    )
            await session.commit()

        for alert_type, severity in created_alert_types:
            ALERTS_CREATED.labels(alert_type.value, severity.value).inc()
        return result

    @staticmethod
    def _count_skip(result: EvaluationResult, reason: SkipReason) -> None:
        if reason is SkipReason.DUPLICATE:
            result.duplicates += 1
            GEOFENCE_EVALUATIONS.labels("duplicate").inc()
        else:
            result.out_of_order += 1
            GEOFENCE_EVALUATIONS.labels("out_of_order").inc()

    @staticmethod
    def _store(state: GeofenceVehicleState, outcome: Advance) -> None:
        snapshot = outcome.snapshot
        state.zone_state = snapshot.zone_state
        state.pending_state = snapshot.pending_state
        state.pending_since = snapshot.pending_since
        state.last_recorded_at = snapshot.last_recorded_at
        state.last_event_id = snapshot.last_event_id
        state.state_changed_at = snapshot.state_changed_at

    @staticmethod
    async def _lock_states(
        session: AsyncSession, vehicle_id: UUID, geofence_ids: list[UUID]
    ) -> list[GeofenceVehicleState]:
        """Create missing baseline rows, then lock and return the vehicle's states.

        The ``INSERT ... SELECT`` only covers geofences that still exist and are
        active; the locking ``SELECT`` joins ``geofences`` again, so a geofence
        deactivated or deleted after the definitions were cached is skipped.
        """
        await session.execute(
            pg_insert(GeofenceVehicleState)
            .from_select(
                [
                    "geofence_id",
                    "vehicle_id",
                    "zone_state",
                    "last_event_id",
                    "last_recorded_at",
                ],
                select(
                    Geofence.id,
                    literal(vehicle_id, type_=Uuid()),
                    literal(ZoneState.OUTSIDE.value, type_=String()),
                    literal(NIL_EVENT_ID, type_=Uuid()),
                    literal(EPOCH, type_=DateTime(timezone=True)),
                ).where(Geofence.id.in_(geofence_ids), Geofence.is_active.is_(True)),
            )
            .on_conflict_do_nothing()
        )
        rows = await session.execute(
            select(GeofenceVehicleState)
            .join(Geofence, Geofence.id == GeofenceVehicleState.geofence_id)
            .where(
                GeofenceVehicleState.vehicle_id == vehicle_id,
                GeofenceVehicleState.geofence_id.in_(geofence_ids),
                Geofence.is_active.is_(True),
            )
            .order_by(GeofenceVehicleState.geofence_id)
            .with_for_update(of=GeofenceVehicleState)
        )
        return list(rows.scalars())
