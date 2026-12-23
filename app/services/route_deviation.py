"""Route deviation detection.

Baseline
--------
The expected route of a shipment is its assigned route plan (the polyline of
the active ``shipment_route_assignments`` revision, see
:mod:`app.services.intelligence.route_geometry`) or, without one, the
great-circle segment from its origin to its destination. A position's
*deviation* is its shortest distance to that path. Both are deterministic and
need no routing service. Because a revision is immutable, a re-planned route
(new revision) is a new baseline: alerts raised against the old path resolve as
soon as a position is within the clear distance of the new one.

Evidence
--------
Each deviation alert carries the deviation, threshold, position, route kind
and revision; raising it records a ``vehicle.route_deviation`` intelligence
event and resolving it (back on route) a ``vehicle.route_rejoined`` event, in
the same transaction as the alert change.

Rules
-----
- Only events carrying a ``shipment_id`` of an ``in_transit`` shipment with a
  valid origin and destination are evaluated.
- An observation is *off route* above ``threshold`` meters and *back on route*
  at or below ``threshold * clear_ratio``; between the two nothing changes
  (hysteresis).
- An alert is raised when the current observation and the previous
  ``min_consecutive_events - 1`` persisted observations of the same vehicle and
  shipment are all off route, and the event is the newest the vehicle has
  reported (a late event describes a past deviation and is ignored).
- At most one unresolved deviation alert exists per vehicle and shipment. It is
  resolved automatically when the vehicle is back on route or the shipment is
  no longer in transit. If an operator resolves it while the vehicle is still
  off route, the next off-route event raises a fresh alert (re-trigger).
- Alerts are keyed by the triggering event, so reprocessing an event never
  duplicates an alert.

Because the previous observations come from PostgreSQL, a worker restart or a
redelivery reaches the same decision; with ``min_consecutive_events=1`` the
decision depends on the event alone.
"""

import asyncio
import logging
import time
from collections.abc import Callable
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any
from uuid import UUID

from sqlalchemy import and_, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.models.enums import AlertSeverity, AlertType, ShipmentStatus
from app.models.shipment import Shipment
from app.models.vehicle import Vehicle
from app.observability.metrics import ALERTS_CREATED, ALERTS_RESOLVED_BY_SYSTEM
from app.repositories.alert import AlertRepository, NewAlert
from app.repositories.gps_telemetry import GpsTelemetryRepository
from app.schemas.gps import GpsEvent
from app.services.geometry import Point, distance_to_segment_meters
from app.services.intelligence import events as ev
from app.services.intelligence.route_geometry import RouteGeometry

logger = logging.getLogger(__name__)

CRITICAL_MULTIPLIER = 2.0


@dataclass(frozen=True, slots=True)
class RouteDeviationConfig:
    enabled: bool = True
    threshold_meters: float = 2000.0
    min_consecutive_events: int = 3
    clear_ratio: float = 0.8

    def __post_init__(self) -> None:
        if self.threshold_meters <= 0:
            raise ValueError("threshold_meters must be positive")
        if self.min_consecutive_events < 1:
            raise ValueError("min_consecutive_events must be at least 1")
        if not 0 < self.clear_ratio <= 1:
            raise ValueError("clear_ratio must be in (0, 1]")


@dataclass(frozen=True, slots=True)
class RouteBaseline:
    """The expected corridor of one shipment."""

    origin: Point
    destination: Point
    in_transit: bool
    #: The planned route's polyline; ``None`` means the straight segment.
    path: RouteGeometry | None = None
    route_revision_id: UUID | None = None

    @property
    def route_kind(self) -> str:
        return "planned_route" if self.path is not None else "straight_line"

    def deviation_meters(self, point: Point) -> float:
        if self.path is not None:
            return self.path.project(point).distance_m
        return distance_to_segment_meters(point, self.origin, self.destination)


def baseline_from_shipment(shipment: Shipment) -> RouteBaseline | None:
    """Build the baseline, or ``None`` when origin/destination are not usable."""
    origin = _coordinates(shipment.origin)
    destination = _coordinates(shipment.destination)
    if origin is None or destination is None:
        return None
    return RouteBaseline(origin, destination, shipment.status is ShipmentStatus.IN_TRANSIT)


def _coordinates(location: dict[str, Any] | None) -> Point | None:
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


async def _with_planned_route(
    session: AsyncSession, shipment: Shipment, baseline: RouteBaseline
) -> RouteBaseline:
    # Imported here: the engine module imports this package's siblings.
    from app.services.intelligence.engine import RouteResolver

    route = await RouteResolver().for_shipment(session, shipment)
    if route is None or route.revision_id is None:
        return baseline
    return replace(baseline, path=route.geometry, route_revision_id=route.revision_id)


class DeviationOutcome(StrEnum):
    SKIPPED = "skipped"  # disabled, no shipment, not in transit, no usable baseline
    NEUTRAL = "neutral"  # between the clear and alert thresholds
    ON_ROUTE = "on_route"
    PENDING = "pending"  # off route, but not (yet) enough consecutive observations
    STALE = "stale"  # off route, but a newer observation exists
    ALERT = "alert"  # off route and an alert was raised or already existed


@dataclass(frozen=True, slots=True)
class DeviationResult:
    outcome: DeviationOutcome
    deviation_meters: float | None = None
    alert_created: bool = False
    resolved: int = 0


class _BaselineCache:
    """Baselines per vehicle and shipment; ``None`` unless one organization owns both."""

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        *,
        ttl_seconds: float,
        clock: Callable[[], float],
    ) -> None:
        self._session_factory = session_factory
        self._ttl = ttl_seconds
        self._clock = clock
        self._entries: dict[tuple[UUID, UUID], tuple[float, RouteBaseline | None]] = {}
        self._lock = asyncio.Lock()

    async def get(self, vehicle_id: UUID, shipment_id: UUID) -> RouteBaseline | None:
        key = (vehicle_id, shipment_id)
        entry = self._entries.get(key)
        if entry is not None and self._clock() - entry[0] < self._ttl:
            return entry[1]
        async with self._lock:
            entry = self._entries.get(key)
            if entry is not None and self._clock() - entry[0] < self._ttl:
                return entry[1]
            async with self._session_factory() as session:
                shipment = await session.scalar(
                    select(Shipment)
                    .join(
                        Vehicle,
                        and_(
                            Vehicle.id == vehicle_id,
                            Vehicle.organization_id == Shipment.organization_id,
                        ),
                    )
                    .where(Shipment.id == shipment_id)
                )
                baseline = None if shipment is None else baseline_from_shipment(shipment)
                if shipment is not None and baseline is not None:
                    baseline = await _with_planned_route(session, shipment, baseline)
            if len(self._entries) > 10_000:  # bounded: drop everything rather than grow forever
                self._entries.clear()
            self._entries[key] = (self._clock(), baseline)
            return baseline


class RouteDeviationEvaluator:
    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        config: RouteDeviationConfig,
        *,
        cache_ttl_seconds: float = 5.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._session_factory = session_factory
        self._config = config
        self._baselines = _BaselineCache(
            session_factory, ttl_seconds=cache_ttl_seconds, clock=clock
        )

    async def evaluate(self, event: GpsEvent) -> DeviationResult:
        if not self._config.enabled or event.shipment_id is None:
            return DeviationResult(DeviationOutcome.SKIPPED)
        baseline = await self._baselines.get(event.vehicle_id, event.shipment_id)
        if baseline is None:
            return DeviationResult(DeviationOutcome.SKIPPED)

        now = datetime.now(UTC)
        if not baseline.in_transit:
            return await self._resolve(
                event,
                note="the shipment is no longer in transit",
                now=now,
                outcome=DeviationOutcome.SKIPPED,
                deviation=None,
            )

        point: Point = (event.latitude, event.longitude)
        deviation = baseline.deviation_meters(point)
        threshold = self._config.threshold_meters
        if deviation <= threshold * self._config.clear_ratio:
            return await self._resolve(
                event,
                note="the vehicle is back on its route",
                now=now,
                outcome=DeviationOutcome.ON_ROUTE,
                deviation=deviation,
                baseline=baseline,
            )
        if deviation <= threshold:
            return DeviationResult(DeviationOutcome.NEUTRAL, deviation)
        return await self._raise(event, baseline, deviation)

    async def _resolve(
        self,
        event: GpsEvent,
        *,
        note: str,
        now: datetime,
        outcome: DeviationOutcome,
        deviation: float | None,
        baseline: RouteBaseline | None = None,
    ) -> DeviationResult:
        assert event.shipment_id is not None
        async with self._session_factory() as session:
            resolved = await AlertRepository(session).resolve_unresolved(
                type=AlertType.ROUTE_DEVIATION,
                vehicle_id=event.vehicle_id,
                shipment_id=event.shipment_id,
                note=note,
                now=now,
                # A late "on route" observation must not close a newer alert.
                occurred_before=event.recorded_at,
            )
            if resolved and baseline is not None and deviation is not None:
                await ev.record_event(
                    session,
                    event_type=ev.EventType.ROUTE_REJOINED,
                    dedupe_key=f"rejoin:{event.vehicle_id}:{event.shipment_id}:{event.event_id}",
                    occurred_at=event.recorded_at,
                    payload=ev.RouteRejoined(
                        route_revision_id=baseline.route_revision_id,
                        route_kind=baseline.route_kind,
                        deviation_meters=round(deviation, 1),
                        position=ev.Position(latitude=event.latitude, longitude=event.longitude),
                        resolved_alerts=len(resolved),
                    ),
                    vehicle_id=event.vehicle_id,
                    shipment_id=event.shipment_id,
                    correlation_id=str(event.event_id),
                )
            await session.commit()
        if resolved:
            ALERTS_RESOLVED_BY_SYSTEM.labels(AlertType.ROUTE_DEVIATION.value).inc(len(resolved))
        return DeviationResult(outcome, deviation, resolved=len(resolved))

    async def _raise(
        self, event: GpsEvent, baseline: RouteBaseline, deviation: float
    ) -> DeviationResult:
        assert event.shipment_id is not None
        needed = self._config.min_consecutive_events
        threshold = self._config.threshold_meters
        async with self._session_factory() as session:
            telemetry = GpsTelemetryRepository(session)
            if await telemetry.has_newer(event.vehicle_id, after=event.recorded_at):
                return DeviationResult(DeviationOutcome.STALE, deviation)
            if needed > 1:
                previous = await telemetry.previous_positions(
                    event.vehicle_id,
                    event.shipment_id,
                    before=event.recorded_at,
                    limit=needed - 1,
                )
                if len(previous) < needed - 1 or any(
                    baseline.deviation_meters(position) <= threshold for position in previous
                ):
                    return DeviationResult(DeviationOutcome.PENDING, deviation)

            severity = (
                AlertSeverity.CRITICAL
                if deviation > threshold * CRITICAL_MULTIPLIER
                else AlertSeverity.WARNING
            )
            created = await AlertRepository(session).create_if_absent(
                NewAlert(
                    type=AlertType.ROUTE_DEVIATION,
                    severity=severity,
                    vehicle_id=event.vehicle_id,
                    shipment_id=event.shipment_id,
                    event_id=event.event_id,
                    dedupe_key=(
                        f"deviation:{event.vehicle_id}:{event.shipment_id}:{event.event_id}"
                    ),
                    title="Vehicle deviated from its route",
                    message=(
                        f"Vehicle {event.vehicle_id} is {deviation:.0f} m from the route of "
                        f"shipment {event.shipment_id} (limit {threshold:.0f} m)."
                    ),
                    occurred_at=event.recorded_at,
                    details={
                        "deviation_meters": round(deviation, 1),
                        "threshold_meters": threshold,
                        "consecutive_events": needed,
                        "latitude": event.latitude,
                        "longitude": event.longitude,
                        "origin": list(baseline.origin),
                        "destination": list(baseline.destination),
                        "route_kind": baseline.route_kind,
                        "route_revision_id": None
                        if baseline.route_revision_id is None
                        else str(baseline.route_revision_id),
                    },
                )
            )
            if created is not None:
                await ev.record_event(
                    session,
                    event_type=ev.EventType.ROUTE_DEVIATION,
                    dedupe_key=f"deviation:{event.vehicle_id}:{event.shipment_id}:{event.event_id}",
                    occurred_at=event.recorded_at,
                    payload=ev.RouteDeviation(
                        route_revision_id=baseline.route_revision_id,
                        route_kind=baseline.route_kind,
                        deviation_meters=round(deviation, 1),
                        threshold_meters=threshold,
                        position=ev.Position(latitude=event.latitude, longitude=event.longitude),
                        alert_id=created,
                    ),
                    vehicle_id=event.vehicle_id,
                    shipment_id=event.shipment_id,
                    correlation_id=str(event.event_id),
                )
            await session.commit()
        if created is not None:
            ALERTS_CREATED.labels(AlertType.ROUTE_DEVIATION.value, severity.value).inc()
        return DeviationResult(DeviationOutcome.ALERT, deviation, alert_created=created is not None)
