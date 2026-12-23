"""Periodic re-evaluation of shipments whose vehicles have gone quiet.

Event-driven evaluation only runs when GPS arrives. A vehicle that stops
reporting would otherwise keep a confident ETA and an ``on_time`` status
forever, even after its deadline passed. Each alert-monitor cycle therefore
re-evaluates, *as of now*, every ``assigned`` / ``in_transit`` shipment that has
a deadline and

* no GPS-driven evaluation yet, or
* no GPS for longer than ``INTELLIGENCE_ETA_FRESH_SECONDS`` and no evaluation
  within the last monitor interval.

The ETA is recomputed from the last known position with the GPS age (which
lowers its confidence, and turns into "unknown" once stale); the delay status
follows, so a deadline that passes without news makes a shipment ``delayed``.

Each shipment is evaluated in its own transaction and locked with
``FOR UPDATE SKIP LOCKED``: a shipment the evaluation worker is updating right
now is simply skipped until the next cycle, and several monitors may sweep at
once. ``dry_run`` computes everything and rolls back.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from uuid import UUID

from sqlalchemy import and_, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.models.enums import DelayStatus, ShipmentStatus
from app.models.intelligence import ShipmentIntelligence, VehicleMovement
from app.models.shipment import Shipment
from app.models.vehicle_assignment import VehicleAssignment
from app.observability.metrics import INTELLIGENCE_SWEEP
from app.services.intelligence.config import IntelligenceConfig
from app.services.intelligence.delay import classify
from app.services.intelligence.engine import (
    RouteResolver,
    apply_delay_change,
    delivery_window,
    lock_intelligence,
    snapshot_from_json,
    store_eta,
)
from app.services.intelligence.eta import EtaInputs, RouteKind, estimate

logger = logging.getLogger(__name__)

SAMPLE_LIMIT = 20


@dataclass(slots=True)
class SweepResult:
    examined: int = 0
    evaluated: int = 0
    skipped_locked: int = 0
    status_changes: int = 0
    dry_run: bool = False
    #: Up to :data:`SAMPLE_LIMIT` ``(shipment_id, old, new)`` status changes.
    changes: list[tuple[UUID, DelayStatus, DelayStatus]] = field(default_factory=list)


class IntelligenceSweeper:
    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        config: IntelligenceConfig,
        *,
        min_interval_seconds: float,
        vehicle_scope: Sequence[UUID] | None = None,
        dry_run: bool = False,
        should_stop: Callable[[], bool] = lambda: False,
        now: Callable[[], datetime] = lambda: datetime.now(UTC),
        routes: RouteResolver | None = None,
    ) -> None:
        self._session_factory = session_factory
        self._config = config
        self._min_interval = timedelta(seconds=min_interval_seconds)
        self._scope = None if vehicle_scope is None else tuple(vehicle_scope)
        self._dry_run = dry_run
        self._should_stop = should_stop
        self._now = now
        self._routes = routes or RouteResolver()

    async def run_cycle(self) -> SweepResult:
        result = SweepResult(dry_run=self._dry_run)
        if not (self._config.enabled and self._config.sweep_enabled):
            return result
        now = self._now()
        for shipment_id in await self._candidates(now):
            if self._should_stop():
                break
            result.examined += 1
            async with self._session_factory() as session:
                change = await self._evaluate(session, shipment_id, now)
                if self._dry_run:
                    await session.rollback()
                else:
                    await session.commit()
            if change is None:
                result.skipped_locked += 1
                INTELLIGENCE_SWEEP.labels("skipped_locked").inc()
                continue
            result.evaluated += 1
            old, new = change
            if old is not new:
                result.status_changes += 1
                if len(result.changes) < SAMPLE_LIMIT:
                    result.changes.append((shipment_id, old, new))
            INTELLIGENCE_SWEEP.labels("changed" if old is not new else "unchanged").inc()
        return result

    async def _candidates(self, now: datetime) -> list[UUID]:
        quiet_since = now - timedelta(seconds=self._config.eta.fresh_seconds)
        evaluated_before = now - self._min_interval
        deadline = func.coalesce(Shipment.latest_delivery_at, Shipment.expected_delivery_at)
        statement = (
            select(Shipment.id)
            .outerjoin(ShipmentIntelligence, ShipmentIntelligence.shipment_id == Shipment.id)
            .where(
                Shipment.status.in_((ShipmentStatus.ASSIGNED, ShipmentStatus.IN_TRANSIT)),
                deadline.is_not(None),
                or_(
                    ShipmentIntelligence.shipment_id.is_(None),
                    and_(
                        or_(
                            ShipmentIntelligence.last_recorded_at.is_(None),
                            ShipmentIntelligence.last_recorded_at < quiet_since,
                        ),
                        or_(
                            ShipmentIntelligence.delay_evaluated_at.is_(None),
                            ShipmentIntelligence.delay_evaluated_at < evaluated_before,
                        ),
                    ),
                ),
            )
            .order_by(ShipmentIntelligence.delay_evaluated_at.asc().nulls_first(), Shipment.id)
            .limit(self._config.sweep_batch_size)
        )
        if self._scope is not None:
            statement = statement.where(
                select(VehicleAssignment.id)
                .where(
                    VehicleAssignment.shipment_id == Shipment.id,
                    VehicleAssignment.ended_at.is_(None),
                    VehicleAssignment.vehicle_id.in_(self._scope),
                )
                .exists()
            )
        async with self._session_factory() as session:
            return list((await session.execute(statement)).scalars())

    async def _evaluate(
        self, session: AsyncSession, shipment_id: UUID, now: datetime
    ) -> tuple[DelayStatus, DelayStatus] | None:
        shipment = await session.get(Shipment, shipment_id)
        if shipment is None:
            return None
        intelligence = await lock_intelligence(session, shipment_id, skip_locked=True)
        if intelligence is None:
            return None  # the evaluation worker holds it: next cycle
        previous = intelligence.delay_status
        # Speed and rest state belong to the vehicle that reported the stored
        # position, even when the shipment has since been reassigned.
        reporting_vehicle = intelligence.vehicle_id
        # Alerts go to the vehicle that carries the shipment *now*: after a
        # reassignment the stored vehicle is stale until the new one reports.
        # Without an active assignment, keep the last known one.
        current_vehicle = (
            await session.execute(
                select(VehicleAssignment.vehicle_id).where(
                    VehicleAssignment.shipment_id == shipment_id,
                    VehicleAssignment.ended_at.is_(None),
                )
            )
        ).scalar_one_or_none()
        if current_vehicle is not None:
            intelligence.vehicle_id = current_vehicle

        movement = None
        movement_vehicle = reporting_vehicle or intelligence.vehicle_id
        if movement_vehicle is not None:
            movement = await session.get(VehicleMovement, movement_vehicle)
        snapshot = snapshot_from_json(None if movement is None else movement.snapshot)
        route = await self._routes.for_shipment(session, shipment)
        in_transit = shipment.status is ShipmentStatus.IN_TRANSIT
        has_position = in_transit and intelligence.last_recorded_at is not None
        route_kind = RouteKind(intelligence.route_kind) if intelligence.route_kind else None
        result = estimate(
            EtaInputs(
                as_of=now,
                position_at=intelligence.last_recorded_at if has_position else None,
                remaining_m=intelligence.remaining_m if has_position else None,
                route_kind=route_kind if has_position else None,
                planned_distance_m=None if route is None else route.planned_distance_m,
                planned_duration_s=None if route is None else route.planned_duration_s,
                observed_speed_kmph=snapshot.speed_kmph if has_position else None,
                speed_samples=snapshot.speed_samples if has_position else 0,
                movement_state=snapshot.state,
                stopped_since=snapshot.rest_since,
                transit_started_at=snapshot.trip_started_at if in_transit else None,
            ),
            self._config.eta,
        )
        correlation = f"sweep:{now.isoformat()}"
        await store_eta(
            session,
            intelligence,
            result,
            occurred_at=now,
            correlation_id=correlation,
            config=self._config,
        )
        assessment = classify(
            as_of=now,
            window=delivery_window(shipment),
            eta=intelligence.eta_at,
            confidence=result.confidence,
            delivered_at=shipment.delivered_at,
            previous=previous,
            config=self._config.delay,
        )
        await apply_delay_change(
            session,
            intelligence,
            assessment,
            eta=intelligence.eta_at,
            occurred_at=now,
            evaluated_at=now,
            correlation_id=correlation,
            config=self._config,
        )
        return previous, assessment.status
