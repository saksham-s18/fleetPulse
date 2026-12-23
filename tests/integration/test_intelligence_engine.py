"""Shipment intelligence engine, sweep and lifecycle hooks against real PostgreSQL.

Timelines are expressed in GPS time (``recorded_at``) from a fixed base, so the
tests are deterministic and need no waiting. Every sweep is scoped to the
test's own vehicles: tests never re-evaluate unrelated shipments in the
shared development database.
"""

import asyncio
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import pytest
from sqlalchemy import select, text, update
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import Settings
from app.models import Shipment, ShipmentIntelligence, VehicleAssignment
from app.models.enums import (
    AlertSeverity,
    AlertStatus,
    AlertType,
    DelayStatus,
    EtaBasis,
    MovementState,
    ShipmentStatus,
    StopStatus,
    TripStatus,
)
from app.schemas.gps import GpsEvent
from app.services.evaluation_handler import EvaluationGpsEventHandler
from app.services.geofence_evaluation import EvaluationResult
from app.services.gps_consumer import GpsHandlerError
from app.services.intelligence.config import IntelligenceConfig
from app.services.intelligence.engine import (
    IntelligenceEngine,
    IntelligenceOutcome,
    IntelligenceResult,
)
from app.services.intelligence.sweeper import IntelligenceSweeper
from app.services.route_deviation import (
    DeviationOutcome,
    RouteDeviationConfig,
    RouteDeviationEvaluator,
)
from app.services.shipment import ShipmentService
from tests.integration.intelligence_support import BASE, IntelTracker, gps, offset

pytestmark = pytest.mark.integration

CONFIG = IntelligenceConfig.from_settings(Settings(_env_file=None))


def engine_for(factory: async_sessionmaker[AsyncSession]) -> IntelligenceEngine:
    return IntelligenceEngine(factory, CONFIG)


def sweeper_for(
    factory: async_sessionmaker[AsyncSession],
    vehicles: list[UUID],
    *,
    now: datetime,
    dry_run: bool = False,
) -> IntelligenceSweeper:
    return IntelligenceSweeper(
        factory,
        CONFIG,
        min_interval_seconds=60,
        vehicle_scope=vehicles,
        dry_run=dry_run,
        now=lambda: now,
    )


async def drive(
    engine: IntelligenceEngine,
    vehicle_id: UUID,
    start: tuple[float, float],
    *,
    from_s: float,
    count: int,
    step_s: float = 30,
    kmph: float = 60.0,
    east_from: float = 0.0,
) -> tuple[float, float]:
    """Drive east at ``kmph``; returns the last point."""
    meters = kmph / 3.6 * step_s
    point = start
    for index in range(count):
        point = offset(start, 0, east_from + meters * (index + 1))
        await engine.evaluate(gps(vehicle_id, point, seconds=from_s + index * step_s, speed=kmph))
    return point


async def park(
    engine: IntelligenceEngine,
    vehicle_id: UUID,
    point: tuple[float, float],
    *,
    from_s: float,
    count: int,
    step_s: float = 60,
) -> None:
    for index in range(count):
        await engine.evaluate(gps(vehicle_id, point, seconds=from_s + index * step_s, speed=0.0))


# ---------------------------------------------------------------------------
# trips and stops
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_trip_stop_prolonged_stop_lifecycle(
    intel: IntelTracker, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    vehicle = await intel.vehicle()
    engine = engine_for(db_session_factory)

    await park(engine, vehicle, intel.anchor, from_s=0, count=4)
    stop_point = await drive(engine, vehicle, intel.anchor, from_s=240, count=6)
    # 25 minutes at the same place: a stop, prolonged after 20 minutes.
    await park(engine, vehicle, stop_point, from_s=420, count=26)
    prolonged = await intel.alerts(AlertType.PROLONGED_STOP, vehicle_id=vehicle)
    assert len(prolonged) == 1 and prolonged[0].status is AlertStatus.OPEN
    assert prolonged[0].severity is AlertSeverity.WARNING
    # Moving again completes the stop and resolves the alert.
    await drive(engine, vehicle, stop_point, from_s=1980, count=4)

    (trip,) = await intel.trips(vehicle)
    assert trip.status is TripStatus.ACTIVE
    assert trip.started_at == BASE + timedelta(seconds=240)
    (stop,) = await intel.stops(vehicle)
    assert stop.status is StopStatus.COMPLETED and stop.prolonged
    assert stop.trip_id == trip.id
    assert stop.ended_at is not None and stop.ended_at > stop.started_at
    (alert,) = await intel.alerts(AlertType.PROLONGED_STOP, vehicle_id=vehicle)
    assert alert.status is AlertStatus.RESOLVED
    assert await intel.event_types(vehicle_id=vehicle) == [
        "vehicle.trip_started",
        "vehicle.stop_started",
        "vehicle.prolonged_stop",
        "vehicle.stop_completed",
    ]
    movement = await intel.movement(vehicle)
    assert movement is not None and movement.state is MovementState.MOVING
    assert movement.current_trip_id == trip.id and movement.current_stop_id is None


@pytest.mark.asyncio
async def test_redelivery_and_late_events_change_nothing(
    intel: IntelTracker, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    vehicle = await intel.vehicle()
    engine = engine_for(db_session_factory)
    events = [gps(vehicle, intel.anchor, seconds=s, speed=0.0) for s in (0, 60, 120, 180)]
    events += [
        gps(vehicle, offset(intel.anchor, 0, 500 * (i + 1)), seconds=240 + 30 * i, speed=60.0)
        for i in range(5)
    ]
    for event in events:
        assert (await engine.evaluate(event)).outcome is IntelligenceOutcome.APPLIED
    before = await intel.events(vehicle_id=vehicle)
    assert [event.event_type for event in before] == ["vehicle.trip_started"]

    # At-least-once delivery: the newest event again is a duplicate, older ones are late.
    assert (await engine.evaluate(events[-1])).outcome is IntelligenceOutcome.DUPLICATE
    for event in events[:-1]:
        assert (await engine.evaluate(event)).outcome is IntelligenceOutcome.OUT_OF_ORDER
    assert [e.id for e in await intel.events(vehicle_id=vehicle)] == [e.id for e in before]
    assert len(await intel.trips(vehicle)) == 1


@pytest.mark.asyncio
async def test_silence_never_ends_a_trip_and_an_unknown_vehicle_is_ignored(
    intel: IntelTracker, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    vehicle = await intel.vehicle()
    engine = engine_for(db_session_factory)
    await park(engine, vehicle, intel.anchor, from_s=0, count=2)
    await drive(engine, vehicle, intel.anchor, from_s=120, count=5)
    (trip,) = await intel.trips(vehicle)
    assert trip.status is TripStatus.ACTIVE  # and nothing ever closes it without data

    unknown = await engine.evaluate(gps(uuid4(), intel.anchor, seconds=0, speed=10))
    assert unknown.outcome is IntelligenceOutcome.UNKNOWN_VEHICLE


# ---------------------------------------------------------------------------
# shipment attribution
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_a_device_cannot_claim_a_shipment_assigned_to_another_vehicle(
    intel: IntelTracker, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    owner, intruder = await intel.vehicle(), await intel.vehicle()
    shipment = await intel.shipment(latest=BASE + timedelta(hours=3))
    await intel.assign(owner, shipment)
    engine = engine_for(db_session_factory)

    result = await engine.evaluate(
        gps(intruder, intel.anchor, seconds=60, speed=40, shipment_id=shipment)
    )

    assert result.shipment_id is None
    assert await intel.intelligence(shipment) is None


@pytest.mark.asyncio
async def test_buffered_fixes_count_for_the_vehicle_currently_carrying_the_shipment(
    intel: IntelTracker, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    vehicle = await intel.vehicle()
    shipment = await intel.shipment(latest=BASE + timedelta(hours=3))
    # Assigned an hour after the fix was recorded (store-and-forward upload).
    await intel.assign(vehicle, shipment, assigned_at=BASE + timedelta(hours=1))
    engine = engine_for(db_session_factory)

    declared = await engine.evaluate(
        gps(vehicle, intel.anchor, seconds=0, speed=40, shipment_id=shipment)
    )
    undeclared = await engine.evaluate(gps(vehicle, intel.anchor, seconds=30, speed=40))

    assert declared.shipment_id == shipment
    assert undeclared.shipment_id is None  # no assignment covered it, nothing declared


# ---------------------------------------------------------------------------
# ETA, delay, alerts
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_eta_is_explained_and_published_once_per_real_change(
    intel: IntelTracker, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    vehicle = await intel.vehicle()
    shipment = await intel.shipment(latest=BASE + timedelta(hours=5))
    await intel.assign(vehicle, shipment)
    engine = engine_for(db_session_factory)

    await drive(engine, vehicle, intel.anchor, from_s=0, count=10)

    row = await intel.intelligence(shipment)
    assert row is not None and row.eta_at is not None
    assert row.route_kind == "straight_line" and row.eta_basis is not EtaBasis.NONE
    assert row.delay_status is DelayStatus.ON_TIME
    assert 0 < (row.progress or 0) < 0.2
    assert {factor["code"] for factor in row.eta_explanation["factors"]} >= {"straight_line_route"}
    updates = [
        event
        for event in await intel.events(shipment_id=shipment)
        if event.event_type == "shipment.eta.updated"
    ]
    # The first ETA is published; small refinements of a steady drive are not.
    assert 1 <= len(updates) < 10
    assert updates[0].payload["previous_eta"] is None


@pytest.mark.asyncio
async def test_delay_alert_escalates_in_place_and_resolves_on_recovery(
    intel: IntelTracker, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    vehicle = await intel.vehicle()
    # ~37 km effective distance at ~50 km/h: ETA ~45 min against a 40 min deadline.
    shipment = await intel.shipment(latest=BASE + timedelta(minutes=40))
    await intel.assign(vehicle, shipment)
    engine = engine_for(db_session_factory)

    await engine.evaluate(gps(vehicle, intel.anchor, seconds=0, speed=50))
    row = await intel.intelligence(shipment)
    assert row is not None and row.delay_status is DelayStatus.DELAYED
    (alert,) = await intel.alerts(AlertType.SHIPMENT_DELAY, shipment_id=shipment)
    assert alert.severity is AlertSeverity.WARNING and alert.vehicle_id == vehicle

    # Still at the origin more than an hour after the deadline: severely delayed,
    # escalated on the same alert (one unresolved alert per shipment).
    await park(engine, vehicle, intel.anchor, from_s=600, count=12, step_s=600)
    row = await intel.intelligence(shipment)
    assert row is not None and row.delay_status is DelayStatus.SEVERELY_DELAYED
    (alert,) = await intel.alerts(AlertType.SHIPMENT_DELAY, shipment_id=shipment)
    assert alert.severity is AlertSeverity.CRITICAL and alert.status is AlertStatus.OPEN
    notes = [transition.note for transition in await intel.transitions(alert.id)]
    assert any(note and note.startswith("escalated") for note in notes)

    # The customer agrees a new window: the next fix recovers the shipment.
    async with db_session_factory() as session:
        stored = await session.get(Shipment, shipment)
        assert stored is not None
        stored.latest_delivery_at = BASE + timedelta(hours=12)
        await session.commit()
    await engine.evaluate(gps(vehicle, offset(intel.anchor, 0, 50), seconds=8000, speed=0))

    row = await intel.intelligence(shipment)
    assert row is not None and row.delay_status is DelayStatus.ON_TIME
    (alert,) = await intel.alerts(AlertType.SHIPMENT_DELAY, shipment_id=shipment)
    assert alert.status is AlertStatus.RESOLVED
    delay_events = [
        event.event_type
        for event in await intel.events(shipment_id=shipment)
        if event.event_type != "shipment.eta.updated"
    ]
    assert delay_events == [
        "shipment.delayed",
        "shipment.severely_delayed",
        "shipment.delay_recovered",
    ]


@pytest.mark.asyncio
async def test_delivery_closes_the_delay_and_records_lateness(
    intel: IntelTracker, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    vehicle = await intel.vehicle()
    shipment = await intel.shipment(latest=BASE + timedelta(minutes=40))
    await intel.assign(vehicle, shipment)
    await engine_for(db_session_factory).evaluate(gps(vehicle, intel.anchor, seconds=0, speed=50))
    assert len(await intel.alerts(AlertType.SHIPMENT_DELAY, shipment_id=shipment)) == 1

    async with db_session_factory() as session:
        delivered = await ShipmentService(session).update_status(shipment, ShipmentStatus.DELIVERED)
    assert delivered.delivered_at is not None

    row = await intel.intelligence(shipment)
    assert row is not None and row.delay_status is DelayStatus.DELIVERED
    assert row.delay_explanation["reasons"][0]["code"] == "delivered_late"
    (alert,) = await intel.alerts(AlertType.SHIPMENT_DELAY, shipment_id=shipment)
    assert alert.status is AlertStatus.RESOLVED
    assert alert.resolution_note == "the shipment was delivered"


@pytest.mark.asyncio
async def test_cancellation_resolves_the_delay_alert(
    intel: IntelTracker, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    vehicle = await intel.vehicle()
    shipment = await intel.shipment(latest=BASE + timedelta(minutes=40))
    await intel.assign(vehicle, shipment)
    await engine_for(db_session_factory).evaluate(gps(vehicle, intel.anchor, seconds=0, speed=50))

    async with db_session_factory() as session:
        await ShipmentService(session).update_status(shipment, ShipmentStatus.CANCELLED)

    (alert,) = await intel.alerts(AlertType.SHIPMENT_DELAY, shipment_id=shipment)
    assert alert.status is AlertStatus.RESOLVED


# ---------------------------------------------------------------------------
# sweep
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_sweep_marks_a_silent_shipment_late_once_the_deadline_passes(
    intel: IntelTracker, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    vehicle = await intel.vehicle()
    now = datetime.now(UTC)
    shipment = await intel.shipment(latest=now - timedelta(hours=2))
    await intel.assign(vehicle, shipment, assigned_at=now - timedelta(hours=5))

    dry = await sweeper_for(db_session_factory, [vehicle], now=now, dry_run=True).run_cycle()
    assert dry.examined == 1 and dry.status_changes == 1
    assert await intel.intelligence(shipment) is None  # rolled back

    result = await sweeper_for(db_session_factory, [vehicle], now=now).run_cycle()
    assert result.changes == [(shipment, DelayStatus.UNKNOWN, DelayStatus.SEVERELY_DELAYED)]
    row = await intel.intelligence(shipment)
    assert row is not None and row.vehicle_id == vehicle
    assert row.delay_explanation["reasons"][0]["code"] == "deadline_passed"
    (alert,) = await intel.alerts(AlertType.SHIPMENT_DELAY, shipment_id=shipment)
    assert alert.severity is AlertSeverity.CRITICAL

    # Repeating the sweep (next cycle) writes no new events or alerts.
    events = await intel.events(shipment_id=shipment)
    await sweeper_for(db_session_factory, [vehicle], now=now + timedelta(minutes=5)).run_cycle()
    assert len(await intel.events(shipment_id=shipment)) == len(events)
    assert len(await intel.alerts(AlertType.SHIPMENT_DELAY, shipment_id=shipment)) == 1


@pytest.mark.asyncio
async def test_sweep_skips_a_shipment_the_engine_is_updating(
    intel: IntelTracker, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    vehicle = await intel.vehicle()
    now = datetime.now(UTC)
    shipment = await intel.shipment(latest=now - timedelta(hours=2))
    await intel.assign(vehicle, shipment, assigned_at=now - timedelta(hours=5))
    async with db_session_factory() as session:
        session.add(ShipmentIntelligence(shipment_id=shipment))
        await session.commit()

    async with db_session_factory() as holder:
        await holder.execute(
            select(ShipmentIntelligence)
            .where(ShipmentIntelligence.shipment_id == shipment)
            .with_for_update()
        )
        result = await asyncio.wait_for(
            sweeper_for(db_session_factory, [vehicle], now=now).run_cycle(), timeout=10
        )
        await holder.rollback()

    assert result.examined == 1 and result.skipped_locked == 1 and result.evaluated == 0


# ---------------------------------------------------------------------------
# planned routes and deviation
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_a_planned_route_drives_progress_eta_and_deviation(
    intel: IntelTracker, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    vehicle = await intel.vehicle()
    origin = intel.anchor
    corner = offset(origin, 0, 20_000)
    destination = offset(corner, 20_000, 0)
    shipment = await intel.shipment(
        origin=origin, destination=destination, latest=BASE + timedelta(hours=6)
    )
    await intel.assign(vehicle, shipment)
    await intel.route([origin, corner, destination], assign_to=shipment)

    on_second_leg = offset(corner, 10_000, 0)  # ~7 km from the straight line
    event = gps(vehicle, on_second_leg, seconds=0, speed=50, shipment_id=shipment)
    await engine_for(db_session_factory).evaluate(event)
    row = await intel.intelligence(shipment)
    assert row is not None and row.route_kind == "planned_route"
    assert row.route_revision_id is not None
    assert (row.off_route_m or 0) < 50
    assert 0.7 < (row.progress or 0) < 0.8

    deviations = RouteDeviationEvaluator(
        db_session_factory,
        RouteDeviationConfig(threshold_meters=1000, min_consecutive_events=1),
        cache_ttl_seconds=0,
    )
    assert (await deviations.evaluate(event)).outcome is DeviationOutcome.ON_ROUTE
    off = gps(vehicle, offset(on_second_leg, 0, 3000), seconds=60, speed=50, shipment_id=shipment)
    assert (await deviations.evaluate(off)).outcome is DeviationOutcome.ALERT
    back = gps(vehicle, on_second_leg, seconds=120, speed=50, shipment_id=shipment)
    assert (await deviations.evaluate(back)).outcome is DeviationOutcome.ON_ROUTE
    types = await intel.event_types(vehicle_id=vehicle)
    assert types.count("vehicle.route_deviation") == 1
    assert types.count("vehicle.route_rejoined") == 1
    (alert,) = await intel.alerts(AlertType.ROUTE_DEVIATION, vehicle_id=vehicle)
    assert alert.details["route_kind"] == "planned_route"
    assert alert.status is AlertStatus.RESOLVED


# ---------------------------------------------------------------------------
# concurrency
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_concurrent_events_of_one_vehicle_serialise_on_its_row(
    intel: IntelTracker, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    vehicle = await intel.vehicle()
    shipment = await intel.shipment(latest=BASE + timedelta(hours=5))
    await intel.assign(vehicle, shipment)
    engine = engine_for(db_session_factory)
    events = [
        gps(vehicle, offset(intel.anchor, 0, 500 * i), seconds=30 * i, speed=60.0)
        for i in range(12)
    ]

    results = await asyncio.wait_for(
        asyncio.gather(*(engine.evaluate(event) for event in events)), timeout=60
    )

    assert all(result.outcome is not IntelligenceOutcome.UNKNOWN_VEHICLE for result in results)
    movement = await intel.movement(vehicle)
    newest = max(event.recorded_at for event in events)
    assert movement is not None and movement.last_recorded_at == newest
    assert sum(1 for trip in await intel.trips(vehicle) if trip.status is TripStatus.ACTIVE) <= 1
    async with db_session_factory() as session:
        duplicates = await session.execute(
            text(
                "SELECT dedupe_key FROM intelligence_events WHERE vehicle_id = :v "
                "GROUP BY dedupe_key HAVING count(*) > 1"
            ),
            {"v": vehicle},
        )
        assert duplicates.all() == []


@pytest.mark.asyncio
async def test_engine_and_sweep_on_the_same_shipment_do_not_deadlock(
    intel: IntelTracker, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    vehicle = await intel.vehicle()
    now = datetime.now(UTC)
    shipment = await intel.shipment(latest=now - timedelta(minutes=30))
    await intel.assign(vehicle, shipment, assigned_at=now - timedelta(hours=5))
    engine = engine_for(db_session_factory)
    start = now - timedelta(hours=1)

    async def feed() -> None:
        for index in range(10):
            event = gps(vehicle, offset(intel.anchor, 0, 400 * index), seconds=0, speed=50)
            event = event.model_copy(update={"recorded_at": start + timedelta(seconds=30 * index)})
            await engine.evaluate(event)

    async def sweep() -> None:
        for minute in range(5):
            await sweeper_for(
                db_session_factory, [vehicle], now=now + timedelta(minutes=minute)
            ).run_cycle()

    await asyncio.wait_for(asyncio.gather(feed(), sweep()), timeout=60)
    row = await intel.intelligence(shipment)
    assert row is not None and row.delay_status in (
        DelayStatus.DELAYED,
        DelayStatus.SEVERELY_DELAYED,
    )
    assert len(await intel.alerts(AlertType.SHIPMENT_DELAY, shipment_id=shipment)) == 1


# ---------------------------------------------------------------------------
# cross-stage consistency (deviation and intelligence commit separately)
# ---------------------------------------------------------------------------
class _NoGeofences:
    async def evaluate(self, event: object) -> EvaluationResult:
        return EvaluationResult(evaluated=1)


class _FailsOnce:
    """The real engine, whose first attempt fails like a dropped connection."""

    def __init__(self, engine: IntelligenceEngine) -> None:
        self.engine = engine
        self.attempts = 0

    async def evaluate(self, event: GpsEvent) -> IntelligenceResult:
        self.attempts += 1
        if self.attempts == 1:
            raise OperationalError("SELECT 1", {}, OSError("connection reset"))
        return await self.engine.evaluate(event)


@pytest.mark.asyncio
async def test_intelligence_failure_after_a_committed_deviation_is_retried_without_duplicates(
    intel: IntelTracker, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    vehicle = await intel.vehicle()
    origin = intel.anchor
    destination = offset(origin, 0, 40_000)
    shipment = await intel.shipment(
        origin=origin, destination=destination, latest=BASE + timedelta(hours=6)
    )
    await intel.assign(vehicle, shipment)
    deviations = RouteDeviationEvaluator(
        db_session_factory,
        RouteDeviationConfig(threshold_meters=1000, min_consecutive_events=1),
        cache_ttl_seconds=0,
    )
    intelligence = _FailsOnce(engine_for(db_session_factory))
    handler = EvaluationGpsEventHandler(_NoGeofences(), deviations, intelligence)
    off_route = gps(
        vehicle, offset(origin, 5000, 10_000), seconds=0, speed=50, shipment_id=shipment
    )

    # Attempt 1: the deviation alert commits, the intelligence stage fails.
    with pytest.raises(GpsHandlerError) as failure:
        await handler.handle(off_route)
    assert failure.value.failure_kind == "postgres"
    assert len(await intel.alerts(AlertType.ROUTE_DEVIATION, vehicle_id=vehicle)) == 1
    assert await intel.intelligence(shipment) is None  # the gap a reader can see

    # Redelivery: deviation recognises the event, intelligence catches up.
    await handler.handle(off_route)
    (alert,) = await intel.alerts(AlertType.ROUTE_DEVIATION, vehicle_id=vehicle)
    assert alert.status is AlertStatus.OPEN
    assert (await intel.event_types(vehicle_id=vehicle)).count("vehicle.route_deviation") == 1
    row = await intel.intelligence(shipment)
    assert row is not None and row.last_recorded_at == off_route.recorded_at
    assert (row.off_route_m or 0) > 1000

    # A third delivery changes nothing anywhere.
    await handler.handle(off_route)
    assert len(await intel.alerts(AlertType.ROUTE_DEVIATION, vehicle_id=vehicle)) == 1
    assert (await intel.event_types(vehicle_id=vehicle)).count("vehicle.route_deviation") == 1


@pytest.mark.asyncio
async def test_sweep_alerts_the_vehicle_carrying_the_shipment_after_a_reassignment(
    intel: IntelTracker, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    first, second = await intel.vehicle(), await intel.vehicle()
    now = datetime.now(UTC)
    shipment = await intel.shipment(latest=now - timedelta(hours=2))
    first_assignment = await intel.assign(first, shipment)
    await engine_for(db_session_factory).evaluate(gps(first, intel.anchor, seconds=60, speed=40))
    row = await intel.intelligence(shipment)
    assert row is not None and row.vehicle_id == first

    # Handover: the first vehicle's assignment ends, the second has not reported.
    async with db_session_factory() as session:
        await session.execute(
            update(VehicleAssignment)
            .where(VehicleAssignment.id == first_assignment)
            .values(ended_at=BASE + timedelta(minutes=10))
        )
        await session.commit()
    await intel.assign(second, shipment, assigned_at=BASE + timedelta(minutes=11))

    result = await sweeper_for(db_session_factory, [second], now=now).run_cycle()
    ((changed, _, status),) = result.changes
    assert changed == shipment and status is DelayStatus.SEVERELY_DELAYED
    (alert,) = await intel.alerts(AlertType.SHIPMENT_DELAY, shipment_id=shipment)
    assert alert.vehicle_id == second
    row = await intel.intelligence(shipment)
    assert row is not None and row.vehicle_id == second
