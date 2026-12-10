"""Adversarial evaluation and monitoring scenarios (real PostgreSQL).

Run with a migrated database::

    docker compose up -d postgres
    alembic upgrade head
    pytest -m integration tests/integration/test_hardening_evaluation.py

Covers several evaluation workers hammering one vehicle with shuffled and
duplicated events, concurrent route-deviation evaluation, and the inactivity
monitor's first-run safety (scope, dormant vehicles, startup grace, dry run).
"""

import asyncio
import itertools
import random

import pytest
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.models import Alert
from app.models.enums import AlertStatus, AlertType, ShipmentStatus, ZoneState
from app.schemas.gps import GpsEvent
from app.services.geofence_evaluation import GeofenceEvaluator
from app.services.inactivity_monitor import InactivityMonitor
from app.services.route_deviation import (
    DeviationOutcome,
    RouteDeviationConfig,
    RouteDeviationEvaluator,
)
from tests.integration.geo_support import BASE, GeoTracker, make_event, offset

pytestmark = pytest.mark.integration

THRESHOLD = 600
POINT = (-50.0, 10.0)


@pytest.mark.asyncio
async def test_shuffled_duplicated_events_across_many_workers_keep_state_and_alerts_consistent(
    geo: GeoTracker, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    vehicle_id = await geo.vehicle()
    zone = await geo.circle(500)
    inside = offset(geo.anchor, 0, 10)
    outside = offset(geo.anchor, 0, 5_000)
    # A vehicle that alternates in and out of the zone every 10 seconds.
    events = [
        make_event(vehicle_id, inside if index % 2 == 0 else outside, seconds=index * 10)
        for index in range(40)
    ]
    deliveries = events + random.Random(7).sample(events, 25)  # plus redeliveries
    random.Random(11).shuffle(deliveries)
    workers = [GeofenceEvaluator(db_session_factory, cache_ttl_seconds=0) for _ in range(5)]

    # A concurrent batch may legitimately apply the newest observation first,
    # skipping every older one as out of order. Establish a known INSIDE
    # baseline with an event older than the burst so that the final (newest,
    # OUTSIDE) state proves at least one transition must have occurred,
    # whatever order the workers acquire the row lock in.
    await workers[0].evaluate(make_event(vehicle_id, inside, seconds=-10))

    # Bound the in-flight evaluations: 65 simultaneous connection attempts can
    # exhaust Windows socket buffers (WSAENOBUFS) without adding any coverage.
    in_flight = asyncio.Semaphore(8)

    async def deliver(worker: GeofenceEvaluator, event: GpsEvent) -> object:
        async with in_flight:
            return await worker.evaluate(event)

    outcomes = await asyncio.gather(
        *(deliver(workers[index % 5], event) for index, event in enumerate(deliveries)),
        return_exceptions=True,
    )

    assert not [item for item in outcomes if isinstance(item, BaseException)]  # no deadlock/error
    state = await geo.state(zone.id, vehicle_id)
    assert state is not None
    newest = events[-1]
    assert (state.last_recorded_at, state.last_event_id) == (newest.recorded_at, newest.event_id)
    assert state.zone_state is ZoneState.OUTSIDE  # the newest observation decided it
    alerts = await geo.alerts(vehicle_id, geofence_id=zone.id)
    kinds = [alert.type for alert in sorted(alerts, key=lambda alert: alert.occurred_at)]
    assert kinds, "the stream must have produced transitions"
    # The state machine can only ever alternate: never two enters (or exits) in a row.
    assert all(a is not b for a, b in itertools.pairwise(kinds))
    assert len({alert.dedupe_key for alert in alerts}) == len(alerts)
    # Every alert belongs to a distinct, applied event: nothing was alerted twice.
    assert len({alert.event_id for alert in alerts}) == len(alerts)


@pytest.mark.asyncio
async def test_concurrent_route_deviation_evaluation_raises_one_alert(
    geo: GeoTracker, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    vehicle_id = await geo.vehicle()
    origin, destination = offset(geo.anchor, 0, -20_000), offset(geo.anchor, 0, 20_000)
    shipment_id = await geo.shipment(origin, destination, status=ShipmentStatus.IN_TRANSIT)
    await geo.telemetry(
        vehicle_id, offset(geo.anchor, 2_500, 0), seconds=0, shipment_id=shipment_id
    )
    event = GpsEvent(
        event_id=(await _only_event(geo, db_session_factory, vehicle_id)),
        vehicle_id=vehicle_id,
        shipment_id=shipment_id,
        latitude=offset(geo.anchor, 2_500, 0)[0],
        longitude=offset(geo.anchor, 2_500, 0)[1],
        speed_kmph=30.0,
        recorded_at=BASE,
    )
    evaluators = [
        RouteDeviationEvaluator(
            db_session_factory,
            RouteDeviationConfig(threshold_meters=1000.0, min_consecutive_events=1),
            cache_ttl_seconds=0,
        )
        for _ in range(8)
    ]

    results = await asyncio.gather(*(evaluator.evaluate(event) for evaluator in evaluators))

    assert all(result.outcome is DeviationOutcome.ALERT for result in results)
    assert sum(result.alert_created for result in results) == 1
    assert len(await geo.alerts(vehicle_id)) == 1


async def _only_event(
    geo: GeoTracker, factory: async_sessionmaker[AsyncSession], vehicle_id: object
) -> object:
    return geo.telemetry_ids[-1]


def monitor(
    factory: async_sessionmaker[AsyncSession], geo: GeoTracker, **overrides: object
) -> InactivityMonitor:
    options: dict[str, object] = {
        "threshold_seconds": THRESHOLD,
        "vehicle_scope": list(geo.vehicle_ids),
    }
    options.update(overrides)
    return InactivityMonitor(factory, **options)  # type: ignore[arg-type]


@pytest.mark.asyncio
async def test_dormant_vehicles_beyond_the_max_age_never_alert(
    geo: GeoTracker, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """First-run safety: months-old test data is history, not an incident."""
    recent, ancient = await geo.vehicle(), await geo.vehicle()
    await geo.telemetry(recent, POINT, seconds=0, received_ago=THRESHOLD + 60)
    await geo.telemetry(ancient, POINT, seconds=0, received_ago=90 * 86_400)

    result = await monitor(db_session_factory, geo, max_age_seconds=86_400).run_cycle()

    assert (result.inactive_vehicles, result.alerts_created) == (1, 1)
    assert len(await geo.alerts(recent)) == 1
    assert await geo.alerts(ancient) == []
    # Without the ceiling the same vehicle *would* have alerted: the guard is what saved it.
    unguarded = await monitor(db_session_factory, geo).run_cycle()
    assert unguarded.alerts_created == 1 and len(await geo.alerts(ancient)) == 1


@pytest.mark.asyncio
async def test_the_startup_grace_period_suppresses_raising_until_it_elapses(
    geo: GeoTracker, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    vehicle_id = await geo.vehicle()
    await geo.telemetry(vehicle_id, POINT, seconds=0, received_ago=THRESHOLD + 60)
    now = [1000.0]
    grace = monitor(
        db_session_factory,
        geo,
        startup_grace_seconds=300,
        clock=lambda: now[0],
    )

    first = await grace.run_cycle()
    now[0] += 299
    second = await grace.run_cycle()
    assert first.in_grace and second.in_grace
    assert first.alerts_created == second.alerts_created == 0
    assert await geo.alerts(vehicle_id) == []

    now[0] += 2  # grace over
    third = await grace.run_cycle()
    assert not third.in_grace and third.alerts_created == 1


@pytest.mark.asyncio
async def test_grace_does_not_stop_resolving_alerts(
    geo: GeoTracker, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    vehicle_id = await geo.vehicle()
    event_id = await geo.telemetry(vehicle_id, POINT, seconds=0, received_ago=THRESHOLD + 60)
    await monitor(db_session_factory, geo).run_cycle()
    await geo.set_received_ago(event_id, 5)  # the vehicle reports again

    result = await monitor(db_session_factory, geo, startup_grace_seconds=300).run_cycle()

    assert result.in_grace and result.alerts_resolved == 1
    (alert,) = await geo.alerts(vehicle_id)
    assert alert.status is AlertStatus.RESOLVED


@pytest.mark.asyncio
async def test_a_dry_run_reports_exactly_what_would_happen_and_writes_nothing(
    geo: GeoTracker, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    silent, resolved_later = await geo.vehicle(), await geo.vehicle()
    await geo.telemetry(silent, POINT, seconds=0, received_ago=THRESHOLD + 60)
    reported = await geo.telemetry(resolved_later, POINT, seconds=0, received_ago=THRESHOLD + 60)
    await monitor(db_session_factory, geo, vehicle_scope=[resolved_later]).run_cycle()
    await geo.set_received_ago(reported, 5)  # its open alert is now stale
    async with db_session_factory() as session:
        before = await session.scalar(select(func.count()).select_from(Alert))

    dry = await monitor(db_session_factory, geo, dry_run=True).run_cycle()

    assert dry.dry_run
    assert dry.alerts_created == 1 and dry.would_alert == [silent]
    assert dry.alerts_resolved == 1
    async with db_session_factory() as session:
        assert await session.scalar(select(func.count()).select_from(Alert)) == before
        open_alerts = await session.scalar(
            select(func.count())
            .select_from(Alert)
            .where(Alert.vehicle_id == resolved_later, Alert.status == AlertStatus.OPEN)
        )
    assert open_alerts == 1  # still open: nothing was resolved
    assert await geo.alerts(silent) == []  # nothing was raised
    # A real run now does what the dry run predicted.
    real = await monitor(db_session_factory, geo).run_cycle()
    assert (real.alerts_created, real.alerts_resolved) == (1, 1)


@pytest.mark.asyncio
async def test_repeated_dry_runs_are_stable_and_never_touch_metrics(
    geo: GeoTracker, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    from app.observability.metrics import ALERTS_CREATED, REGISTRY

    vehicle_id = await geo.vehicle()
    await geo.telemetry(vehicle_id, POINT, seconds=0, received_ago=THRESHOLD + 60)
    labels = {"type": AlertType.VEHICLE_INACTIVE.value, "severity": "warning"}
    before = REGISTRY.get_sample_value("fleetpulse_alerts_created_total", labels) or 0.0

    runs = [await monitor(db_session_factory, geo, dry_run=True).run_cycle() for _ in range(3)]

    assert [run.alerts_created for run in runs] == [1, 1, 1]
    assert (REGISTRY.get_sample_value("fleetpulse_alerts_created_total", labels) or 0.0) == before
    assert ALERTS_CREATED is not None
    assert await geo.alerts(vehicle_id) == []


@pytest.mark.asyncio
async def test_a_stop_request_ends_a_scan_between_batches(
    geo: GeoTracker, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    for _ in range(4):
        vehicle_id = await geo.vehicle()
        await geo.telemetry(vehicle_id, POINT, seconds=0, received_ago=THRESHOLD + 60)
    stop = asyncio.Event()
    commits = 0

    class StoppingMonitor(InactivityMonitor):
        async def _finish_transaction(self, session: AsyncSession) -> None:
            nonlocal commits
            await super()._finish_transaction(session)
            commits += 1
            if commits == 2:  # 1 = the (empty) resolve pass, 2 = the first raise batch
                stop.set()  # the shutdown signal arrives after that batch is committed

    stopping = StoppingMonitor(
        db_session_factory,
        threshold_seconds=THRESHOLD,
        batch_size=1,
        vehicle_scope=list(geo.vehicle_ids),
        should_stop=stop.is_set,
    )

    partial = await stopping.run_cycle()

    assert partial.alerts_created == 1  # committed work is kept, the rest is left for next time
    resumed = await monitor(db_session_factory, geo, batch_size=1).run_cycle()
    assert resumed.alerts_created == 3  # idempotent: the first alert is not repeated


def test_the_scope_must_not_be_empty() -> None:
    with pytest.raises(ValueError, match="vehicle_scope"):
        InactivityMonitor(
            None,  # type: ignore[arg-type]
            threshold_seconds=THRESHOLD,
            vehicle_scope=[],
        )
    with pytest.raises(ValueError, match="max_age_seconds"):
        InactivityMonitor(
            None,  # type: ignore[arg-type]
            threshold_seconds=THRESHOLD,
            max_age_seconds=THRESHOLD,
        )
