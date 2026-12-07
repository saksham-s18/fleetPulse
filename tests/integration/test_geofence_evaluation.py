"""Geofence evaluation against real PostgreSQL: state, alerts, idempotency, concurrency.

Run with a migrated database::

    docker compose up -d postgres
    alembic upgrade head
    pytest -m integration tests/integration/test_geofence_evaluation.py

Every test works around its own random remote anchor point, so foreign
geofences in a shared development database cannot interfere.
"""

import asyncio
from uuid import UUID, uuid4

import pytest
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.models import Alert, AlertTransition
from app.models.enums import AlertSeverity, AlertStatus, AlertType, ZoneState
from app.repositories.alert import AlertRepository
from app.schemas.geofence import GeofenceUpdate
from app.services.geofence import GeofenceService
from app.services.geofence_evaluation import GeofenceCache, GeofenceEvaluator
from app.services.geometry import haversine_meters
from tests.integration.db_helpers import create_shipment_record
from tests.integration.geo_support import BASE, GeoTracker, make_event, offset

pytestmark = pytest.mark.integration


@pytest.fixture
def evaluator(db_session_factory: async_sessionmaker[AsyncSession]) -> GeofenceEvaluator:
    return GeofenceEvaluator(db_session_factory, cache_ttl_seconds=0)


@pytest.mark.asyncio
async def test_circle_enter_and_exit_raise_one_alert_each(
    geo: GeoTracker, evaluator: GeofenceEvaluator
) -> None:
    vehicle_id = await geo.vehicle()
    zone = await geo.circle(500)
    path = [(2000, False), (300, True), (100, True), (900, False)]  # (east meters, inside?)

    results = [
        await evaluator.evaluate(
            make_event(vehicle_id, offset(geo.anchor, 0, east), seconds=index * 10)
        )
        for index, (east, _) in enumerate(path)
    ]

    assert [r.transitions for r in results] == [0, 1, 0, 1]
    alerts = await geo.alerts(vehicle_id, geofence_id=zone.id)
    assert [alert.type for alert in alerts] == [
        AlertType.GEOFENCE_ENTER,
        AlertType.GEOFENCE_EXIT,
    ]
    enter, exit_ = alerts
    assert (enter.severity, exit_.severity) == (AlertSeverity.INFO, AlertSeverity.WARNING)
    assert enter.status is AlertStatus.OPEN and enter.vehicle_id == vehicle_id
    assert enter.geofence_id == zone.id and enter.event_id is not None
    assert enter.occurred_at == BASE.replace(second=10)
    assert enter.details["geofence_name"] == zone.name
    assert zone.name in enter.title
    state = await geo.state(zone.id, vehicle_id)
    assert state is not None and state.zone_state is ZoneState.OUTSIDE


@pytest.mark.asyncio
async def test_polygon_zone_transitions(geo: GeoTracker, evaluator: GeofenceEvaluator) -> None:
    vehicle_id = await geo.vehicle()
    zone = await geo.square(half_side=500)

    for index, east in enumerate([-2000, -200, 200, 2000]):
        await evaluator.evaluate(
            make_event(vehicle_id, offset(geo.anchor, 100, east), seconds=index)
        )

    kinds = [alert.type for alert in await geo.alerts(vehicle_id, geofence_id=zone.id)]
    assert kinds == [AlertType.GEOFENCE_ENTER, AlertType.GEOFENCE_EXIT]


@pytest.mark.asyncio
async def test_boundary_points_count_as_inside(
    geo: GeoTracker, evaluator: GeofenceEvaluator
) -> None:
    # Circle: the radius is the exact distance of the test point, so it lies on the edge.
    on_edge = offset(geo.anchor, 0, 300)
    radius = haversine_meters(geo.anchor, on_edge)
    circle_vehicle = await geo.vehicle()
    circle = await geo.circle(radius, vehicle_id=str(circle_vehicle))
    assert (
        await evaluator.evaluate(make_event(circle_vehicle, on_edge, seconds=0))
    ).transitions == 1
    state = await geo.state(circle.id, circle_vehicle)
    assert state is not None and state.zone_state is ZoneState.INSIDE

    # Polygon: a vertex and the middle of an edge are both inside.
    polygon_vehicle = await geo.vehicle()
    square = await geo.square(half_side=500, vehicle_id=str(polygon_vehicle))
    corner = offset(geo.anchor, 500, 500)
    edge_middle = offset(geo.anchor, 500, 0)
    assert (
        await evaluator.evaluate(make_event(polygon_vehicle, corner, seconds=0))
    ).transitions == 1
    await evaluator.evaluate(make_event(polygon_vehicle, offset(geo.anchor, 5000, 0), seconds=10))
    assert (
        await evaluator.evaluate(make_event(polygon_vehicle, edge_middle, seconds=20))
    ).transitions == 1
    assert len(await geo.alerts(polygon_vehicle, geofence_id=square.id)) == 3  # enter, exit, enter


@pytest.mark.asyncio
async def test_vehicle_specific_and_fleet_wide_geofences(
    geo: GeoTracker, evaluator: GeofenceEvaluator
) -> None:
    owner, stranger = await geo.vehicle(), await geo.vehicle()
    fleet_wide = await geo.circle(500)
    private = await geo.circle(500, vehicle_id=str(owner))
    inside = offset(geo.anchor, 0, 100)

    await evaluator.evaluate(make_event(owner, inside, seconds=0))
    await evaluator.evaluate(make_event(stranger, inside, seconds=0))

    owner_geofences = {alert.geofence_id for alert in await geo.alerts(owner)}
    stranger_geofences = {alert.geofence_id for alert in await geo.alerts(stranger)}
    assert owner_geofences == {fleet_wide.id, private.id}
    assert stranger_geofences == {fleet_wide.id}


@pytest.mark.asyncio
async def test_a_redelivered_event_raises_no_second_alert(
    geo: GeoTracker, evaluator: GeofenceEvaluator
) -> None:
    vehicle_id = await geo.vehicle()
    zone = await geo.circle(500)
    event = make_event(vehicle_id, offset(geo.anchor, 0, 50), seconds=0)

    first = await evaluator.evaluate(event)
    second = await evaluator.evaluate(event)
    third = await evaluator.evaluate(event)

    assert (first.alerts_created, second.alerts_created, third.alerts_created) == (1, 0, 0)
    assert (second.duplicates, third.duplicates) == (1, 1)
    assert len(await geo.alerts(vehicle_id, geofence_id=zone.id)) == 1


@pytest.mark.asyncio
async def test_concurrent_evaluations_of_one_event_raise_exactly_one_alert(
    geo: GeoTracker, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    vehicle_id = await geo.vehicle()
    zone = await geo.circle(500)
    event = make_event(vehicle_id, offset(geo.anchor, 0, 50), seconds=0)
    evaluators = [GeofenceEvaluator(db_session_factory, cache_ttl_seconds=0) for _ in range(8)]

    results = await asyncio.gather(*(evaluator.evaluate(event) for evaluator in evaluators))

    assert sum(result.alerts_created for result in results) == 1
    assert sum(result.duplicates for result in results) == 7
    assert len(await geo.alerts(vehicle_id, geofence_id=zone.id)) == 1


@pytest.mark.asyncio
async def test_concurrent_events_of_one_vehicle_are_serialised(
    geo: GeoTracker, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """Two different events racing on the same state row never lose an update."""
    vehicle_id = await geo.vehicle()
    zone = await geo.circle(500)
    inside = make_event(vehicle_id, offset(geo.anchor, 0, 10), seconds=0)
    still_inside = make_event(vehicle_id, offset(geo.anchor, 0, 20), seconds=5)
    evaluators = [GeofenceEvaluator(db_session_factory, cache_ttl_seconds=0) for _ in range(2)]

    await asyncio.gather(evaluators[0].evaluate(inside), evaluators[1].evaluate(still_inside))

    state = await geo.state(zone.id, vehicle_id)
    assert state is not None
    # Whichever order the lock was granted in, the newest event ends up recorded
    # and exactly one enter alert exists.
    assert state.last_event_id == still_inside.event_id
    assert state.zone_state is ZoneState.INSIDE
    assert len(await geo.alerts(vehicle_id, geofence_id=zone.id)) == 1


@pytest.mark.asyncio
async def test_a_late_event_does_not_flip_the_state_or_alert(
    geo: GeoTracker, evaluator: GeofenceEvaluator
) -> None:
    vehicle_id = await geo.vehicle()
    zone = await geo.circle(500)
    await evaluator.evaluate(make_event(vehicle_id, offset(geo.anchor, 0, 10), seconds=100))

    late_outside = await evaluator.evaluate(
        make_event(vehicle_id, offset(geo.anchor, 0, 5000), seconds=50)
    )

    assert late_outside.out_of_order == 1 and late_outside.transitions == 0
    state = await geo.state(zone.id, vehicle_id)
    assert state is not None and state.zone_state is ZoneState.INSIDE
    assert [a.type for a in await geo.alerts(vehicle_id, geofence_id=zone.id)] == [
        AlertType.GEOFENCE_ENTER
    ]


@pytest.mark.asyncio
async def test_dwell_time_delays_the_alert_and_flapping_raises_none(
    geo: GeoTracker, evaluator: GeofenceEvaluator
) -> None:
    vehicle_id = await geo.vehicle()
    zone = await geo.circle(500, dwell_seconds=30)
    inside, outside = offset(geo.anchor, 0, 10), offset(geo.anchor, 0, 5000)

    async def feed(point: tuple[float, float], seconds: int) -> int:
        return (
            await evaluator.evaluate(make_event(vehicle_id, point, seconds=seconds))
        ).transitions

    # Flapping: in, out, in, out within the dwell -> nothing.
    assert [await feed(inside, 0), await feed(outside, 10), await feed(inside, 20)] == [0, 0, 0]
    assert await geo.alerts(vehicle_id) == []
    state = await geo.state(zone.id, vehicle_id)
    assert state is not None and state.pending_state is ZoneState.INSIDE

    # Stays inside: confirmed once 30 s have passed since the *last* entry (t=20).
    assert await feed(inside, 49) == 0
    assert await feed(inside, 50) == 1
    (alert,) = await geo.alerts(vehicle_id)
    assert alert.type is AlertType.GEOFENCE_ENTER
    assert alert.details["first_seen_at"].startswith("2026-06-01T12:00:20")
    assert alert.details["dwell_seconds"] == 30


@pytest.mark.asyncio
async def test_alert_and_state_commit_together(
    geo: GeoTracker,
    evaluator: GeofenceEvaluator,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """If the alert cannot be written the state must not advance (and vice versa)."""
    vehicle_id = await geo.vehicle()
    zone = await geo.circle(500)
    event = make_event(vehicle_id, offset(geo.anchor, 0, 10), seconds=0)
    real = AlertRepository.create_if_absent

    async def broken(self: AlertRepository, new: object) -> UUID | None:
        raise RuntimeError("database went away")

    monkeypatch.setattr(AlertRepository, "create_if_absent", broken)
    with pytest.raises(RuntimeError):
        await evaluator.evaluate(event)
    assert await geo.state(zone.id, vehicle_id) is None  # rolled back, baseline included
    assert await geo.alerts(vehicle_id) == []

    monkeypatch.setattr(AlertRepository, "create_if_absent", real)
    retry = await evaluator.evaluate(event)  # the consumer's redelivery
    assert retry.alerts_created == 1
    assert len(await geo.alerts(vehicle_id)) == 1


@pytest.mark.asyncio
async def test_deactivated_geofences_are_not_evaluated_and_activation_starts_clean(
    geo: GeoTracker,
    evaluator: GeofenceEvaluator,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    vehicle_id = await geo.vehicle()
    zone = await geo.circle(500)
    inside = offset(geo.anchor, 0, 10)
    await evaluator.evaluate(make_event(vehicle_id, inside, seconds=0))
    assert len(await geo.alerts(vehicle_id)) == 1

    async with db_session_factory() as session:
        await GeofenceService(session).deactivate(zone.id)
    skipped = await evaluator.evaluate(
        make_event(vehicle_id, offset(geo.anchor, 0, 9000), seconds=10)
    )
    assert skipped.evaluated == 0
    assert len(await geo.alerts(vehicle_id)) == 1  # no exit for a deactivated geofence

    async with db_session_factory() as session:
        await GeofenceService(session).activate(zone.id)
    assert await geo.state(zone.id, vehicle_id) is None  # stale state was dropped
    again = await evaluator.evaluate(make_event(vehicle_id, inside, seconds=20))
    assert again.transitions == 1  # a fresh enter, not a silent continuation


@pytest.mark.asyncio
async def test_a_stale_cache_cannot_evaluate_a_geofence_deactivated_meanwhile(
    geo: GeoTracker, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """Definitions may be cached, but 'is it still active' is checked in the transaction."""
    vehicle_id = await geo.vehicle()
    zone = await geo.circle(500)
    cached = GeofenceEvaluator(db_session_factory, cache_ttl_seconds=3600)
    await cached.evaluate(make_event(vehicle_id, offset(geo.anchor, 0, 5000), seconds=0))  # loads

    async with db_session_factory() as session:
        await GeofenceService(session).deactivate(zone.id)
    result = await cached.evaluate(make_event(vehicle_id, offset(geo.anchor, 0, 10), seconds=5))

    assert result.evaluated == 0 and result.transitions == 0
    assert await geo.alerts(vehicle_id) == []


@pytest.mark.asyncio
async def test_new_geofences_appear_after_the_cache_ttl(
    geo: GeoTracker, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    now = [1000.0]
    cache = GeofenceCache(db_session_factory, ttl_seconds=5, clock=lambda: now[0])
    evaluator = GeofenceEvaluator(db_session_factory, cache=cache)
    vehicle_id = await geo.vehicle()
    inside = offset(geo.anchor, 0, 10)
    await evaluator.evaluate(make_event(vehicle_id, inside, seconds=0))  # primes the cache

    await geo.circle(500)
    assert (await evaluator.evaluate(make_event(vehicle_id, inside, seconds=1))).evaluated == 0
    now[0] += 6  # ttl elapsed
    assert (await evaluator.evaluate(make_event(vehicle_id, inside, seconds=2))).transitions == 1


@pytest.mark.asyncio
async def test_unknown_vehicles_are_skipped_not_failed(
    geo: GeoTracker, evaluator: GeofenceEvaluator
) -> None:
    await geo.circle(500)

    result = await evaluator.evaluate(make_event(uuid4(), offset(geo.anchor, 0, 10), seconds=0))

    assert result.unknown_vehicle and result.evaluated == 0


@pytest.mark.asyncio
async def test_shipment_is_associated_only_when_it_exists(
    geo: GeoTracker,
    evaluator: GeofenceEvaluator,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    shipment_id = await create_shipment_record(db_session_factory)
    with_shipment, with_ghost = await geo.vehicle(), await geo.vehicle()
    await geo.circle(500)
    inside = offset(geo.anchor, 0, 10)

    await evaluator.evaluate(make_event(with_shipment, inside, seconds=0, shipment_id=shipment_id))
    await evaluator.evaluate(make_event(with_ghost, inside, seconds=0, shipment_id=uuid4()))

    (linked,) = await geo.alerts(with_shipment)
    (unlinked,) = await geo.alerts(with_ghost)
    assert linked.shipment_id == shipment_id
    assert unlinked.shipment_id is None  # alert still raised; no foreign-key failure


@pytest.mark.asyncio
async def test_alert_history_starts_with_a_system_entry(
    geo: GeoTracker,
    evaluator: GeofenceEvaluator,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    vehicle_id = await geo.vehicle()
    await geo.circle(500)
    await evaluator.evaluate(make_event(vehicle_id, offset(geo.anchor, 0, 10), seconds=0))

    (alert,) = await geo.alerts(vehicle_id)
    async with db_session_factory() as session:
        history = (
            (
                await session.execute(
                    select(AlertTransition).where(AlertTransition.alert_id == alert.id)
                )
            )
            .scalars()
            .all()
        )
    assert [(h.from_status, h.to_status, h.actor) for h in history] == [
        (None, AlertStatus.OPEN, "system")
    ]


@pytest.mark.asyncio
async def test_updating_the_geometry_resets_state_and_deleting_keeps_alerts(
    geo: GeoTracker,
    evaluator: GeofenceEvaluator,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    vehicle_id = await geo.vehicle()
    zone = await geo.circle(500)
    inside = offset(geo.anchor, 0, 10)
    await evaluator.evaluate(make_event(vehicle_id, inside, seconds=0))

    async with db_session_factory() as session:
        moved = await GeofenceService(session).update(
            zone.id,
            GeofenceUpdate.model_validate(
                {
                    "shape": "circle",
                    "center_latitude": offset(geo.anchor, 10_000, 0)[0],
                    "center_longitude": geo.anchor[1],
                    "radius_meters": 500,
                }
            ),
        )
    assert moved.center_latitude != zone.center_latitude
    assert await geo.state(zone.id, vehicle_id) is None  # the old state no longer applies

    async with db_session_factory() as session:
        await GeofenceService(session).delete(zone.id)
        remaining = (
            (await session.execute(select(Alert).where(Alert.vehicle_id == vehicle_id)))
            .scalars()
            .all()
        )
    assert len(remaining) == 1 and remaining[0].geofence_id is None  # history survives
    async with db_session_factory() as session:
        orphans = await session.scalar(
            text("SELECT count(*) FROM geofence_vehicle_states WHERE geofence_id = :g"),
            {"g": zone.id},
        )
    assert orphans == 0
