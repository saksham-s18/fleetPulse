"""Route-deviation detection against real PostgreSQL.

The route is a great-circle segment 40 km long near a random remote anchor; an
"on route" point is within ~150 m of it, "off route" points are 1.5-3 km away.
"""

from uuid import UUID

import pytest
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.models.enums import AlertSeverity, AlertStatus, AlertType, ShipmentStatus
from app.models.shipment import Shipment
from app.repositories.alert import SYSTEM_ACTOR
from app.schemas.alert import AlertAction
from app.services.alert import AlertService
from app.services.geometry import Point
from app.services.route_deviation import (
    DeviationOutcome,
    RouteDeviationConfig,
    RouteDeviationEvaluator,
)
from tests.integration.geo_support import GeoTracker, make_event, offset

pytestmark = pytest.mark.integration

THRESHOLD = 1000.0


def evaluator_for(
    factory: async_sessionmaker[AsyncSession], *, consecutive: int = 1, enabled: bool = True
) -> RouteDeviationEvaluator:
    return RouteDeviationEvaluator(
        factory,
        RouteDeviationConfig(
            enabled=enabled,
            threshold_meters=THRESHOLD,
            min_consecutive_events=consecutive,
            clear_ratio=0.8,
        ),
        cache_ttl_seconds=0,
    )


async def route(geo: GeoTracker, status: ShipmentStatus = ShipmentStatus.IN_TRANSIT) -> UUID:
    origin, destination = offset(geo.anchor, 0, -20_000), offset(geo.anchor, 0, 20_000)
    return await geo.shipment(origin, destination, status=status)


def on_route(geo: GeoTracker, east: float = 0.0) -> Point:
    return offset(geo.anchor, 100, east)


def off_route(geo: GeoTracker, north: float = 1500.0, east: float = 0.0) -> Point:
    return offset(geo.anchor, north, east)


@pytest.mark.asyncio
async def test_an_off_route_event_raises_a_deviation_alert_with_context(
    geo: GeoTracker, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    vehicle_id, shipment_id = await geo.vehicle(), await route(geo)
    evaluator = evaluator_for(db_session_factory)
    event = make_event(vehicle_id, off_route(geo, 1500), seconds=0, shipment_id=shipment_id)

    result = await evaluator.evaluate(event)

    assert result.outcome is DeviationOutcome.ALERT and result.alert_created
    assert 1300 < (result.deviation_meters or 0) < 1700
    (alert,) = await geo.alerts(vehicle_id)
    assert alert.type is AlertType.ROUTE_DEVIATION
    assert alert.severity is AlertSeverity.WARNING  # below 2x the threshold
    assert alert.shipment_id == shipment_id and alert.event_id == event.event_id
    assert alert.status is AlertStatus.OPEN
    assert alert.details["threshold_meters"] == THRESHOLD
    assert alert.details["deviation_meters"] > THRESHOLD
    assert len(alert.details["origin"]) == 2


@pytest.mark.asyncio
async def test_a_far_deviation_is_critical(
    geo: GeoTracker, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    vehicle_id, shipment_id = await geo.vehicle(), await route(geo)

    await evaluator_for(db_session_factory).evaluate(
        make_event(vehicle_id, off_route(geo, 3500), seconds=0, shipment_id=shipment_id)
    )

    (alert,) = await geo.alerts(vehicle_id)
    assert alert.severity is AlertSeverity.CRITICAL


@pytest.mark.asyncio
async def test_on_route_and_in_between_events_raise_nothing(
    geo: GeoTracker, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    vehicle_id, shipment_id = await geo.vehicle(), await route(geo)
    evaluator = evaluator_for(db_session_factory)

    on = await evaluator.evaluate(
        make_event(vehicle_id, on_route(geo), seconds=0, shipment_id=shipment_id)
    )
    # Between 0.8 x and 1.0 x the threshold the vehicle is neither back on route nor deviating.
    between = await evaluator.evaluate(
        make_event(vehicle_id, off_route(geo, 900), seconds=10, shipment_id=shipment_id)
    )

    assert on.outcome is DeviationOutcome.ON_ROUTE
    assert between.outcome is DeviationOutcome.NEUTRAL
    assert await geo.alerts(vehicle_id) == []


@pytest.mark.asyncio
async def test_consecutive_events_are_required_from_persisted_history(
    geo: GeoTracker, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    vehicle_id, shipment_id = await geo.vehicle(), await route(geo)
    evaluator = evaluator_for(db_session_factory, consecutive=3)

    async def evaluate(seconds: int, point: tuple[float, float]) -> DeviationOutcome:
        await geo.telemetry(vehicle_id, point, seconds=seconds, shipment_id=shipment_id)
        event = make_event(vehicle_id, point, seconds=seconds, shipment_id=shipment_id)
        return (await evaluator.evaluate(event)).outcome

    # The very first off-route event has no history yet; the second has only one prior.
    assert await evaluate(0, off_route(geo)) is DeviationOutcome.PENDING
    assert await evaluate(10, off_route(geo)) is DeviationOutcome.PENDING
    assert await geo.alerts(vehicle_id) == []
    # An on-route observation in between resets the streak.
    assert await evaluate(20, on_route(geo)) is DeviationOutcome.ON_ROUTE
    assert await evaluate(30, off_route(geo)) is DeviationOutcome.PENDING
    assert await evaluate(40, off_route(geo)) is DeviationOutcome.PENDING
    # Three in a row: this one raises the alert.
    assert await evaluate(50, off_route(geo)) is DeviationOutcome.ALERT
    assert len(await geo.alerts(vehicle_id)) == 1


@pytest.mark.asyncio
async def test_reprocessing_an_event_and_repeated_deviation_keep_one_unresolved_alert(
    geo: GeoTracker, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    vehicle_id, shipment_id = await geo.vehicle(), await route(geo)
    evaluator = evaluator_for(db_session_factory)
    first = make_event(vehicle_id, off_route(geo), seconds=0, shipment_id=shipment_id)

    created = await evaluator.evaluate(first)
    redelivered = await evaluator.evaluate(first)
    next_off_route = await evaluator.evaluate(
        make_event(vehicle_id, off_route(geo, 1600), seconds=10, shipment_id=shipment_id)
    )

    assert created.alert_created
    assert not redelivered.alert_created  # same dedupe key
    assert next_off_route.outcome is DeviationOutcome.ALERT and not next_off_route.alert_created
    assert len(await geo.alerts(vehicle_id)) == 1  # still a single unresolved alert


@pytest.mark.asyncio
async def test_returning_to_the_route_resolves_the_alert_with_hysteresis(
    geo: GeoTracker, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    vehicle_id, shipment_id = await geo.vehicle(), await route(geo)
    evaluator = evaluator_for(db_session_factory)
    await evaluator.evaluate(
        make_event(vehicle_id, off_route(geo), seconds=0, shipment_id=shipment_id)
    )

    still_between = await evaluator.evaluate(
        make_event(vehicle_id, off_route(geo, 900), seconds=10, shipment_id=shipment_id)
    )
    back = await evaluator.evaluate(
        make_event(vehicle_id, on_route(geo), seconds=20, shipment_id=shipment_id)
    )

    assert still_between.resolved == 0
    assert back.outcome is DeviationOutcome.ON_ROUTE and back.resolved == 1
    (alert,) = await geo.alerts(vehicle_id)
    assert alert.status is AlertStatus.RESOLVED
    assert alert.resolved_by == SYSTEM_ACTOR and "back on its route" in (
        alert.resolution_note or ""
    )

    # A new deviation afterwards raises a fresh alert (the previous one is closed).
    again = await evaluator.evaluate(
        make_event(vehicle_id, off_route(geo), seconds=30, shipment_id=shipment_id)
    )
    assert again.alert_created
    assert len(await geo.alerts(vehicle_id)) == 2


@pytest.mark.asyncio
async def test_manual_resolution_while_still_off_route_retriggers_on_the_next_event(
    geo: GeoTracker, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    vehicle_id, shipment_id = await geo.vehicle(), await route(geo)
    evaluator = evaluator_for(db_session_factory)
    await evaluator.evaluate(
        make_event(vehicle_id, off_route(geo), seconds=0, shipment_id=shipment_id)
    )
    (alert,) = await geo.alerts(vehicle_id)
    async with db_session_factory() as session:
        await AlertService(session).resolve(alert.id, AlertAction(actor="dispatcher"))

    retrigger = await evaluator.evaluate(
        make_event(vehicle_id, off_route(geo), seconds=10, shipment_id=shipment_id)
    )

    assert retrigger.alert_created
    statuses = sorted(a.status.value for a in await geo.alerts(vehicle_id))
    assert statuses == ["open", "resolved"]


@pytest.mark.asyncio
async def test_a_late_on_route_event_does_not_close_a_newer_alert(
    geo: GeoTracker, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    vehicle_id, shipment_id = await geo.vehicle(), await route(geo)
    evaluator = evaluator_for(db_session_factory)
    await evaluator.evaluate(
        make_event(vehicle_id, off_route(geo), seconds=100, shipment_id=shipment_id)
    )

    late = await evaluator.evaluate(
        make_event(vehicle_id, on_route(geo), seconds=50, shipment_id=shipment_id)
    )

    assert late.resolved == 0
    assert [a.status for a in await geo.alerts(vehicle_id)] == [AlertStatus.OPEN]


@pytest.mark.asyncio
async def test_a_late_off_route_event_is_ignored_once_newer_data_exists(
    geo: GeoTracker, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    vehicle_id, shipment_id = await geo.vehicle(), await route(geo)
    await geo.telemetry(vehicle_id, on_route(geo), seconds=100, shipment_id=shipment_id)

    result = await evaluator_for(db_session_factory).evaluate(
        make_event(vehicle_id, off_route(geo), seconds=50, shipment_id=shipment_id)
    )

    assert result.outcome is DeviationOutcome.STALE
    assert await geo.alerts(vehicle_id) == []


@pytest.mark.asyncio
async def test_events_that_cannot_be_judged_are_skipped(
    geo: GeoTracker, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    vehicle_id = await geo.vehicle()
    evaluator = evaluator_for(db_session_factory)
    delivered = await route(geo, ShipmentStatus.DELIVERED)
    in_transit = await route(geo)

    no_shipment = await evaluator.evaluate(make_event(vehicle_id, off_route(geo), seconds=0))
    not_in_transit = await evaluator.evaluate(
        make_event(vehicle_id, off_route(geo), seconds=1, shipment_id=delivered)
    )
    disabled = await evaluator_for(db_session_factory, enabled=False).evaluate(
        make_event(vehicle_id, off_route(geo), seconds=2, shipment_id=in_transit)
    )

    assert {r.outcome for r in (no_shipment, not_in_transit, disabled)} == {
        DeviationOutcome.SKIPPED
    }
    assert await geo.alerts(vehicle_id) == []


@pytest.mark.asyncio
async def test_alert_is_closed_when_the_shipment_leaves_transit(
    geo: GeoTracker, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    vehicle_id, shipment_id = await geo.vehicle(), await route(geo)
    evaluator = evaluator_for(db_session_factory)
    await evaluator.evaluate(
        make_event(vehicle_id, off_route(geo), seconds=0, shipment_id=shipment_id)
    )
    async with db_session_factory() as session:
        shipment = await session.get(Shipment, shipment_id)
        assert shipment is not None
        shipment.status = ShipmentStatus.DELIVERED
        await session.commit()

    result = await evaluator.evaluate(
        make_event(vehicle_id, off_route(geo), seconds=10, shipment_id=shipment_id)
    )

    assert result.outcome is DeviationOutcome.SKIPPED and result.resolved == 1
    (alert,) = await geo.alerts(vehicle_id)
    assert alert.status is AlertStatus.RESOLVED
    assert "no longer in transit" in (alert.resolution_note or "")
