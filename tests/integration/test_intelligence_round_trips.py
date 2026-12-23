"""Database round trips of the intelligence engine, and the semantics they must keep.

The engine is bound by round trips to PostgreSQL, not by its decisions
(see docs/reliability.md). These tests pin the per-event statement budget:

* a duplicate or late event costs one locking read;
* a steady-state event never re-runs the create-if-absent upserts, and reads
  its shipment, the assignment that attributes it and the shipment's active
  route revision in a single statement.

They also pin the attribution and routing rules that the combined statement
must preserve: an assignment that covered the fix always wins over a shipment
the device declares, and a re-planned route is used from the next event.
"""

import re
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import timedelta
from typing import Any
from uuid import UUID, uuid4

import pytest
from sqlalchemy import event, select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from app.core.config import Settings
from app.models import RouteRevision
from app.models.enums import ShipmentStatus
from app.services.intelligence.config import IntelligenceConfig
from app.services.intelligence.engine import IntelligenceEngine, IntelligenceOutcome
from tests.integration.intelligence_support import BASE, IntelTracker, gps, offset

pytestmark = pytest.mark.integration

CONFIG = IntelligenceConfig.from_settings(Settings(_env_file=None))


@contextmanager
def statements(factory: async_sessionmaker[AsyncSession]) -> Iterator[list[str]]:
    """Collect the SQL statements sent to PostgreSQL while the block runs."""
    engine: AsyncEngine = factory.kw["bind"]
    seen: list[str] = []

    def record(*args: Any) -> None:
        seen.append(re.sub(r"\s+", " ", args[2]).strip())

    event.listen(engine.sync_engine, "before_cursor_execute", record)
    try:
        yield seen
    finally:
        event.remove(engine.sync_engine, "before_cursor_execute", record)


def starting(seen: list[str], prefix: str) -> list[str]:
    return [sql for sql in seen if sql.startswith(prefix)]


async def revision_of(factory: async_sessionmaker[AsyncSession], route_id: UUID) -> UUID:
    async with factory() as session:
        return (
            await session.execute(
                select(RouteRevision.id).where(RouteRevision.route_id == route_id)
            )
        ).scalar_one()


# ---------------------------------------------------------------------------
# statement budget
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_a_duplicate_or_late_event_costs_one_locking_read(
    intel: IntelTracker, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    vehicle = await intel.vehicle()
    engine = IntelligenceEngine(db_session_factory, CONFIG)
    events = [gps(vehicle, intel.anchor, seconds=60 * i, speed=0.0) for i in range(3)]
    for item in events:
        assert (await engine.evaluate(item)).outcome is IntelligenceOutcome.APPLIED

    with statements(db_session_factory) as duplicate:
        result = await engine.evaluate(events[-1])
    assert result.outcome is IntelligenceOutcome.DUPLICATE
    with statements(db_session_factory) as late:
        result = await engine.evaluate(events[0])
    assert result.outcome is IntelligenceOutcome.OUT_OF_ORDER

    for seen in (duplicate, late):
        assert len(seen) == 1, seen
        assert seen[0].startswith("SELECT vehicle_movement.")
        assert seen[0].endswith("FOR UPDATE")


@pytest.mark.asyncio
async def test_a_steady_state_event_reads_its_context_once_and_upserts_nothing(
    intel: IntelTracker, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    vehicle = await intel.vehicle()
    origin = intel.anchor
    destination = offset(origin, 0, 30_000)
    shipment = await intel.shipment(
        origin=origin, destination=destination, latest=BASE + timedelta(hours=6)
    )
    await intel.assign(vehicle, shipment)
    await intel.route([origin, offset(origin, 5_000, 15_000), destination], assign_to=shipment)
    engine = IntelligenceEngine(db_session_factory, CONFIG)
    # Parked at the depot: no trip or stop transitions, a stable delay status.
    for second in (0, 60):
        await engine.evaluate(gps(vehicle, origin, seconds=second, speed=0.0))

    with statements(db_session_factory) as seen:
        result = await engine.evaluate(gps(vehicle, origin, seconds=120, speed=0.0))

    assert result.outcome is IntelligenceOutcome.APPLIED and result.shipment_id == shipment
    assert starting(seen, "INSERT INTO vehicle_movement") == []
    assert starting(seen, "INSERT INTO shipment_intelligence") == []
    (context,) = [sql for sql in seen if "vehicle_assignments" in sql]
    assert context.startswith("SELECT shipments.")
    assert "shipment_route_assignments.route_revision_id" in context
    assert [sql for sql in seen if "shipment_route_assignments" in sql] == [context]
    assert [sql for sql in seen if "FROM route_revisions" in sql] == []  # geometry is cached
    # ETA events are written only on a real change; everything else is fixed.
    core = [sql for sql in seen if not sql.startswith("INSERT INTO intelligence_events")]
    assert len(core) == 5, core
    assert len(starting(core, "SELECT vehicle_movement.")) == 1
    assert len(starting(core, "SELECT shipment_intelligence.")) == 1
    assert len(starting(core, "UPDATE vehicle_movement")) == 1
    assert len(starting(core, "UPDATE shipment_intelligence")) == 1


@pytest.mark.asyncio
async def test_the_first_event_creates_the_movement_row_and_an_unknown_vehicle_none(
    intel: IntelTracker, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    vehicle = await intel.vehicle()
    engine = IntelligenceEngine(db_session_factory, CONFIG)
    assert await intel.movement(vehicle) is None

    result = await engine.evaluate(gps(vehicle, intel.anchor, seconds=0, speed=0.0))

    assert result.outcome is IntelligenceOutcome.APPLIED
    movement = await intel.movement(vehicle)
    assert movement is not None and movement.last_recorded_at == BASE

    stranger = uuid4()
    unknown = await engine.evaluate(gps(stranger, intel.anchor, seconds=0, speed=0.0))
    assert unknown.outcome is IntelligenceOutcome.UNKNOWN_VEHICLE
    assert await intel.movement(stranger) is None


# ---------------------------------------------------------------------------
# attribution and routing rules the combined read must keep
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_an_assignment_covering_the_fix_wins_over_a_declared_shipment(
    intel: IntelTracker, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    vehicle = await intel.vehicle()
    covered = await intel.shipment(latest=BASE + timedelta(hours=3))
    current = await intel.shipment(latest=BASE + timedelta(hours=3))
    # The fix (BASE + 10 min) falls in the first assignment; the device was
    # reassigned to `current` an hour later and uploads the buffered fix with
    # the shipment id it carries now.
    await intel.assign(
        vehicle, covered, assigned_at=BASE - timedelta(hours=1), ended_at=BASE + timedelta(hours=1)
    )
    await intel.assign(vehicle, current, assigned_at=BASE + timedelta(hours=1))
    engine = IntelligenceEngine(db_session_factory, CONFIG)

    result = await engine.evaluate(
        gps(vehicle, intel.anchor, seconds=600, speed=30, shipment_id=current)
    )

    assert result.shipment_id == covered
    assert await intel.intelligence(current) is None


@pytest.mark.asyncio
async def test_a_covering_assignment_of_a_closed_shipment_attributes_nothing(
    intel: IntelTracker, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    vehicle = await intel.vehicle()
    closed = await intel.shipment(status=ShipmentStatus.DELIVERED)
    current = await intel.shipment(latest=BASE + timedelta(hours=3))
    await intel.assign(
        vehicle, closed, assigned_at=BASE - timedelta(hours=1), ended_at=BASE + timedelta(hours=1)
    )
    await intel.assign(vehicle, current, assigned_at=BASE + timedelta(hours=1))
    engine = IntelligenceEngine(db_session_factory, CONFIG)

    result = await engine.evaluate(
        gps(vehicle, intel.anchor, seconds=600, speed=30, shipment_id=current)
    )

    # The covering assignment decides; the declared shipment is not a fallback.
    assert result.outcome is IntelligenceOutcome.APPLIED
    assert result.shipment_id is None
    assert await intel.intelligence(closed) is None
    assert await intel.intelligence(current) is None


@pytest.mark.asyncio
async def test_a_replanned_route_is_used_from_the_next_event(
    intel: IntelTracker, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    vehicle = await intel.vehicle()
    origin = intel.anchor
    destination = offset(origin, 0, 30_000)
    shipment = await intel.shipment(
        origin=origin, destination=destination, latest=BASE + timedelta(hours=6)
    )
    await intel.assign(vehicle, shipment)
    first = await intel.route(
        [origin, offset(origin, 8_000, 15_000), destination], assign_to=shipment
    )
    engine = IntelligenceEngine(db_session_factory, CONFIG)
    await engine.evaluate(gps(vehicle, origin, seconds=0, speed=0.0))
    row = await intel.intelligence(shipment)
    assert row is not None and row.route_revision_id == await revision_of(db_session_factory, first)

    second = await intel.route(
        [origin, offset(origin, -8_000, 15_000), destination], assign_to=shipment
    )
    await engine.evaluate(gps(vehicle, origin, seconds=60, speed=0.0))

    row = await intel.intelligence(shipment)
    assert row is not None and row.route_revision_id == await revision_of(
        db_session_factory, second
    )
    assert row.route_kind == "planned_route"
