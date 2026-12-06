"""PostgreSQL tests for ``GpsTelemetryRepository.list_replay_batch``.

These pin the query semantics the replay worker depends on: tuple ordering, a
strict ``(recorded_at, event_id)`` cursor, inclusive time bounds, filters and
argument validation, plus the index that serves unfiltered replay. Worker-level
behaviour lives in ``test_gps_replay.py``.

Run with a migrated database::

    docker compose up -d postgres
    alembic upgrade head
    pytest -m integration tests/integration/test_gps_telemetry_replay.py
"""

from datetime import UTC, datetime, timedelta
from uuid import UUID

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.repositories.gps_telemetry import GpsTelemetryRepository
from tests.integration.conftest import SeedRows
from tests.integration.db_helpers import (
    create_shipment_record,
    create_vehicle_record,
    make_telemetry_row,
    ordered_event_ids,
)

pytestmark = pytest.mark.integration

BASE = datetime(2099, 2, 1, 12, 0, tzinfo=UTC)


async def list_batch(
    session: AsyncSession,
    *,
    vehicle_id: UUID | None = None,
    shipment_id: UUID | None = None,
    start: datetime | None = None,
    end: datetime | None = None,
    after_recorded_at: datetime | None = None,
    after_event_id: UUID | None = None,
    limit: int = 10,
) -> list[UUID]:
    rows = await GpsTelemetryRepository(session).list_replay_batch(
        vehicle_id=vehicle_id,
        shipment_id=shipment_id,
        start=start,
        end=end,
        after_recorded_at=after_recorded_at,
        after_event_id=after_event_id,
        limit=limit,
    )
    return [row.event_id for row in rows]


@pytest.mark.asyncio
async def test_orders_ties_by_event_id_and_cursor_is_strict(
    db_session_factory: async_sessionmaker[AsyncSession],
    seed_rows: SeedRows,
) -> None:
    vehicle_id = await create_vehicle_record(db_session_factory)
    event_ids = ordered_event_ids(4)
    times = [BASE, BASE, BASE + timedelta(seconds=1), BASE + timedelta(seconds=1)]
    # Insert out of order to prove ordering does not depend on insertion order.
    await seed_rows(
        [
            make_telemetry_row(vehicle_id, event_id=event_id, recorded_at=recorded_at)
            for event_id, recorded_at in reversed(list(zip(event_ids, times, strict=True)))
        ]
    )

    async with db_session_factory() as session:
        first = await list_batch(session, vehicle_id=vehicle_id, limit=3)
        assert first == event_ids[:3]

        # The cursor sits on an equal-timestamp boundary: a strict tuple
        # comparison continues with event_ids[3] and never repeats event_ids[2].
        second = await list_batch(
            session,
            vehicle_id=vehicle_id,
            after_recorded_at=times[2],
            after_event_id=first[-1],
            limit=3,
        )
        assert second == [event_ids[3]]

        assert (
            await list_batch(
                session,
                vehicle_id=vehicle_id,
                after_recorded_at=times[3],
                after_event_id=event_ids[3],
            )
            == []
        )


@pytest.mark.asyncio
async def test_time_bounds_are_inclusive(
    db_session_factory: async_sessionmaker[AsyncSession],
    seed_rows: SeedRows,
) -> None:
    vehicle_id = await create_vehicle_record(db_session_factory)
    event_ids = ordered_event_ids(5)
    times = [BASE + timedelta(seconds=index) for index in range(5)]
    await seed_rows(
        [
            make_telemetry_row(vehicle_id, event_id=event_id, recorded_at=recorded_at)
            for event_id, recorded_at in zip(event_ids, times, strict=True)
        ]
    )

    async with db_session_factory() as session:
        rows = await list_batch(session, vehicle_id=vehicle_id, start=times[1], end=times[3])

    assert rows == event_ids[1:4]


@pytest.mark.asyncio
async def test_vehicle_and_shipment_filters(
    db_session_factory: async_sessionmaker[AsyncSession],
    seed_rows: SeedRows,
) -> None:
    first_vehicle = await create_vehicle_record(db_session_factory)
    second_vehicle = await create_vehicle_record(db_session_factory)
    shipment_id = await create_shipment_record(db_session_factory)
    other_shipment_id = await create_shipment_record(db_session_factory)
    event_ids = ordered_event_ids(4)
    layout = [
        (first_vehicle, shipment_id),
        (second_vehicle, shipment_id),
        (first_vehicle, other_shipment_id),
        (second_vehicle, other_shipment_id),
    ]
    await seed_rows(
        [
            make_telemetry_row(
                vehicle,
                event_id=event_ids[index],
                recorded_at=BASE + timedelta(seconds=index),
                shipment_id=shipment,
            )
            for index, (vehicle, shipment) in enumerate(layout)
        ]
    )

    async with db_session_factory() as session:
        by_vehicle = await list_batch(session, vehicle_id=first_vehicle)
        by_shipment = await list_batch(session, shipment_id=shipment_id)
        by_both = await list_batch(session, vehicle_id=first_vehicle, shipment_id=shipment_id)

    assert by_vehicle == [event_ids[0], event_ids[2]]
    assert by_shipment == [event_ids[0], event_ids[1]]
    assert by_both == [event_ids[0]]


@pytest.mark.asyncio
@pytest.mark.parametrize("limit", [0, -1])
async def test_rejects_a_non_positive_limit(
    db_session_factory: async_sessionmaker[AsyncSession],
    limit: int,
) -> None:
    async with db_session_factory() as session:
        with pytest.raises(ValueError, match="limit"):
            await list_batch(session, limit=limit)


@pytest.mark.asyncio
async def test_rejects_a_half_specified_cursor(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    async with db_session_factory() as session:
        with pytest.raises(ValueError, match="together"):
            await list_batch(session, after_recorded_at=BASE)
        with pytest.raises(ValueError, match="together"):
            await list_batch(session, after_event_id=ordered_event_ids(1)[0])


@pytest.mark.asyncio
async def test_unfiltered_replay_has_a_matching_index(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """The migration must provide the index that unfiltered replay orders by."""
    async with db_session_factory() as session:
        result = await session.execute(
            text(
                "SELECT indexdef FROM pg_indexes "
                "WHERE tablename = 'gps_telemetry' "
                "AND indexname = 'ix_gps_telemetry_recorded_at_event_id'"
            )
        )
        definition: str = result.scalar_one()

    assert "(recorded_at, event_id)" in definition
