"""Integration tests for durable GPS history queries and REST endpoints.

These tests use a real PostgreSQL database and a FastAPI client. Redis is
disabled for the suite (see ``tests/conftest.py``), which also proves that
historical reads never depend on the live-location projection.

Run with a migrated database::

    docker compose up -d postgres
    alembic upgrade head
    pytest -m integration
"""

from collections.abc import AsyncIterator, Sequence
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

import pytest
import pytest_asyncio
from fastapi.testclient import TestClient
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import get_settings
from app.models import GpsTelemetry, Shipment, ShipmentStatus, StatusChange, VehicleAssignment
from app.repositories.gps_telemetry import GpsTelemetryRepository
from tests.integration.db_helpers import (
    create_assignment_record,
    create_shipment_record,
    create_vehicle_record,
)

pytestmark = pytest.mark.integration

BASE = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)


@pytest_asyncio.fixture
async def session_factory(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> AsyncIterator[async_sessionmaker[AsyncSession]]:
    """Alias the shared PostgreSQL session factory for readability."""
    yield db_session_factory


def make_row(
    vehicle_id: UUID,
    *,
    recorded_at: datetime,
    event_id: UUID | None = None,
    shipment_id: UUID | None = None,
    speed_kmh: float = 42.5,
    heading: float | None = 90.0,
    schema_version: str = "1.0",
) -> GpsTelemetry:
    """Build one telemetry row without inserting it."""
    return GpsTelemetry(
        event_id=event_id or uuid4(),
        vehicle_id=vehicle_id,
        shipment_id=shipment_id,
        latitude=52.520008,
        longitude=13.404954,
        speed_kmh=speed_kmh,
        heading=heading,
        recorded_at=recorded_at,
        schema_version=schema_version,
    )


async def insert_rows(
    session_factory: async_sessionmaker[AsyncSession],
    rows: Sequence[GpsTelemetry],
) -> None:
    """Commit telemetry rows so the API sees them from its own session."""
    async with session_factory() as session:
        session.add_all(rows)
        await session.commit()


def vehicle_history_url(vehicle_id: UUID | str) -> str:
    return f"/api/v1/vehicles/{vehicle_id}/locations/history"


def shipment_history_url(shipment_id: UUID | str) -> str:
    return f"/api/v1/shipments/{shipment_id}/locations/history"


def item_ids(response: Any) -> list[str]:
    return [item["event_id"] for item in response.json()["items"]]


# ---------------------------------------------------------------------------
# Repository behaviour
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_repository_vehicle_history_filters_orders_and_counts(
    session_factory: async_sessionmaker[AsyncSession],
    session: AsyncSession,
) -> None:
    vehicle_id = await create_vehicle_record(session_factory)
    other_vehicle_id = await create_vehicle_record(session_factory)
    t0, t1, t2, t3 = (BASE + timedelta(minutes=offset) for offset in range(4))
    rows = [
        make_row(vehicle_id, recorded_at=t0),
        make_row(vehicle_id, recorded_at=t1),
        make_row(vehicle_id, recorded_at=t2),
        make_row(vehicle_id, recorded_at=t3),
        make_row(other_vehicle_id, recorded_at=t1),
    ]
    await insert_rows(session_factory, rows)
    repository = GpsTelemetryRepository(session)

    page, total = await repository.list_for_vehicle(
        vehicle_id,
        start=t1,
        end=t2,
        descending=False,
        offset=0,
        limit=10,
    )

    assert total == 2
    assert [row.recorded_at for row in page] == [t1, t2]
    assert all(row.vehicle_id == vehicle_id for row in page)


@pytest.mark.asyncio
async def test_repository_shipment_history_ignores_unassigned_events(
    session_factory: async_sessionmaker[AsyncSession],
    session: AsyncSession,
) -> None:
    vehicle_id = await create_vehicle_record(session_factory)
    shipment_id = await create_shipment_record(session_factory)
    other_shipment_id = await create_shipment_record(session_factory)
    t0, t1, t2 = (BASE + timedelta(minutes=offset) for offset in range(3))
    included = [
        make_row(vehicle_id, recorded_at=t0, shipment_id=shipment_id),
        make_row(vehicle_id, recorded_at=t2, shipment_id=shipment_id),
    ]
    await insert_rows(
        session_factory,
        [
            *included,
            make_row(vehicle_id, recorded_at=t1, shipment_id=other_shipment_id),
            make_row(vehicle_id, recorded_at=t1),
        ],
    )
    repository = GpsTelemetryRepository(session)

    page, total = await repository.list_for_shipment(
        shipment_id,
        start=None,
        end=None,
        descending=True,
        offset=0,
        limit=10,
    )

    assert total == 2
    assert [row.event_id for row in page] == [included[1].event_id, included[0].event_id]


# ---------------------------------------------------------------------------
# Endpoint behaviour
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_vehicle_history_returns_only_that_vehicles_events(
    client: TestClient,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    vehicle_id = await create_vehicle_record(session_factory)
    other_vehicle_id = await create_vehicle_record(session_factory)
    own = [
        make_row(vehicle_id, recorded_at=BASE),
        make_row(vehicle_id, recorded_at=BASE + timedelta(minutes=1)),
    ]
    await insert_rows(
        session_factory,
        [*own, make_row(other_vehicle_id, recorded_at=BASE)],
    )

    response = client.get(vehicle_history_url(vehicle_id))

    assert response.status_code == 200, response.text
    body = response.json()
    assert body["total"] == 2
    assert set(item_ids(response)) == {str(row.event_id) for row in own}
    assert {item["vehicle_id"] for item in body["items"]} == {str(vehicle_id)}


@pytest.mark.asyncio
async def test_shipment_history_returns_only_that_shipments_events(
    client: TestClient,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    vehicle_id = await create_vehicle_record(session_factory)
    shipment_id = await create_shipment_record(session_factory)
    other_shipment_id = await create_shipment_record(session_factory)
    own = [
        make_row(vehicle_id, recorded_at=BASE, shipment_id=shipment_id),
        make_row(
            vehicle_id,
            recorded_at=BASE + timedelta(minutes=1),
            shipment_id=shipment_id,
        ),
    ]
    await insert_rows(
        session_factory,
        [
            *own,
            make_row(vehicle_id, recorded_at=BASE, shipment_id=other_shipment_id),
            make_row(vehicle_id, recorded_at=BASE),
        ],
    )

    response = client.get(shipment_history_url(shipment_id))

    assert response.status_code == 200, response.text
    body = response.json()
    assert body["total"] == 2
    assert set(item_ids(response)) == {str(row.event_id) for row in own}
    assert {item["shipment_id"] for item in body["items"]} == {str(shipment_id)}


async def carry(
    session_factory: async_sessionmaker[AsyncSession],
    shipment_id: UUID,
    vehicle_id: UUID,
    *,
    assigned: int,
    ended: int | None,
    started: int | None = None,
) -> None:
    """Assign the vehicle from and until minutes after BASE; the trip starts at ``started``."""
    await create_assignment_record(session_factory, vehicle_id, shipment_id, around=BASE)
    async with session_factory() as session:
        assignment = (
            await session.scalars(
                select(VehicleAssignment).where(
                    VehicleAssignment.shipment_id == shipment_id,
                    VehicleAssignment.vehicle_id == vehicle_id,
                )
            )
        ).one()
        assignment.assigned_at = BASE + timedelta(minutes=assigned)
        assignment.ended_at = None if ended is None else BASE + timedelta(minutes=ended)
        if started is not None:
            shipment = await session.get_one(Shipment, shipment_id)
            session.add(
                StatusChange(
                    organization_id=shipment.organization_id,
                    shipment_id=shipment_id,
                    from_status=ShipmentStatus.ASSIGNED.value,
                    to_status=ShipmentStatus.IN_TRANSIT.value,
                    changed_at=BASE + timedelta(minutes=started),
                )
            )
        await session.commit()


@pytest.mark.asyncio
async def test_shipment_history_includes_what_its_vehicle_reported_on_the_way(
    client: TestClient,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A tracker does not know what its vehicle carries: the assignment does."""
    first, second, stranger = [await create_vehicle_record(session_factory) for _ in range(3)]
    shipment_id = await create_shipment_record(session_factory)
    other_shipment_id = await create_shipment_record(session_factory)
    # The first vehicle hands over to the second in minute 5.
    await carry(session_factory, shipment_id, first, assigned=0, started=2, ended=5)
    await carry(session_factory, shipment_id, second, assigned=5, ended=8)

    def at(minute: int, vehicle_id: UUID, declared: UUID | None = None) -> GpsTelemetry:
        return make_row(
            vehicle_id, recorded_at=BASE + timedelta(minutes=minute), shipment_id=declared
        )

    own = [at(2, first), at(4, first), at(5, second), at(6, second, shipment_id), at(7, second)]
    await insert_rows(
        session_factory,
        [
            *own,
            at(1, first),  # assigned, but not on its way yet
            at(6, first),  # it had handed over
            at(4, second),  # it had not taken over
            at(3, first, other_shipment_id),  # what the device says is not overruled
            at(8, second),  # the assignment ended at that moment
            at(4, stranger),
        ],
    )

    response = client.get(shipment_history_url(shipment_id), params={"sort": "asc"})
    assert response.status_code == 200, response.text
    assert item_ids(response) == [str(row.event_id) for row in own]
    assert response.json()["total"] == 5

    page = client.get(
        shipment_history_url(shipment_id),
        params={
            "sort": "asc",
            "from": (BASE + timedelta(minutes=4)).isoformat(),
            "page": 2,
            "page_size": 2,
        },
    )
    assert item_ids(page) == [str(row.event_id) for row in own[3:]]
    assert page.json()["total"] == 4


@pytest.mark.asyncio
async def test_shipment_history_before_the_trip_is_empty(
    client: TestClient,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    vehicle_id = await create_vehicle_record(session_factory)
    shipment_id = await create_shipment_record(session_factory)
    await carry(session_factory, shipment_id, vehicle_id, assigned=0, ended=None)
    await insert_rows(session_factory, [make_row(vehicle_id, recorded_at=BASE)])

    assert client.get(shipment_history_url(shipment_id)).json()["total"] == 0


@pytest.mark.asyncio
async def test_default_order_is_newest_first(
    client: TestClient,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    vehicle_id = await create_vehicle_record(session_factory)
    t0, t1, t2 = (BASE + timedelta(minutes=offset) for offset in range(3))
    rows = [make_row(vehicle_id, recorded_at=timestamp) for timestamp in (t0, t1, t2)]
    await insert_rows(session_factory, rows)

    response = client.get(vehicle_history_url(vehicle_id))

    assert response.status_code == 200, response.text
    assert item_ids(response) == [
        str(rows[2].event_id),
        str(rows[1].event_id),
        str(rows[0].event_id),
    ]


@pytest.mark.asyncio
async def test_ascending_order_is_oldest_first(
    client: TestClient,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    vehicle_id = await create_vehicle_record(session_factory)
    t0, t1, t2 = (BASE + timedelta(minutes=offset) for offset in range(3))
    rows = [make_row(vehicle_id, recorded_at=timestamp) for timestamp in (t0, t1, t2)]
    await insert_rows(session_factory, rows)

    response = client.get(vehicle_history_url(vehicle_id), params={"sort": "asc"})

    assert response.status_code == 200, response.text
    assert item_ids(response) == [str(row.event_id) for row in rows]


@pytest.mark.asyncio
async def test_from_and_to_bounds_are_inclusive(
    client: TestClient,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    vehicle_id = await create_vehicle_record(session_factory)
    t0, t1, t2 = (BASE + timedelta(minutes=offset) for offset in range(3))
    rows = [make_row(vehicle_id, recorded_at=timestamp) for timestamp in (t0, t1, t2)]
    await insert_rows(session_factory, rows)

    response = client.get(
        vehicle_history_url(vehicle_id),
        params={"from": t1.isoformat(), "to": t1.isoformat()},
    )

    assert response.status_code == 200, response.text
    assert response.json()["total"] == 1
    assert item_ids(response) == [str(rows[1].event_id)]

    open_ended = client.get(
        vehicle_history_url(vehicle_id),
        params={"from": t1.isoformat()},
    )
    assert item_ids(open_ended) == [str(rows[2].event_id), str(rows[1].event_id)]


@pytest.mark.asyncio
async def test_combined_time_filters_and_pagination(
    client: TestClient,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    vehicle_id = await create_vehicle_record(session_factory)
    timestamps = [BASE + timedelta(minutes=offset) for offset in range(5)]
    rows = [make_row(vehicle_id, recorded_at=timestamp) for timestamp in timestamps]
    await insert_rows(session_factory, rows)

    response = client.get(
        vehicle_history_url(vehicle_id),
        params={
            "from": timestamps[1].isoformat(),
            "to": timestamps[3].isoformat(),
            "page": 2,
            "page_size": 1,
            "sort": "desc",
        },
    )

    assert response.status_code == 200, response.text
    body = response.json()
    assert body["total"] == 3
    assert body["page"] == 2
    assert body["page_size"] == 1
    assert body["pages"] == 3
    assert item_ids(response) == [str(rows[2].event_id)]


@pytest.mark.asyncio
async def test_ordering_is_deterministic_for_shared_recorded_at(
    client: TestClient,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    vehicle_id = await create_vehicle_record(session_factory)
    rows = [make_row(vehicle_id, recorded_at=BASE) for _ in range(3)]
    await insert_rows(session_factory, rows)
    expected = sorted(str(row.event_id) for row in rows)

    first = client.get(
        vehicle_history_url(vehicle_id),
        params={"sort": "asc", "page": 1, "page_size": 2},
    )
    second = client.get(
        vehicle_history_url(vehicle_id),
        params={"sort": "asc", "page": 2, "page_size": 2},
    )

    assert first.status_code == second.status_code == 200
    assert item_ids(first) + item_ids(second) == expected
    assert len(set(item_ids(first) + item_ids(second))) == 3

    descending = client.get(
        vehicle_history_url(vehicle_id),
        params={"sort": "desc", "page_size": 200},
    )
    assert item_ids(descending) == list(reversed(expected))


@pytest.mark.asyncio
async def test_total_count_is_stable_across_pages(
    client: TestClient,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    vehicle_id = await create_vehicle_record(session_factory)
    rows = [
        make_row(vehicle_id, recorded_at=BASE + timedelta(minutes=offset)) for offset in range(5)
    ]
    await insert_rows(session_factory, rows)

    pages = [
        client.get(
            vehicle_history_url(vehicle_id),
            params={"page": page, "page_size": 2},
        )
        for page in (1, 2, 3)
    ]

    assert [page.status_code for page in pages] == [200, 200, 200]
    assert {page.json()["total"] for page in pages} == {5}
    assert {page.json()["pages"] for page in pages} == {3}
    assert [len(page.json()["items"]) for page in pages] == [2, 2, 1]
    collected = [event_id for page in pages for event_id in item_ids(page)]
    assert len(collected) == len(set(collected)) == 5


@pytest.mark.asyncio
async def test_existing_vehicle_without_telemetry_returns_an_empty_page(
    client: TestClient,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    vehicle_id = await create_vehicle_record(session_factory)

    response = client.get(vehicle_history_url(vehicle_id))

    assert response.status_code == 200, response.text
    assert response.json() == {
        "items": [],
        "total": 0,
        "page": 1,
        "page_size": 50,
        "pages": 0,
    }


@pytest.mark.asyncio
async def test_existing_shipment_without_telemetry_returns_an_empty_page(
    client: TestClient,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    shipment_id = await create_shipment_record(session_factory)

    response = client.get(shipment_history_url(shipment_id))

    assert response.status_code == 200, response.text
    assert response.json() == {
        "items": [],
        "total": 0,
        "page": 1,
        "page_size": 50,
        "pages": 0,
    }


def test_unknown_vehicle_returns_404(client: TestClient) -> None:
    response = client.get(vehicle_history_url(uuid4()))

    assert response.status_code == 404
    assert response.json()["error"]["code"] == "not_found"


def test_unknown_shipment_returns_404(client: TestClient) -> None:
    response = client.get(shipment_history_url(uuid4()))

    assert response.status_code == 404
    assert response.json()["error"]["code"] == "not_found"


@pytest.mark.parametrize(
    "url",
    [
        "/api/v1/vehicles/not-a-uuid/locations/history",
        "/api/v1/shipments/not-a-uuid/locations/history",
    ],
)
def test_invalid_uuid_returns_422(client: TestClient, url: str) -> None:
    response = client.get(url)

    assert response.status_code == 422
    assert response.json()["error"]["code"] == "validation_error"


def test_naive_timestamps_are_rejected(client: TestClient) -> None:
    vehicle_id = uuid4()

    for params in (
        {"from": "2026-01-01T00:00:00"},
        {"to": "2026-01-01T00:00:00"},
    ):
        response = client.get(vehicle_history_url(vehicle_id), params=params)
        assert response.status_code == 422
        assert response.json()["error"]["code"] == "validation_error"


def test_invalid_time_range_is_rejected(client: TestClient) -> None:
    response = client.get(
        vehicle_history_url(uuid4()),
        params={
            "from": "2026-01-02T00:00:00Z",
            "to": "2026-01-01T00:00:00Z",
        },
    )

    assert response.status_code == 422
    assert response.json()["error"]["code"] == "validation_error"


@pytest.mark.parametrize(
    "params",
    [
        {"page": 0},
        {"page": -1},
        {"page_size": 0},
        {"page_size": -5},
    ],
)
def test_invalid_pagination_values_are_rejected(
    client: TestClient,
    params: dict[str, int],
) -> None:
    response = client.get(vehicle_history_url(uuid4()), params=params)

    assert response.status_code == 422
    assert response.json()["error"]["code"] == "validation_error"


@pytest.mark.asyncio
async def test_maximum_page_size_is_enforced(
    client: TestClient,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    vehicle_id = await create_vehicle_record(session_factory)

    accepted = client.get(
        vehicle_history_url(vehicle_id),
        params={"page_size": 200},
    )
    rejected = client.get(
        vehicle_history_url(vehicle_id),
        params={"page_size": 201},
    )

    assert accepted.status_code == 200, accepted.text
    assert accepted.json()["page_size"] == 200
    assert rejected.status_code == 422
    assert rejected.json()["error"]["code"] == "validation_error"


@pytest.mark.asyncio
async def test_response_fields_and_serialisation(
    client: TestClient,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    vehicle_id = await create_vehicle_record(session_factory)
    shipment_id = await create_shipment_record(session_factory)
    recorded_at = datetime(2026, 3, 4, 5, 6, 7, 123456, tzinfo=UTC)
    row = make_row(
        vehicle_id,
        recorded_at=recorded_at,
        shipment_id=shipment_id,
        speed_kmh=42.5,
        heading=359.9,
        schema_version="2.0",
    )
    await insert_rows(session_factory, [row])

    response = client.get(vehicle_history_url(vehicle_id))

    assert response.status_code == 200, response.text
    item = response.json()["items"][0]
    assert set(item) == {
        "event_id",
        "vehicle_id",
        "shipment_id",
        "latitude",
        "longitude",
        "speed_kmh",
        "heading",
        "recorded_at",
        "received_at",
        "schema_version",
    }
    assert item["event_id"] == str(row.event_id)
    assert item["vehicle_id"] == str(vehicle_id)
    assert item["shipment_id"] == str(shipment_id)
    assert item["latitude"] == pytest.approx(52.520008)
    assert item["longitude"] == pytest.approx(13.404954)
    assert item["speed_kmh"] == pytest.approx(42.5)
    assert item["heading"] == pytest.approx(359.9)
    assert datetime.fromisoformat(item["recorded_at"]) == recorded_at
    assert datetime.fromisoformat(item["received_at"]).tzinfo is not None
    assert item["schema_version"] == "2.0"


@pytest.mark.asyncio
async def test_history_works_with_redis_disabled(
    client: TestClient,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    # ``tests/conftest.py`` disables Redis for the ordinary suite, so a
    # successful history read proves the endpoint never touches the projection.
    assert get_settings().redis_enabled is False
    vehicle_id = await create_vehicle_record(session_factory)
    await insert_rows(session_factory, [make_row(vehicle_id, recorded_at=BASE)])

    response = client.get(vehicle_history_url(vehicle_id))

    assert response.status_code == 200, response.text
    assert response.json()["total"] == 1


@pytest_asyncio.fixture
async def session(
    session_factory: async_sessionmaker[AsyncSession],
) -> AsyncIterator[AsyncSession]:
    async with session_factory() as active_session:
        yield active_session
