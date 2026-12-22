"""M4 request-path hardening against the real PostgreSQL database.

- every offset-paginated endpoint answers 422 (not 500) past ``MAX_PAGE`` and
  still serves the deepest allowed page;
- API connections carry the statement and idle-in-transaction timeouts, a
  statement over the limit is cancelled by PostgreSQL and answered with 503,
  and worker connections are unaffected;
- an unreachable database is answered with 503 and Retry-After, never a 500
  or a driver message.
"""

from collections.abc import AsyncIterator
from typing import Any
from uuid import uuid4

import httpx2 as httpx
import pytest
from fastapi.testclient import TestClient
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.errors import database_failure
from app.core.config import get_settings
from app.infrastructure.database import create_engine, create_session_factory, get_db_session
from app.main import create_app
from app.schemas.common import MAX_PAGE

pytestmark = pytest.mark.integration

PAGED_ENDPOINTS = [
    "/api/v1/vehicles",
    "/api/v1/drivers",
    "/api/v1/shipments",
    "/api/v1/assignments",
    "/api/v1/alerts",
    "/api/v1/geofences",
    "/api/v1/replay-jobs",
    "/api/v1/users",
    "/api/v1/audit-events",
]


@pytest.fixture
def client() -> Any:
    with TestClient(create_app(), raise_server_exceptions=False) as test_client:
        yield test_client


@pytest.mark.parametrize("path", PAGED_ENDPOINTS)
def test_pages_past_the_bound_are_rejected_and_the_last_page_is_served(
    client: TestClient, path: str
) -> None:
    beyond = client.get(path, params={"page": MAX_PAGE + 1})
    overflow = client.get(path, params={"page": 10**19})  # was a 500 (bigint OFFSET)
    deepest = client.get(path, params={"page": MAX_PAGE, "page_size": 100})

    for response in (beyond, overflow):
        assert response.status_code == 422, response.text
        assert response.json()["error"]["code"] == "validation_error"
    assert deepest.status_code == 200, deepest.text
    assert deepest.json()["page"] == MAX_PAGE


def test_gps_history_page_is_bounded(client: TestClient) -> None:
    vehicle_id = uuid4()  # validation runs before the vehicle lookup
    response = client.get(
        f"/api/v1/vehicles/{vehicle_id}/locations/history", params={"page": 10**19}
    )
    assert response.status_code == 422
    assert response.json()["error"]["code"] == "validation_error"


@pytest.mark.asyncio
async def test_api_connections_carry_request_timeouts_and_workers_do_not() -> None:
    settings = get_settings().model_copy(
        update={"api_db_statement_timeout_ms": 300, "api_db_idle_in_transaction_timeout_ms": 5000}
    )
    api_engine = create_engine(settings, api=True)
    worker_engine = create_engine(settings)
    try:
        async with api_engine.connect() as connection:
            assert (await connection.execute(text("SHOW statement_timeout"))).scalar() == "300ms"
            assert (
                await connection.execute(text("SHOW idle_in_transaction_session_timeout"))
            ).scalar() == "5s"
            with pytest.raises(DBAPIError) as caught:
                await connection.execute(text("SELECT pg_sleep(2)"))
            assert database_failure(caught.value) == "timeout"
        async with worker_engine.connect() as connection:
            assert (await connection.execute(text("SHOW statement_timeout"))).scalar() == "0"
    finally:
        await api_engine.dispose()
        await worker_engine.dispose()


@pytest.mark.asyncio
async def test_a_slow_statement_on_the_request_path_answers_503() -> None:
    settings = get_settings().model_copy(update={"api_db_statement_timeout_ms": 200})
    engine = create_engine(settings, api=True)
    factory = create_session_factory(engine)
    app = create_app(settings)

    @app.get("/_slow")
    async def slow() -> None:
        async with factory() as session:
            await session.execute(text("SELECT pg_sleep(2)"))

    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://testserver"
        ) as c:
            response = await c.get("/_slow")
    finally:
        await engine.dispose()
    assert response.status_code == 503
    assert response.json()["error"]["code"] == "database_timeout"
    assert response.headers["Retry-After"] == "2"


@pytest.mark.asyncio
async def test_an_unreachable_database_answers_503_without_driver_details() -> None:
    settings = get_settings()
    unreachable = settings.model_copy(
        update={
            "database_url": settings.database_url.__class__(
                "postgresql+asyncpg://fleetpulse:wrong@127.0.0.1:1/fleetpulse"
            ),
            "db_connect_timeout_seconds": 2.0,
        }
    )
    engine = create_engine(unreachable, api=True)
    factory = create_session_factory(engine)
    app = create_app(unreachable)

    async def session_override() -> AsyncIterator[AsyncSession]:
        async with factory() as session:
            yield session

    app.dependency_overrides[get_db_session] = session_override
    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://testserver"
        ) as c:
            response = await c.get("/api/v1/vehicles")
    finally:
        await engine.dispose()
    assert response.status_code == 503, response.text
    assert response.headers["Retry-After"] == "2"
    assert response.json()["error"]["code"] in {"database_unavailable", "service_unavailable"}
    assert "127.0.0.1" not in response.text and "wrong" not in response.text
