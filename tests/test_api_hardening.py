"""M4 request-path hardening that needs no database.

Covers the request guards (body limit, response headers), proxy trust, the
bounded ``page`` contract, transient-failure mapping (503 instead of 500) and
the degraded-mode rate-limit budgets.
"""

from collections.abc import AsyncIterator
from typing import Any

import asyncpg
import httpx2 as httpx
import pytest
import pytest_asyncio
from fastapi import FastAPI, Request, Response
from pydantic import BaseModel, ValidationError
from redis.exceptions import ConnectionError as RedisConnectionError
from sqlalchemy.exc import DBAPIError, IntegrityError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError

from app.api.errors import database_failure
from app.api.pagination import MAX_PAGE
from app.core.config import Settings, get_settings
from app.main import create_app
from app.security.rate_limit import (
    RedisFailureLimiter,
    RedisRequestLimiter,
    fallback_share,
)


class Echo(BaseModel):
    text: str


def _settings(**overrides: Any) -> Settings:
    return get_settings().model_copy(update=overrides)


def _app(**overrides: Any) -> FastAPI:
    app = create_app(_settings(**overrides))

    @app.get("/_whoami")
    async def whoami(request: Request) -> dict[str, str | None]:
        client = request.client.host if request.client else None
        return {"client": client, "scheme": request.url.scheme}

    @app.post("/api/v1/_echo")
    async def echo(body: Echo) -> dict[str, int]:
        return {"length": len(body.text)}

    @app.get("/api/v1/_cacheable")
    async def cacheable(response: Response) -> dict[str, bool]:
        response.headers["Cache-Control"] = "max-age=60"
        return {"ok": True}

    def raiser(exc: BaseException) -> Any:
        async def endpoint() -> None:
            raise exc

        return endpoint

    canceled = Exception("adapted")
    canceled.__cause__ = asyncpg.QueryCanceledError("canceling statement due to statement timeout")
    for path, exc in {
        "/_pool_timeout": PoolTimeoutError("QueuePool limit reached"),
        "/_statement_timeout": DBAPIError("SELECT 1", {}, canceled),
        "/_connect_refused": ConnectionRefusedError("[Errno 111] db.internal:5432"),
        "/_integrity": IntegrityError("INSERT", {}, Exception("duplicate key")),
        "/_bug": ValueError("boom"),
    }.items():
        app.add_api_route(path, raiser(exc), methods=["GET"])
    return app


@pytest_asyncio.fixture
async def client() -> AsyncIterator[httpx.AsyncClient]:
    transport = httpx.ASGITransport(app=_app(), raise_app_exceptions=False)
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as c:
        yield c


def _peer(app: FastAPI, address: str) -> httpx.AsyncClient:
    return httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app, client=(address, 40_000)),
        base_url="http://testserver",
    )


# -- request body limit ------------------------------------------------------------------


@pytest.mark.asyncio
async def test_a_declared_oversized_body_is_refused_before_it_is_read() -> None:
    app = _app(max_request_body_bytes=2048)
    async with _peer(app, "127.0.0.1") as c:
        response = await c.post(
            "/api/v1/_echo",
            content=b'{"text": "' + b"a" * 4096 + b'"}',
            headers={"content-type": "application/json"},
        )
    assert response.status_code == 413
    assert response.json() == {
        "error": {
            "code": "payload_too_large",
            "message": "Request body is too large.",
            "details": None,
        }
    }
    assert response.headers["X-Content-Type-Options"] == "nosniff"


@pytest.mark.asyncio
async def test_a_streamed_body_is_refused_once_it_crosses_the_limit() -> None:
    app = _app(max_request_body_bytes=2048)

    async def chunks() -> AsyncIterator[bytes]:
        yield b'{"text": "'
        for _ in range(16):
            yield b"a" * 512
        yield b'"}'

    async with _peer(app, "127.0.0.1") as c:
        # No Content-Length: the size is only known while streaming.
        response = await c.post(
            "/api/v1/_echo", content=chunks(), headers={"content-type": "application/json"}
        )
    assert response.status_code == 413
    assert response.json()["error"]["code"] == "payload_too_large"


@pytest.mark.asyncio
async def test_bodies_within_the_limit_and_malformed_json_keep_their_contract() -> None:
    app = _app(max_request_body_bytes=2048)
    async with _peer(app, "127.0.0.1") as c:
        ok = await c.post("/api/v1/_echo", json={"text": "a" * 1000})
        malformed = await c.post(
            "/api/v1/_echo", content=b"{not json", headers={"content-type": "application/json"}
        )
    assert ok.status_code == 200 and ok.json() == {"length": 1000}
    assert malformed.status_code == 422
    assert malformed.json()["error"]["code"] == "validation_error"


# -- response headers ----------------------------------------------------------------------


@pytest.mark.asyncio
async def test_api_responses_are_not_cacheable_and_not_sniffable(
    client: httpx.AsyncClient,
) -> None:
    api = await client.post("/api/v1/_echo", json={"text": "x"})
    own = await client.get("/api/v1/_cacheable")
    outside = await client.get("/_whoami")

    assert api.headers["Cache-Control"] == "no-store"
    assert api.headers["X-Content-Type-Options"] == "nosniff"
    assert own.headers["Cache-Control"] == "max-age=60"  # a route's own choice wins
    assert "Cache-Control" not in outside.headers
    assert outside.headers["X-Content-Type-Options"] == "nosniff"


# -- proxy trust ----------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_forwarded_headers_are_ignored_when_no_proxy_is_trusted() -> None:
    async with _peer(_app(), "10.0.0.5") as c:
        body = (
            await c.get(
                "/_whoami",
                headers={"X-Forwarded-For": "203.0.113.9", "X-Forwarded-Proto": "https"},
            )
        ).json()
    assert body == {"client": "10.0.0.5", "scheme": "http"}


@pytest.mark.asyncio
async def test_a_trusted_proxy_supplies_the_client_address_and_scheme() -> None:
    app = _app(trusted_proxy_cidrs="10.0.0.0/24")
    async with _peer(app, "10.0.0.5") as c:
        body = (
            await c.get(
                "/_whoami",
                headers={"X-Forwarded-For": "203.0.113.9", "X-Forwarded-Proto": "https"},
            )
        ).json()
    assert body == {"client": "203.0.113.9", "scheme": "https"}


@pytest.mark.asyncio
async def test_an_untrusted_peer_cannot_choose_its_address() -> None:
    app = _app(trusted_proxy_cidrs="10.0.0.0/24")
    async with _peer(app, "198.51.100.7") as c:  # direct access, bypassing the ingress
        body = (
            await c.get(
                "/_whoami",
                headers={"X-Forwarded-For": "10.0.0.9", "X-Forwarded-Proto": "https"},
            )
        ).json()
    assert body == {"client": "198.51.100.7", "scheme": "http"}


@pytest.mark.asyncio
async def test_a_client_cannot_prepend_a_forged_hop_through_a_trusted_proxy() -> None:
    app = _app(trusted_proxy_cidrs="10.0.0.0/24")
    async with _peer(app, "10.0.0.5") as c:
        # The client sent "X-Forwarded-For: 1.2.3.4"; the ingress appended the
        # real peer. Only the right-most untrusted hop is believed.
        forged = await c.get("/_whoami", headers={"X-Forwarded-For": "1.2.3.4, 203.0.113.9"})
        # Two trusted proxies in a row are skipped.
        chained = await c.get("/_whoami", headers={"X-Forwarded-For": "203.0.113.9, 10.0.0.7"})
    assert forged.json()["client"] == "203.0.113.9"
    assert chained.json()["client"] == "203.0.113.9"


@pytest.mark.parametrize(
    "value", ["*", "0.0.0.0/0", "::/0", "10.0.0.0/8,*", "not-an-ip", "10.0.0.0/33"]
)
def test_proxy_trust_that_would_trust_everyone_or_garbage_is_refused(value: str) -> None:
    with pytest.raises(ValidationError, match="TRUSTED_PROXY_CIDRS"):
        Settings(_env_file=None, trusted_proxy_cidrs=value)


def test_explicit_proxy_ranges_are_accepted() -> None:
    settings = Settings(_env_file=None, trusted_proxy_cidrs=" 10.0.0.0/8, 192.168.1.10 ,fd00::/8")
    assert settings.trusted_proxy_list == ["10.0.0.0/8", "192.168.1.10", "fd00::/8"]
    assert Settings(_env_file=None).trusted_proxy_list == []


def test_a_duplicate_claim_must_outlive_the_kafka_delivery_timeout() -> None:
    with pytest.raises(ValidationError, match="GPS_INGEST_DEDUPE_CLAIM_SECONDS"):
        Settings(
            _env_file=None, kafka_delivery_timeout_seconds=30, gps_ingest_dedupe_claim_seconds=30
        )


# -- pagination contract ---------------------------------------------------------------------


def test_every_paged_endpoint_bounds_the_page_number() -> None:
    schema = create_app(_settings(app_env="development")).openapi()
    paged = {
        path: parameter["schema"]
        for path, operations in schema["paths"].items()
        for operation in operations.values()
        for parameter in operation.get("parameters", [])
        if parameter["name"] == "page" and parameter["in"] == "query"
    }
    assert len(paged) >= 13
    for path, parameter_schema in paged.items():
        assert parameter_schema.get("maximum") == MAX_PAGE, path
        assert parameter_schema.get("minimum") == 1, path
    # The deepest page still fits PostgreSQL's bigint OFFSET with room to spare.
    assert (MAX_PAGE - 1) * 100 < 2**63


# -- transient failures are 503, bugs stay 500 ----------------------------------------------


@pytest.mark.parametrize(
    ("path", "code"),
    [
        ("/_pool_timeout", "database_timeout"),
        ("/_statement_timeout", "database_timeout"),
        ("/_connect_refused", "service_unavailable"),
    ],
)
@pytest.mark.asyncio
async def test_transient_backend_failures_answer_503_with_retry_after(
    client: httpx.AsyncClient, path: str, code: str
) -> None:
    response = await client.get(path)
    assert response.status_code == 503
    assert response.json()["error"]["code"] == code
    assert response.headers["Retry-After"] == "2"
    assert "db.internal" not in response.text and "QueuePool" not in response.text


@pytest.mark.parametrize("path", ["/_integrity", "/_bug"])
@pytest.mark.asyncio
async def test_programming_errors_stay_500(client: httpx.AsyncClient, path: str) -> None:
    response = await client.get(path)
    assert response.status_code == 500
    assert response.json() == {
        "error": {
            "code": "internal_error",
            "message": "An unexpected error occurred.",
            "details": None,
        }
    }


def test_database_failure_classification() -> None:
    lost = DBAPIError("SELECT 1", {}, Exception("closed"), connection_invalidated=True)
    wrapped = Exception("adapted")
    wrapped.__cause__ = asyncpg.ConnectionDoesNotExistError("connection was closed")
    assert database_failure(lost) == "unavailable"
    assert database_failure(DBAPIError("SELECT 1", {}, wrapped)) == "unavailable"
    assert database_failure(asyncpg.CannotConnectNowError("starting up")) == "unavailable"
    assert database_failure(TimeoutError()) == "dependency"
    assert database_failure(DBAPIError("SELECT 1", {}, Exception("syntax"))) is None
    assert database_failure(ValueError("bug")) is None


# -- degraded-mode rate limits -----------------------------------------------------------------


class _BrokenRedis:
    async def eval(self, *args: object) -> object:
        raise RedisConnectionError("connection refused")

    async def delete(self, *args: object) -> object:
        raise RedisConnectionError("connection refused")


def test_fallback_share_never_drops_below_one() -> None:
    assert fallback_share(120, 4) == 30
    assert fallback_share(10, 3) == 3  # rounded down: the total stays under the limit
    assert fallback_share(2, 5) == 1
    with pytest.raises(ValueError):
        fallback_share(10, 0)


@pytest.mark.asyncio
async def test_a_redis_outage_divides_the_device_ingest_budget() -> None:
    broken: Any = _BrokenRedis()
    limiter = RedisRequestLimiter(
        lambda: broken,
        name="device_ingest",
        key_prefix="t",
        per_minute=120,
        burst=20,
        fallback_replicas=4,
    )
    assert (limiter.fallback_per_minute, limiter.fallback_burst) == (30, 5)
    decisions = [await limiter.acquire("vehicle:1") for _ in range(7)]
    assert decisions[:5] == [None] * 5  # this process's share of the burst
    assert all(wait is not None and wait >= 1 for wait in decisions[5:])


@pytest.mark.asyncio
async def test_a_redis_outage_divides_the_failure_budget() -> None:
    broken: Any = _BrokenRedis()
    limiter = RedisFailureLimiter(
        lambda: broken,
        name="device_auth",
        key_prefix="t",
        attempts=10,
        window_seconds=60,
        fallback_replicas=3,
    )
    assert limiter.fallback_attempts == 3
    for _ in range(3):
        assert await limiter.retry_after("key") is None
        await limiter.record_failure("key")
    assert await limiter.retry_after("key") is not None


def _pool_samples(component: str) -> dict[str, float]:
    from app.observability.metrics import REGISTRY

    samples: dict[str, float] = {}
    for family in REGISTRY.collect():
        if family.name != "fleetpulse_db_pool_connections":
            continue
        for sample in family.samples:
            if sample.labels["component"] == component:
                samples[sample.labels["state"]] = sample.value
    return samples


@pytest.mark.asyncio
async def test_db_pool_gauge_reports_each_component_pool() -> None:
    from app.infrastructure.database import create_engine

    settings = _settings(db_pool_size=3, db_max_overflow=4)
    engine = create_engine(settings)
    try:
        # No connection has been opened yet: the gauge still reports capacity.
        assert _pool_samples("worker") == {
            "in_use": 0,
            "idle": 0,
            "overflow": 0,
            "capacity": 7,
        }
    finally:
        await engine.dispose()


def test_db_pool_gauge_skips_collected_pools() -> None:
    import gc

    from app.observability.metrics import DB_POOL

    class _Pool:
        def checkedout(self) -> int:
            return 2

        def checkedin(self) -> int:
            return 1

        def overflow(self) -> int:
            return -3  # SQLAlchemy reports pool_size - opened while below pool_size

    pool = _Pool()
    DB_POOL.track("probe", pool, 9)
    assert _pool_samples("probe") == {"in_use": 2, "idle": 1, "overflow": 0, "capacity": 9}
    del pool
    gc.collect()
    assert _pool_samples("probe") == {}
