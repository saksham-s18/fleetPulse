"""Unit tests for device identity primitives and limiter fallbacks.

None of these tests needs PostgreSQL, Redis or Kafka: the behaviour against
real infrastructure is covered by
``tests/integration/test_device_identity.py``.
"""

from typing import Any
from uuid import uuid4

import httpx2 as httpx
import pytest
from pydantic import SecretStr, ValidationError
from redis.exceptions import ConnectionError as RedisConnectionError

from app.core.config import Settings
from app.main import create_app
from app.observability.metrics import RATE_LIMIT_BACKEND_FALLBACKS
from app.security.device_tokens import (
    TOKEN_LENGTH,
    TOKEN_PREFIX,
    hash_device_secret,
    new_device_token,
    parse_device_token,
    secret_matches,
)
from app.security.permissions import (
    DEVICE_PERMISSIONS,
    ROLE_PERMISSIONS,
    SERVICE_PERMISSIONS,
    Permission,
    Role,
)
from app.security.principal import Principal
from app.security.rate_limit import (
    InProcessRequestLimiter,
    RedisFailureLimiter,
    RedisRequestLimiter,
)
from app.services.gps_dedupe import DuplicateCheck, GpsDuplicateGuard

SECRET = "unit-test-signing-secret-with-more-than-32-characters"


def make_settings(**overrides: Any) -> Settings:
    values: dict[str, Any] = {
        "_env_file": None,
        "auth_enabled": True,
        "auth_jwt_secret": SECRET,
        "kafka_enabled": False,
        "redis_enabled": False,
    }
    values.update(overrides)
    return Settings(**values)


# -- token format ----------------------------------------------------------------


def test_new_tokens_round_trip_and_only_the_digest_is_kept() -> None:
    generated = new_device_token()
    parsed = parse_device_token(generated.token)

    assert parsed is not None
    assert generated.token.startswith(TOKEN_PREFIX)
    assert len(generated.token) == TOKEN_LENGTH
    assert parsed.key_id == generated.key_id
    assert generated.secret_hash == hash_device_secret(parsed.secret)
    assert parsed.secret not in generated.secret_hash
    assert secret_matches(parsed.secret, generated.secret_hash)


def test_tokens_are_unique() -> None:
    tokens = {new_device_token().token for _ in range(200)}
    assert len(tokens) == 200


@pytest.mark.parametrize(
    "mutate",
    [
        lambda t: t[1:],  # truncated prefix
        lambda t: t + "x",  # too long
        lambda t: t.replace(TOKEN_PREFIX, "fpx_"),  # wrong prefix
        lambda t: t.replace(".", ":"),  # wrong separator
        lambda t: t[:4] + t[4:20].upper() + t[20:],  # key id must be lowercase hex
        lambda t: t[:-1] + "=",  # character outside URL-safe base64
        lambda t: "",
        lambda t: "x" * 10_000,
    ],
)
def test_malformed_tokens_are_rejected_before_lookup(mutate: Any) -> None:
    assert parse_device_token(mutate(new_device_token().token)) is None


def test_unknown_key_id_never_matches_even_with_the_dummy_digest() -> None:
    assert not secret_matches("anything", None)
    generated = new_device_token()
    other = new_device_token()
    parsed = parse_device_token(other.token)
    assert parsed is not None
    assert not secret_matches(parsed.secret, generated.secret_hash)


# -- permissions and principal -----------------------------------------------------


def test_device_principal_may_only_ingest() -> None:
    vehicle_id = uuid4()
    principal = Principal.device(
        DEVICE_PERMISSIONS, vehicle_id=vehicle_id, key_id="0123456789abcdef"
    )

    assert frozenset({Permission.GPS_INGEST}) == DEVICE_PERMISSIONS
    assert principal.is_device and principal.is_authenticated
    assert not principal.is_service
    assert principal.device_vehicle_id == vehicle_id
    assert principal.actor_label == "device:0123456789abcdef"
    assert not principal.has_permission(Permission.VEHICLE_READ)


def test_only_fleet_admin_manages_device_credentials() -> None:
    manage = {Permission.DEVICE_CREDENTIAL_READ, Permission.DEVICE_CREDENTIAL_MANAGE}
    for role, permissions in ROLE_PERMISSIONS.items():
        if role is Role.FLEET_ADMIN:
            assert manage <= permissions
        else:
            assert not (manage & permissions)
    assert not (manage & SERVICE_PERMISSIONS)
    assert not (manage & DEVICE_PERMISSIONS)


# -- configuration ------------------------------------------------------------------


@pytest.mark.parametrize(
    "overrides",
    [
        {"device_credential_default_ttl_days": 400, "device_credential_max_ttl_days": 365},
        {"gps_ingest_require_device_credentials": True, "auth_enabled": False},
        {"device_ingest_rate_limit_per_minute": 0},
        {"device_credential_max_active_per_vehicle": 0},
    ],
)
def test_inconsistent_device_settings_are_rejected(overrides: dict[str, Any]) -> None:
    with pytest.raises(ValidationError):
        make_settings(**overrides)


# -- limiters -------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_in_process_gcra_admits_the_burst_then_paces() -> None:
    now = [100.0]
    limiter = InProcessRequestLimiter(per_minute=60, burst=3, clock=lambda: now[0])

    assert [await limiter.acquire("v") for _ in range(3)] == [None, None, None]
    assert await limiter.acquire("v") == 1
    assert await limiter.acquire("other") is None  # keys are independent
    now[0] += 1.0
    assert await limiter.acquire("v") is None
    assert await limiter.acquire("v") == 1


class _BrokenRedis:
    """A client whose every command fails like an unreachable server."""

    async def eval(self, *args: object) -> object:
        raise RedisConnectionError("connection refused")

    async def delete(self, *args: object) -> object:
        raise RedisConnectionError("connection refused")

    async def get(self, *args: object) -> object:
        raise RedisConnectionError("connection refused")

    async def set(self, *args: object, **kwargs: object) -> object:
        raise RedisConnectionError("connection refused")


def _fallbacks(name: str) -> float:
    value: float = RATE_LIMIT_BACKEND_FALLBACKS.labels(name)._value.get()
    return value


@pytest.mark.asyncio
async def test_failure_limiter_falls_back_to_process_state_when_redis_fails() -> None:
    broken: Any = _BrokenRedis()
    limiter = RedisFailureLimiter(
        lambda: broken, name="unit_failure", key_prefix="t", attempts=2, window_seconds=30
    )
    before = _fallbacks("unit_failure")

    await limiter.record_failure("k")
    await limiter.record_failure("k")
    retry = await limiter.retry_after("k")

    assert retry is not None and 1 <= retry <= 31
    assert _fallbacks("unit_failure") == before + 3
    await limiter.reset("k")
    assert await limiter.retry_after("k") is None


@pytest.mark.asyncio
async def test_request_limiter_without_redis_still_limits() -> None:
    limiter = RedisRequestLimiter(
        lambda: None, name="unit_request", key_prefix="t", per_minute=1, burst=1
    )
    assert await limiter.acquire("v") is None
    assert await limiter.acquire("v") is not None

    broken: Any = _BrokenRedis()
    failing = RedisRequestLimiter(
        lambda: broken, name="unit_request_broken", key_prefix="t", per_minute=1, burst=1
    )
    before = _fallbacks("unit_request_broken")
    assert await failing.acquire("v") is None
    assert await failing.acquire("v") is not None
    assert _fallbacks("unit_request_broken") == before + 2


@pytest.mark.asyncio
async def test_disabled_request_limiter_admits_everything() -> None:
    limiter = RedisRequestLimiter(
        lambda: None, name="unit_off", key_prefix="t", per_minute=1, burst=1, enabled=False
    )
    assert [await limiter.acquire("v") for _ in range(5)] == [None] * 5


@pytest.mark.asyncio
async def test_duplicate_guard_steps_aside_without_redis() -> None:
    from datetime import UTC, datetime

    from app.schemas.gps import GpsEvent

    event = GpsEvent(
        event_id=uuid4(),
        vehicle_id=uuid4(),
        latitude=1.0,
        longitude=2.0,
        speed_kmph=3.0,
        recorded_at=datetime.now(UTC),
    )
    absent = GpsDuplicateGuard(None, key_prefix="t", ttl_seconds=600)
    claim = await absent.claim(event)
    assert claim.check is DuplicateCheck.NEW
    assert claim.marker is None  # nothing claimed: nothing to accept or release
    await absent.accept(claim)
    await absent.release(claim)

    broken: Any = _BrokenRedis()
    failing = GpsDuplicateGuard(broken, key_prefix="t", ttl_seconds=600)
    claim = await failing.claim(event)
    assert claim.check is DuplicateCheck.NEW  # fails open: ingestion continues
    assert claim.marker is None
    await failing.accept(claim)  # must not raise
    await failing.release(claim)

    disabled = GpsDuplicateGuard(broken, key_prefix="t", ttl_seconds=0)
    assert (await disabled.claim(event)).check is DuplicateCheck.NEW


# -- request handling that needs no database -----------------------------------------


def _client(**overrides: Any) -> httpx.AsyncClient:
    app = create_app(make_settings(**overrides))
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://testserver")


@pytest.mark.asyncio
async def test_a_device_token_cannot_be_combined_with_another_credential() -> None:
    token = new_device_token().token
    async with _client(internal_service_token=SecretStr("s" * 40)) as client:
        for extra in ({"Authorization": "Bearer x"}, {"X-Service-Token": "s" * 40}):
            response = await client.post(
                "/api/v1/locations", headers={"X-Device-Token": token, **extra}, json={}
            )
            assert response.status_code == 401
            assert response.json()["error"]["message"] == "Provide exactly one credential."


@pytest.mark.asyncio
async def test_malformed_device_tokens_are_refused_then_rate_limited() -> None:
    async with _client(device_auth_failure_limit_attempts=3) as client:
        statuses = []
        for _ in range(4):
            response = await client.post(
                "/api/v1/locations", headers={"X-Device-Token": "fpd_not-a-token"}, json={}
            )
            statuses.append(response.status_code)
        assert statuses == [401, 401, 401, 429]
        assert int(response.headers["retry-after"]) >= 1
        assert "token" not in response.json()["error"]["message"].lower()
