"""Device identity and ingestion protection against real PostgreSQL and Redis.

Every API "replica" here is a separate application instance with its own
in-process state; they share only PostgreSQL and Redis, exactly like
replicas behind a load balancer. Redis keys live under a per-test namespace
that the ``namespace`` fixture deletes afterwards. The last test also uses the
real Kafka broker and the real persistence worker.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

import httpx2 as httpx
import pytest
import pytest_asyncio
from fastapi import FastAPI
from pydantic import SecretStr
from redis.asyncio import Redis
from sqlalchemy import delete, func, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.api.dependencies import get_gps_publisher
from app.core.config import Settings, get_settings
from app.infrastructure.database import get_db_session
from app.infrastructure.kafka import KafkaGpsEventPublisher
from app.main import create_app
from app.models import AuditEvent, DeviceCredential, GpsTelemetry, User, UserRole, Vehicle
from app.models.enums import VehicleStatus
from app.observability.metrics import RATE_LIMIT_BACKEND_FALLBACKS
from app.schemas.gps import GpsEvent
from app.security.passwords import hash_password
from app.security.permissions import Role
from app.services.audit import AuditAction
from app.services.gps_publisher import GpsEventPublisher
from tests.gps_publisher_fakes import RecordingGpsEventPublisher
from tests.integration.db_helpers import telemetry_count, unique

pytestmark = [pytest.mark.postgres_redis, pytest.mark.asyncio]

JWT_SECRET = "integration-test-signing-secret-with-32-chars"
PASSWORD = "correct-horse-battery-staple"
SERVICE_TOKEN = "integration-service-token-for-device-tests-0001"


@dataclass
class Replica:
    app: FastAPI
    client: httpx.AsyncClient
    publisher: RecordingGpsEventPublisher


@dataclass
class Harness:
    settings: Settings
    factory: async_sessionmaker[AsyncSession]
    redis: Redis
    namespace: str
    prefix: str
    started_at: datetime
    admin_headers: dict[str, str] = field(default_factory=dict)
    vehicle_ids: list[UUID] = field(default_factory=list)
    replicas: list[Replica] = field(default_factory=list)

    def replica(
        self,
        *,
        redis: Redis | None = None,
        publisher: GpsEventPublisher | None = None,
        client_address: str = "127.0.0.1",
        **overrides: Any,
    ) -> Replica:
        settings = self.settings.model_copy(update=overrides)
        app = create_app(settings)
        app.state.db_session_factory = self.factory
        app.state.redis_client = redis if redis is not None else self.redis
        factory = self.factory

        async def session_override() -> AsyncIterator[AsyncSession]:
            async with factory() as session:
                yield session

        recorder = RecordingGpsEventPublisher()
        chosen: GpsEventPublisher = publisher if publisher is not None else recorder
        app.dependency_overrides[get_db_session] = session_override
        app.dependency_overrides[get_gps_publisher] = lambda: chosen
        client = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app, client=(client_address, 40_000)),
            base_url="http://testserver",
        )
        replica = Replica(app=app, client=client, publisher=recorder)
        self.replicas.append(replica)
        return replica

    async def vehicle(self) -> UUID:
        async with self.factory() as session:
            vehicle = Vehicle(
                registration_number=unique("DEVID-REG"),
                vehicle_type="van",
                status=VehicleStatus.ACTIVE,
                device_id=unique("DEVID-DEV"),
            )
            session.add(vehicle)
            await session.commit()
            await session.refresh(vehicle)
        self.vehicle_ids.append(vehicle.id)
        return vehicle.id

    async def user(self, role: Role) -> dict[str, str]:
        email = f"{self.prefix}-{role.value}-{uuid4().hex[:6]}@example.test"
        async with self.factory() as session:
            user = User(email=email, password_hash=hash_password(PASSWORD), is_active=True)
            user.roles.append(UserRole(role=role))
            session.add(user)
            await session.commit()
        return {"email": email}

    async def login_headers(self, replica: Replica, email: str) -> dict[str, str]:
        response = await replica.client.post(
            "/api/v1/auth/login", json={"email": email, "password": PASSWORD}
        )
        assert response.status_code == 200, response.text
        return {"Authorization": f"Bearer {response.json()['access_token']}"}

    async def issue(self, replica: Replica, vehicle_id: UUID, **body: Any) -> dict[str, Any]:
        response = await replica.client.post(
            f"/api/v1/vehicles/{vehicle_id}/device-credentials",
            json=body,
            headers=self.admin_headers,
        )
        assert response.status_code == 201, response.text
        payload: dict[str, Any] = response.json()
        return payload

    async def audit(self, action: str) -> list[AuditEvent]:
        async with self.factory() as session:
            rows = await session.execute(
                select(AuditEvent)
                .where(AuditEvent.action == action, AuditEvent.occurred_at >= self.started_at)
                .order_by(AuditEvent.occurred_at)
            )
            return list(rows.scalars())


def gps(vehicle_id: UUID, **overrides: Any) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "event_id": str(uuid4()),
        "vehicle_id": str(vehicle_id),
        "latitude": 52.52,
        "longitude": 13.405,
        "speed_kmph": 30.0,
        "heading": 90.0,
        "recorded_at": (datetime.now(UTC) - timedelta(seconds=5)).isoformat(),
    }
    payload.update(overrides)
    return payload


def device(token: str) -> dict[str, str]:
    return {"X-Device-Token": token}


SERVICE = {"X-Service-Token": SERVICE_TOKEN}


@pytest_asyncio.fixture
async def harness(
    db_session_factory: async_sessionmaker[AsyncSession],
    redis_client: Redis,
    namespace: str,
) -> AsyncIterator[Harness]:
    settings = get_settings().model_copy(
        update={
            "auth_enabled": True,
            "auth_jwt_secret": SecretStr(JWT_SECRET),
            "auth_login_rate_limit_enabled": False,
            "redis_enabled": True,
            "redis_key_prefix": namespace,
            "internal_service_token": SecretStr(SERVICE_TOKEN),
            "device_ingest_rate_limit_per_minute": 6000,
            "device_ingest_rate_limit_burst": 1000,
        }
    )
    started_at = datetime.now(UTC)
    h = Harness(
        settings=settings,
        factory=db_session_factory,
        redis=redis_client,
        namespace=namespace,
        prefix=f"devid-{uuid4().hex[:8]}",
        started_at=started_at,
    )
    admin = await h.user(Role.FLEET_ADMIN)
    bootstrap = h.replica()
    h.admin_headers = await h.login_headers(bootstrap, admin["email"])
    try:
        yield h
    finally:
        for replica in h.replicas:
            await replica.client.aclose()
        async with db_session_factory() as session:
            if h.vehicle_ids:
                # The real-Kafka test persists telemetry through the worker.
                await session.execute(
                    delete(GpsTelemetry).where(GpsTelemetry.vehicle_id.in_(h.vehicle_ids))
                )
                await session.execute(
                    delete(DeviceCredential).where(DeviceCredential.vehicle_id.in_(h.vehicle_ids))
                )
                await session.execute(delete(Vehicle).where(Vehicle.id.in_(h.vehicle_ids)))
            # The suite is serial, so rows newer than the start belong to this test.
            await session.execute(delete(AuditEvent).where(AuditEvent.occurred_at >= started_at))
            await session.execute(delete(User).where(User.email.like(f"{h.prefix}-%")))
            await session.commit()


# -- credential lifecycle ------------------------------------------------------------


async def test_issue_shows_the_token_once_and_the_device_reports_its_vehicle(
    harness: Harness,
) -> None:
    api = harness.replica()
    vehicle_id = await harness.vehicle()

    response = await api.client.post(
        f"/api/v1/vehicles/{vehicle_id}/device-credentials",
        json={"label": "tracker-1", "expires_in_days": 30},
        headers=harness.admin_headers,
    )
    assert response.status_code == 201, response.text
    assert response.headers["cache-control"] == "no-store"
    issued = response.json()
    token = issued["token"]
    assert issued["status"] == "active" and issued["label"] == "tracker-1"
    assert token.startswith(f"fpd_{issued['key_id']}.")

    # The secret is never stored or shown again.
    async with harness.factory() as session:
        row = await session.get(DeviceCredential, UUID(issued["id"]))
        assert row is not None
        assert token.split(".", 1)[1] not in row.secret_hash
        assert len(row.secret_hash) == 64
    listing = await api.client.get(
        f"/api/v1/vehicles/{vehicle_id}/device-credentials", headers=harness.admin_headers
    )
    assert listing.status_code == 200
    assert token not in listing.text and "secret_hash" not in listing.text
    assert [item["id"] for item in listing.json()] == [issued["id"]]

    accepted = await api.client.post(
        "/api/v1/locations", json=gps(vehicle_id), headers=device(token)
    )
    assert accepted.status_code == 202, accepted.text
    assert accepted.json()["duplicate"] is False
    assert [event.vehicle_id for event in api.publisher.events] == [vehicle_id]

    detail = await api.client.get(
        f"/api/v1/device-credentials/{issued['id']}", headers=harness.admin_headers
    )
    assert detail.json()["last_used_at"] is not None

    [audit] = await harness.audit(AuditAction.DEVICE_CREDENTIAL_ISSUE)
    assert audit.resource_id == issued["id"]
    assert audit.details["key_id"] == issued["key_id"]
    assert token not in str(audit.details)


async def test_a_device_cannot_impersonate_another_vehicle_or_use_other_endpoints(
    harness: Harness,
) -> None:
    api = harness.replica()
    own, other = await harness.vehicle(), await harness.vehicle()
    token = (await harness.issue(api, own))["token"]

    spoof = await api.client.post("/api/v1/locations", json=gps(other), headers=device(token))
    assert spoof.status_code == 403
    assert api.publisher.events == []
    [denied] = await harness.audit(AuditAction.GPS_INGEST_DENIED)
    assert denied.resource_id == str(other)
    assert denied.details["reason"] == "vehicle_mismatch"
    assert denied.actor_label is not None and denied.actor_label.startswith("device:")

    for method, path in (
        ("GET", "/api/v1/vehicles"),
        ("GET", f"/api/v1/locations/{own}"),
        ("GET", f"/api/v1/vehicles/{own}/device-credentials"),
        ("POST", f"/api/v1/vehicles/{own}/device-credentials"),
    ):
        response = await api.client.request(method, path, headers=device(token), json={})
        assert response.status_code == 403, (method, path, response.text)


async def test_shared_credentials_cannot_report_a_vehicle_with_a_device_identity(
    harness: Harness,
) -> None:
    api = harness.replica()
    enrolled, legacy = await harness.vehicle(), await harness.vehicle()
    credential = await harness.issue(api, enrolled)

    # Existing service-token behaviour is preserved for vehicles without one.
    legacy_ok = await api.client.post("/api/v1/locations", json=gps(legacy), headers=SERVICE)
    assert legacy_ok.status_code == 202, legacy_ok.text

    by_service = await api.client.post("/api/v1/locations", json=gps(enrolled), headers=SERVICE)
    by_admin = await api.client.post(
        "/api/v1/locations", json=gps(enrolled), headers=harness.admin_headers
    )
    assert by_service.status_code == by_admin.status_code == 403
    assert [event.vehicle_id for event in api.publisher.events] == [legacy]
    reasons = [
        event.details["reason"] for event in await harness.audit(AuditAction.GPS_INGEST_DENIED)
    ]
    assert reasons == ["vehicle_has_device_identity", "vehicle_has_device_identity"]

    # Once the vehicle has no usable credential, the shared path applies again.
    revoked = await api.client.post(
        f"/api/v1/device-credentials/{credential['id']}/revoke",
        json={"reason": "decommissioned tracker"},
        headers=harness.admin_headers,
    )
    assert revoked.status_code == 200
    again = await api.client.post("/api/v1/locations", json=gps(enrolled), headers=SERVICE)
    assert again.status_code == 202


async def test_strict_mode_accepts_gps_only_from_devices(harness: Harness) -> None:
    strict = harness.replica(gps_ingest_require_device_credentials=True)
    enrolled, legacy = await harness.vehicle(), await harness.vehicle()
    token = (await harness.issue(strict, enrolled))["token"]

    assert (
        await strict.client.post("/api/v1/locations", json=gps(legacy), headers=SERVICE)
    ).status_code == 403
    assert (
        await strict.client.post("/api/v1/locations", json=gps(enrolled), headers=device(token))
    ).status_code == 202
    [denied] = await harness.audit(AuditAction.GPS_INGEST_DENIED)
    assert denied.details["reason"] == "device_credential_required"


async def test_revoked_expired_and_wrong_secret_credentials_are_refused_alike(
    harness: Harness,
) -> None:
    api = harness.replica()
    vehicle_id = await harness.vehicle()
    revoked = await harness.issue(api, vehicle_id)
    expired = await harness.issue(api, vehicle_id)

    response = await api.client.post(
        f"/api/v1/device-credentials/{revoked['id']}/revoke",
        json={"reason": "tracker reported stolen"},
        headers=harness.admin_headers,
    )
    assert response.status_code == 200
    assert response.json()["status"] == "revoked"
    assert response.json()["revocation_reason"] == "tracker reported stolen"
    twice = await api.client.post(
        f"/api/v1/device-credentials/{revoked['id']}/revoke",
        json={"reason": "again"},
        headers=harness.admin_headers,
    )
    assert twice.status_code == 409

    async with harness.factory() as session:
        await session.execute(
            update(DeviceCredential)
            .where(DeviceCredential.id == UUID(expired["id"]))
            .values(
                created_at=datetime.now(UTC) - timedelta(days=2),
                expires_at=datetime.now(UTC) - timedelta(days=1),
            )
        )
        await session.commit()

    wrong_secret = f"fpd_{expired['key_id']}.{'A' * 43}"
    unknown = f"fpd_{'0' * 16}.{'B' * 43}"
    bodies = []
    for token in (revoked["token"], expired["token"], wrong_secret, unknown, "garbage"):
        refused = await api.client.post(
            "/api/v1/locations", json=gps(vehicle_id), headers=device(token)
        )
        assert refused.status_code == 401, token
        bodies.append(refused.json()["error"]["message"])
    # One generic message: the response never says which check failed.
    assert set(bodies) == {"Invalid device credential."}
    assert api.publisher.events == []

    failures = await harness.audit(AuditAction.DEVICE_AUTH_FAILED)
    assert [(event.resource_id, event.details["reason"]) for event in failures] == [
        (revoked["id"], "revoked"),
        (expired["id"], "expired"),
        (expired["id"], "unknown_or_mismatch"),
    ]  # unknown key ids and malformed tokens are metrics-only, never audit rows
    [revocation] = await harness.audit(AuditAction.DEVICE_CREDENTIAL_REVOKE)
    assert revocation.details["reason"] == "tracker reported stolen"


async def test_rotation_overlaps_for_the_grace_period_and_limits_hold(harness: Harness) -> None:
    api = harness.replica(device_credential_max_active_per_vehicle=2)
    vehicle_id = await harness.vehicle()
    first = await harness.issue(api, vehicle_id)
    second = await harness.issue(api, vehicle_id)
    third = await api.client.post(
        f"/api/v1/vehicles/{vehicle_id}/device-credentials", json={}, headers=harness.admin_headers
    )
    assert third.status_code == 409

    # Rotation is allowed at the limit: the predecessor stops counting.
    rotated = await api.client.post(
        f"/api/v1/device-credentials/{first['id']}/rotate",
        json={"grace_seconds": 300},
        headers=harness.admin_headers,
    )
    assert rotated.status_code == 201, rotated.text
    successor = rotated.json()
    old = await api.client.get(
        f"/api/v1/device-credentials/{first['id']}", headers=harness.admin_headers
    )
    assert old.json()["status"] == "rotating"
    assert old.json()["replaced_by_id"] == successor["id"]
    for token in (first["token"], successor["token"]):
        ok = await api.client.post("/api/v1/locations", json=gps(vehicle_id), headers=device(token))
        assert ok.status_code == 202

    again = await api.client.post(
        f"/api/v1/device-credentials/{first['id']}/rotate",
        json={},
        headers=harness.admin_headers,
    )
    assert again.status_code == 409
    too_long = await api.client.post(
        f"/api/v1/device-credentials/{second['id']}/rotate",
        json={"grace_seconds": 10**7},
        headers=harness.admin_headers,
    )
    assert too_long.status_code == 400

    immediate = await api.client.post(
        f"/api/v1/device-credentials/{second['id']}/rotate",
        json={"grace_seconds": 0},
        headers=harness.admin_headers,
    )
    assert immediate.status_code == 201
    dead = await api.client.post(
        "/api/v1/locations", json=gps(vehicle_id), headers=device(second["token"])
    )
    assert dead.status_code == 401
    rotations = await harness.audit(AuditAction.DEVICE_CREDENTIAL_ROTATE)
    assert [event.details["grace_seconds"] for event in rotations] == [300, 0]
    assert rotations[0].details["successor_key_id"] == successor["key_id"]


async def test_only_device_credential_managers_can_administer(harness: Harness) -> None:
    api = harness.replica()
    vehicle_id = await harness.vehicle()
    credential = await harness.issue(api, vehicle_id)
    viewer = await harness.login_headers(api, (await harness.user(Role.VIEWER))["email"])

    for method, path, body in (
        ("POST", f"/api/v1/vehicles/{vehicle_id}/device-credentials", {}),
        ("GET", f"/api/v1/vehicles/{vehicle_id}/device-credentials", None),
        ("POST", f"/api/v1/device-credentials/{credential['id']}/rotate", {}),
        ("POST", f"/api/v1/device-credentials/{credential['id']}/revoke", {"reason": "nope"}),
    ):
        for headers in (viewer, SERVICE):
            response = await api.client.request(method, path, json=body, headers=headers)
            assert response.status_code == 403, (method, path, headers)
    missing = await api.client.post(
        f"/api/v1/vehicles/{uuid4()}/device-credentials", json={}, headers=harness.admin_headers
    )
    assert missing.status_code == 404


async def test_concurrent_issuance_never_exceeds_the_per_vehicle_limit(harness: Harness) -> None:
    replicas = [harness.replica(device_credential_max_active_per_vehicle=2) for _ in range(3)]
    vehicle_id = await harness.vehicle()

    responses = await asyncio.gather(
        *(
            replicas[index % 3].client.post(
                f"/api/v1/vehicles/{vehicle_id}/device-credentials",
                json={},
                headers=harness.admin_headers,
            )
            for index in range(6)
        )
    )
    assert sorted(response.status_code for response in responses) == [201, 201, 409, 409, 409, 409]
    async with harness.factory() as session:
        count = await session.scalar(
            select(func.count())
            .select_from(DeviceCredential)
            .where(DeviceCredential.vehicle_id == vehicle_id)
        )
    assert count == 2


async def test_concurrent_rotations_of_one_credential_produce_one_successor(
    harness: Harness,
) -> None:
    replicas = [harness.replica() for _ in range(2)]
    vehicle_id = await harness.vehicle()
    credential = await harness.issue(replicas[0], vehicle_id)

    responses = await asyncio.gather(
        *(
            replica.client.post(
                f"/api/v1/device-credentials/{credential['id']}/rotate",
                json={"grace_seconds": 60},
                headers=harness.admin_headers,
            )
            for replica in replicas
        )
    )
    assert sorted(response.status_code for response in responses) == [201, 409]
    async with harness.factory() as session:
        rows = list(
            (
                await session.execute(
                    select(DeviceCredential).where(DeviceCredential.vehicle_id == vehicle_id)
                )
            ).scalars()
        )
    assert len(rows) == 2
    [old] = [row for row in rows if str(row.id) == credential["id"]]
    [new] = [row for row in rows if str(row.id) != credential["id"]]
    assert old.replaced_by_id == new.id
    assert len(await harness.audit(AuditAction.DEVICE_CREDENTIAL_ROTATE)) == 1


async def test_a_rotation_committed_while_waiting_for_the_lock_is_not_repeated(
    harness: Harness,
) -> None:
    """Deterministic interleaving: the second rotator read the row before the first committed."""
    from app.core.exceptions import ConflictError
    from app.schemas.device_credential import DeviceCredentialRotate
    from app.services.device_credentials import DeviceCredentialService

    api = harness.replica()
    vehicle_id = await harness.vehicle()
    credential = await harness.issue(api, vehicle_id)
    credential_id = UUID(credential["id"])

    async with harness.factory() as stale_session:
        loaded = await stale_session.get(DeviceCredential, credential_id)
        assert loaded is not None and loaded.replaced_by_id is None

        first = await api.client.post(
            f"/api/v1/device-credentials/{credential_id}/rotate",
            json={"grace_seconds": 60},
            headers=harness.admin_headers,
        )
        assert first.status_code == 201

        with pytest.raises(ConflictError, match="already been rotated"):
            await DeviceCredentialService(stale_session, harness.settings).rotate(
                credential_id, DeviceCredentialRotate(grace_seconds=60)
            )
        await stale_session.rollback()

    async with harness.factory() as session:
        count = await session.scalar(
            select(func.count())
            .select_from(DeviceCredential)
            .where(DeviceCredential.vehicle_id == vehicle_id)
        )
    assert count == 2


# -- shared rate limiting ----------------------------------------------------------------


async def test_device_ingest_budget_is_shared_by_every_replica(harness: Harness) -> None:
    limits: dict[str, Any] = {
        "device_ingest_rate_limit_per_minute": 6,
        "device_ingest_rate_limit_burst": 3,
    }
    first, second = harness.replica(**limits), harness.replica(**limits)
    vehicle_id, neighbour = await harness.vehicle(), await harness.vehicle()
    token = (await harness.issue(first, vehicle_id))["token"]
    other = (await harness.issue(first, neighbour))["token"]

    statuses = []
    for index in range(4):
        replica = (first, second)[index % 2]
        response = await replica.client.post(
            "/api/v1/locations", json=gps(vehicle_id), headers=device(token)
        )
        statuses.append(response.status_code)
    assert statuses == [202, 202, 202, 429]
    assert 1 <= int(response.headers["retry-after"]) <= 10
    assert len(first.publisher.events) + len(second.publisher.events) == 3

    # The budget is per vehicle: another device is unaffected.
    assert (
        await second.client.post("/api/v1/locations", json=gps(neighbour), headers=device(other))
    ).status_code == 202

    keys = [
        key
        async for key in harness.redis.scan_iter(
            match=f"{harness.namespace}:ratelimit:device_ingest:*"
        )
    ]
    assert len(keys) == 2
    assert all(str(vehicle_id) not in key and str(neighbour) not in key for key in keys)
    ttls = [await harness.redis.pttl(key) for key in keys]
    assert all(ttl > 0 for ttl in ttls)


async def test_failed_device_authentication_is_limited_across_replicas(harness: Harness) -> None:
    limits: dict[str, Any] = {"device_auth_failure_limit_attempts": 3}
    first, second = harness.replica(**limits), harness.replica(**limits)
    elsewhere = harness.replica(client_address="10.20.30.40", **limits)
    vehicle_id = await harness.vehicle()
    credential = await harness.issue(first, vehicle_id)
    forged = device(f"fpd_{credential['key_id']}.{'Z' * 43}")

    statuses = [
        (
            await replica.client.post("/api/v1/locations", json=gps(vehicle_id), headers=forged)
        ).status_code
        for replica in (first, second, first, second)
    ]
    assert statuses == [401, 401, 401, 429]
    # The lockout is scoped to the attacking address: the real device elsewhere still reports.
    genuine = await elsewhere.client.post(
        "/api/v1/locations", json=gps(vehicle_id), headers=device(credential["token"])
    )
    assert genuine.status_code == 202
    assert len(await harness.audit(AuditAction.DEVICE_AUTH_FAILED)) == 3


INGRESS = "10.0.0.5"


def via_ingress(client_ip: str, headers: dict[str, str]) -> dict[str, str]:
    return {**headers, "X-Forwarded-For": client_ip}


async def test_behind_a_trusted_ingress_an_attacker_cannot_lock_out_the_real_device(
    harness: Harness,
) -> None:
    limits: dict[str, Any] = {
        "device_auth_failure_limit_attempts": 3,
        "trusted_proxy_cidrs": "10.0.0.0/24",
    }
    ingress = harness.replica(client_address=INGRESS, **limits)
    direct = harness.replica(client_address="198.51.100.7", **limits)  # bypasses the ingress
    vehicle_id = await harness.vehicle()
    credential = await harness.issue(ingress, vehicle_id)
    forged = device(f"fpd_{credential['key_id']}.{'Z' * 43}")
    genuine = device(credential["token"])

    attacker = [
        (
            await ingress.client.post(
                "/api/v1/locations",
                json=gps(vehicle_id),
                headers=via_ingress("203.0.113.66", forged),
            )
        ).status_code
        for _ in range(4)
    ]
    assert attacker == [401, 401, 401, 429]
    # Same ingress, same key id, different real client: still accepted.
    real = await ingress.client.post(
        "/api/v1/locations", json=gps(vehicle_id), headers=via_ingress("203.0.113.10", genuine)
    )
    assert real.status_code == 202

    # A direct peer cannot borrow the real device's address to spend its
    # budget: forwarded headers from an untrusted peer are ignored.
    spoofed = [
        (
            await direct.client.post(
                "/api/v1/locations",
                json=gps(vehicle_id),
                headers=via_ingress("203.0.113.10", forged),
            )
        ).status_code
        for _ in range(4)
    ]
    assert spoofed == [401, 401, 401, 429]
    again = await ingress.client.post(
        "/api/v1/locations", json=gps(vehicle_id), headers=via_ingress("203.0.113.10", genuine)
    )
    assert again.status_code == 202


async def test_without_proxy_trust_every_client_behind_an_ingress_shares_one_budget(
    harness: Harness,
) -> None:
    """The M3 finding this setting fixes: the ingress address is everyone's address."""
    ingress = harness.replica(client_address=INGRESS, device_auth_failure_limit_attempts=3)
    vehicle_id = await harness.vehicle()
    credential = await harness.issue(ingress, vehicle_id)
    forged = device(f"fpd_{credential['key_id']}.{'Z' * 43}")
    for _ in range(3):
        await ingress.client.post(
            "/api/v1/locations", json=gps(vehicle_id), headers=via_ingress("203.0.113.66", forged)
        )
    locked_out = await ingress.client.post(
        "/api/v1/locations",
        json=gps(vehicle_id),
        headers=via_ingress("203.0.113.10", device(credential["token"])),
    )
    assert locked_out.status_code == 429


async def test_failed_login_budget_is_shared_by_every_replica(harness: Harness) -> None:
    limits: dict[str, Any] = {
        "auth_login_rate_limit_enabled": True,
        "auth_login_rate_limit_attempts": 2,
        "auth_login_rate_limit_window_seconds": 60.0,
    }
    first, second = harness.replica(**limits), harness.replica(**limits)
    email = (await harness.user(Role.VIEWER))["email"]

    statuses = []
    for replica, password in ((first, "wrong-1"), (second, "wrong-2"), (first, PASSWORD)):
        response = await replica.client.post(
            "/api/v1/auth/login", json={"email": email, "password": password}
        )
        statuses.append(response.status_code)
    assert statuses == [401, 401, 429]
    keys = [
        key async for key in harness.redis.scan_iter(match=f"{harness.namespace}:ratelimit:login:*")
    ]
    assert len(keys) == 1 and email not in keys[0]


async def test_limits_degrade_to_per_process_when_redis_is_unreachable(harness: Harness) -> None:
    dead = Redis.from_url(
        "redis://127.0.0.1:1/0",
        socket_connect_timeout=0.5,
        socket_timeout=0.5,
        decode_responses=True,
    )
    try:
        api = harness.replica(
            redis=dead, device_ingest_rate_limit_per_minute=1, device_ingest_rate_limit_burst=1
        )
        vehicle_id = await harness.vehicle()
        token = (await harness.issue(api, vehicle_id))["token"]
        before = RATE_LIMIT_BACKEND_FALLBACKS.labels("device_ingest")._value.get()

        first = await api.client.post(
            "/api/v1/locations", json=gps(vehicle_id), headers=device(token)
        )
        second = await api.client.post(
            "/api/v1/locations", json=gps(vehicle_id), headers=device(token)
        )

        assert first.status_code == 202, first.text  # Redis down does not stop ingestion
        assert second.status_code == 429  # ... and the process still enforces the budget
        assert RATE_LIMIT_BACKEND_FALLBACKS.labels("device_ingest")._value.get() == before + 2
        assert len(api.publisher.events) == 1
    finally:
        await dead.aclose()


# -- duplicates and replays -------------------------------------------------------------------


async def test_resent_events_are_acknowledged_once_and_tampered_replays_refused(
    harness: Harness,
) -> None:
    first, second = harness.replica(), harness.replica()
    vehicle_id = await harness.vehicle()
    token = (await harness.issue(first, vehicle_id))["token"]
    event = gps(vehicle_id)

    original = await first.client.post("/api/v1/locations", json=event, headers=device(token))
    retry = await second.client.post("/api/v1/locations", json=event, headers=device(token))
    tampered = await second.client.post(
        "/api/v1/locations", json={**event, "latitude": 48.85}, headers=device(token)
    )

    assert original.status_code == retry.status_code == 202
    assert original.json()["duplicate"] is False
    assert retry.json()["duplicate"] is True
    assert retry.json()["event_id"] == event["event_id"]
    assert tampered.status_code == 409
    assert len(first.publisher.events) == 1 and second.publisher.events == []
    [conflict] = await harness.audit(AuditAction.GPS_INGEST_CONFLICT)
    assert conflict.details["event_id"] == event["event_id"]

    # A failed publish is never remembered, so the device can retry it.
    vehicle_two = await harness.vehicle()
    token_two = (await harness.issue(first, vehicle_two))["token"]
    from app.services.gps_publisher import GpsPublishError

    flaky = harness.replica(publisher=RecordingGpsEventPublisher(fail_with=GpsPublishError("down")))
    lost = gps(vehicle_two)
    assert (
        await flaky.client.post("/api/v1/locations", json=lost, headers=device(token_two))
    ).status_code == 503
    recovered = await first.client.post("/api/v1/locations", json=lost, headers=device(token_two))
    assert recovered.status_code == 202 and recovered.json()["duplicate"] is False


class GatedPublisher:
    """Holds every publish until ``release`` is set, recording what it accepted."""

    def __init__(self) -> None:
        self.events: list[GpsEvent] = []
        self.entered = asyncio.Event()
        self.release = asyncio.Event()

    async def publish(self, event: GpsEvent) -> None:
        self.entered.set()
        await self.release.wait()
        self.events.append(event)

    async def start(self) -> None:
        return None

    async def close(self) -> None:
        return None


async def test_a_resend_racing_the_first_submission_is_never_published_twice(
    harness: Harness,
) -> None:
    gated = GatedPublisher()
    slow, other = harness.replica(publisher=gated), harness.replica()
    vehicle_id = await harness.vehicle()
    token = (await harness.issue(other, vehicle_id))["token"]
    event = gps(vehicle_id)

    # The first submission is held inside the Kafka publish (claimed, not acked).
    first = asyncio.create_task(
        slow.client.post("/api/v1/locations", json=event, headers=device(token))
    )
    await asyncio.wait_for(gated.entered.wait(), timeout=10)

    racing = await other.client.post("/api/v1/locations", json=event, headers=device(token))
    assert racing.status_code == 409
    assert racing.json()["error"]["code"] == "event_in_flight"
    assert racing.headers["Retry-After"] == "1"
    # Not a tamper signal: nothing is audited for an in-flight resend.
    assert await harness.audit(AuditAction.GPS_INGEST_CONFLICT) == []
    # The claim is bounded: a crashed first request cannot block the event forever.
    [key] = [k async for k in harness.redis.scan_iter(match=f"{harness.namespace}:ingest:event:*")]
    assert 0 < await harness.redis.ttl(key) <= harness.settings.gps_ingest_dedupe_claim_seconds

    gated.release.set()
    assert (await first).status_code == 202
    after = await other.client.post("/api/v1/locations", json=event, headers=device(token))
    assert after.status_code == 202 and after.json()["duplicate"] is True
    assert len(gated.events) == 1 and other.publisher.events == []
    assert await harness.redis.ttl(key) > harness.settings.gps_ingest_dedupe_claim_seconds


async def test_concurrent_identical_submissions_publish_exactly_once(harness: Harness) -> None:
    gated = GatedPublisher()
    replicas = [harness.replica(publisher=gated) for _ in range(3)]
    vehicle_id = await harness.vehicle()
    token = (await harness.issue(replicas[0], vehicle_id))["token"]
    event = gps(vehicle_id)

    tasks = [
        asyncio.create_task(
            replicas[i % 3].client.post("/api/v1/locations", json=event, headers=device(token))
        )
        for i in range(8)
    ]
    await asyncio.wait_for(gated.entered.wait(), timeout=10)
    # Every other request has either been refused or is waiting on the claim
    # holder; let the held publish complete.
    gated.release.set()
    responses = await asyncio.gather(*tasks)

    accepted = [r for r in responses if r.status_code == 202]
    assert len(gated.events) == 1
    assert sum(1 for r in accepted if r.json()["duplicate"] is False) == 1
    for response in responses:
        assert response.status_code == 202 or (
            response.status_code == 409 and response.json()["error"]["code"] == "event_in_flight"
        )


async def test_lost_guard_state_falls_back_to_durable_event_id_dedupe(harness: Harness) -> None:
    """A Redis restart that loses guard keys lets a resend through (at-least-once)."""
    api = harness.replica()
    vehicle_id = await harness.vehicle()
    token = (await harness.issue(api, vehicle_id))["token"]
    event = gps(vehicle_id)
    assert (
        await api.client.post("/api/v1/locations", json=event, headers=device(token))
    ).status_code == 202

    keys = [k async for k in harness.redis.scan_iter(match=f"{harness.namespace}:ingest:event:*")]
    assert len(keys) == 1
    await harness.redis.delete(*keys)  # what a restart without persistence leaves behind

    resend = await api.client.post("/api/v1/locations", json=event, headers=device(token))
    assert resend.status_code == 202 and resend.json()["duplicate"] is False
    # Published twice: PostgreSQL's unique event_id is the durable guarantee
    # (proved end to end through Kafka by the next test).
    assert len(api.publisher.events) == 2


@pytest.mark.kafka_postgres_redis
async def test_device_events_reach_postgres_exactly_once_through_real_kafka(
    harness: Harness,
) -> None:
    from tests.integration.kafka_support import delete_topics, run_persistence_until

    topic, dlq = unique("gps.events.devid-test"), unique("gps.events.devid-dlq")
    group = unique("fp-devid-test")
    settings = get_settings()
    publisher = KafkaGpsEventPublisher(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        topic=topic,
        partitions=1,
        replication_factor=1,
        delivery_timeout_seconds=15.0,
    )
    await publisher.start()
    try:
        api = harness.replica(publisher=publisher)
        vehicle_id, other = await harness.vehicle(), await harness.vehicle()
        token = (await harness.issue(api, vehicle_id))["token"]
        event = gps(vehicle_id)
        spoofed = gps(other)

        assert (
            await api.client.post("/api/v1/locations", json=event, headers=device(token))
        ).status_code == 202
        assert (
            await api.client.post("/api/v1/locations", json=event, headers=device(token))
        ).json()["duplicate"]
        assert (
            await api.client.post("/api/v1/locations", json=spoofed, headers=device(token))
        ).status_code == 403

        worker_settings = settings.model_copy(
            update={
                "kafka_gps_topic": topic,
                "kafka_gps_dlq_topic": dlq,
                "kafka_consumer_group_id": group,
                "kafka_gps_partitions": 1,
                "kafka_gps_replication_factor": 1,
                "kafka_consumer_poll_timeout_seconds": 0.2,
                "redis_key_prefix": harness.namespace,
            }
        )
        persisted = await run_persistence_until(
            worker_settings, lambda service: service.stats.received >= 1
        )
        assert persisted.service.stats.received == 1  # the resend never reached Kafka
        assert await telemetry_count(harness.factory, UUID(event["event_id"])) == 1
        assert await telemetry_count(harness.factory, UUID(spoofed["event_id"])) == 0
    finally:
        await publisher.close()
        await delete_topics(topic, dlq)
