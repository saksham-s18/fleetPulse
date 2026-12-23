"""Authentication, authorization and audit behaviour against real PostgreSQL."""

from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from datetime import UTC, datetime
from uuid import UUID, uuid4

import httpx2 as httpx
import pytest
import pytest_asyncio
from fastapi import FastAPI
from fastapi.testclient import TestClient
from pydantic import SecretStr
from sqlalchemy import delete, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.api.dependencies import get_gps_publisher
from app.core.config import Settings, get_settings
from app.core.exceptions import ConflictError
from app.infrastructure.database import get_db_session
from app.main import create_app
from app.models import (
    Alert,
    AlertTransition,
    AuditEvent,
    Route,
    RouteRevision,
    User,
    UserRole,
    Vehicle,
)
from app.models.enums import AlertSeverity, AlertStatus, AlertType, VehicleStatus
from app.schemas.user import UserCreate
from app.security.passwords import hash_password
from app.security.permissions import Role
from app.services.audit import AuditAction, sanitize_details
from app.services.users import UserService
from tests.gps_publisher_fakes import RecordingGpsEventPublisher
from tests.integration.db_helpers import unique

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

JWT_SECRET = "integration-test-signing-secret-with-32-chars"
PASSWORD = "correct-horse-battery-staple"


@dataclass
class AuthHarness:
    client: httpx.AsyncClient
    app: FastAPI
    settings: Settings
    factory: async_sessionmaker[AsyncSession]
    prefix: str
    started_at: datetime
    admin_email: str
    created_vehicle_ids: list[UUID] = field(default_factory=list)
    created_alert_ids: list[UUID] = field(default_factory=list)

    async def login(self, email: str, password: str = PASSWORD) -> httpx.Response:
        return await self.client.post(
            "/api/v1/auth/login", json={"email": email, "password": password}
        )

    async def token(self, email: str, password: str = PASSWORD) -> str:
        response = await self.login(email, password)
        assert response.status_code == 200, response.text
        return str(response.json()["access_token"])

    def bearer(self, token: str) -> dict[str, str]:
        return {"Authorization": f"Bearer {token}"}


def _auth_settings() -> Settings:
    return get_settings().model_copy(
        update={
            "auth_enabled": True,
            "auth_jwt_secret": SecretStr(JWT_SECRET),
            "auth_login_rate_limit_enabled": False,
            "auth_allow_public_registration": False,
        }
    )


def _build_app(settings: Settings, factory: async_sessionmaker[AsyncSession]) -> FastAPI:
    app = create_app(settings)
    app.state.db_session_factory = factory

    async def session_override() -> AsyncIterator[AsyncSession]:
        async with factory() as session:
            yield session

    app.dependency_overrides[get_db_session] = session_override
    publisher = RecordingGpsEventPublisher()
    app.dependency_overrides[get_gps_publisher] = lambda: publisher
    return app


async def _create_user(
    factory: async_sessionmaker[AsyncSession],
    *,
    email: str,
    roles: list[Role],
    is_active: bool = True,
) -> UUID:
    async with factory() as session:
        user = User(
            email=email,
            password_hash=hash_password(PASSWORD),
            is_active=is_active,
        )
        for role in roles:
            user.roles.append(UserRole(role=role))
        session.add(user)
        await session.commit()
        await session.refresh(user)
        return user.id


async def _create_vehicle(factory: async_sessionmaker[AsyncSession]) -> UUID:
    async with factory() as session:
        vehicle = Vehicle(
            registration_number=unique("AUTH-REG"),
            vehicle_type="van",
            status=VehicleStatus.ACTIVE,
            device_id=unique("AUTH-DEV"),
        )
        session.add(vehicle)
        await session.commit()
        await session.refresh(vehicle)
        return vehicle.id


async def _create_open_alert(factory: async_sessionmaker[AsyncSession], vehicle_id: UUID) -> UUID:
    async with factory() as session:
        alert = Alert(
            type=AlertType.VEHICLE_INACTIVE,
            severity=AlertSeverity.WARNING,
            status=AlertStatus.OPEN,
            vehicle_id=vehicle_id,
            dedupe_key=unique("auth-alert"),
            title="Vehicle silent",
            message="No telemetry for the test vehicle.",
            occurred_at=datetime.now(UTC),
            details={},
        )
        session.add(alert)
        await session.flush()
        session.add(
            AlertTransition(
                alert_id=alert.id,
                from_status=None,
                to_status=AlertStatus.OPEN,
                actor="system",
                note="alert raised",
            )
        )
        await session.commit()
        return alert.id


async def _audit_events(factory: async_sessionmaker[AsyncSession], action: str) -> list[AuditEvent]:
    async with factory() as session:
        rows = await session.execute(
            select(AuditEvent).where(AuditEvent.action == action).order_by(AuditEvent.occurred_at)
        )
        return list(rows.scalars())


@pytest_asyncio.fixture
async def auth_api(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> AsyncIterator[AuthHarness]:
    settings = _auth_settings()
    app = _build_app(settings, db_session_factory)
    prefix = f"auth-{uuid4().hex[:8]}"
    admin_email = f"{prefix}-admin@example.test"
    started_at = datetime.now(UTC)
    await _create_user(db_session_factory, email=admin_email, roles=[Role.FLEET_ADMIN])
    harness = AuthHarness(
        client=httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://testserver"
        ),
        app=app,
        settings=settings,
        factory=db_session_factory,
        prefix=prefix,
        started_at=started_at,
        admin_email=admin_email,
    )
    try:
        yield harness
    finally:
        await harness.client.aclose()
        async with db_session_factory() as session:
            if harness.created_alert_ids:
                alert_ids = select(Alert.id).where(Alert.id.in_(harness.created_alert_ids))
                await session.execute(
                    delete(AlertTransition).where(AlertTransition.alert_id.in_(alert_ids))
                )
                await session.execute(delete(Alert).where(Alert.id.in_(harness.created_alert_ids)))
            for vehicle_id in harness.created_vehicle_ids:
                await session.execute(delete(Alert).where(Alert.vehicle_id == vehicle_id))
                await session.execute(delete(Vehicle).where(Vehicle.id == vehicle_id))
            # Audit rows created by this test are identified by their timestamp;
            # the suite is serial, so this cannot race another test.
            await session.execute(delete(AuditEvent).where(AuditEvent.occurred_at >= started_at))
            await session.execute(delete(User).where(User.email.like(f"{prefix}-%")))
            await session.commit()


async def test_login_returns_tokens_and_me_describes_the_user(
    auth_api: AuthHarness,
) -> None:
    admin_token = await auth_api.token(auth_api.admin_email)
    me = await auth_api.client.get("/api/v1/auth/me", headers=auth_api.bearer(admin_token))

    assert me.status_code == 200
    body = me.json()
    assert body["email"] == auth_api.admin_email
    assert body["roles"] == [Role.FLEET_ADMIN.value]
    assert body["is_active"] is True
    assert "password_hash" not in me.text
    assert "access_token" not in me.text


async def test_unknown_and_wrong_password_are_indistinguishable(
    auth_api: AuthHarness,
) -> None:
    unknown = await auth_api.login("nobody@example.test")
    wrong = await auth_api.login(auth_api.admin_email, "not-the-password")

    assert unknown.status_code == wrong.status_code == 401
    assert unknown.json() == wrong.json()
    assert unknown.json()["error"]["message"] == "Invalid email or password."


async def test_inactive_user_cannot_log_in(auth_api: AuthHarness) -> None:
    email = f"{auth_api.prefix}-inactive@example.test"
    await _create_user(auth_api.factory, email=email, roles=[Role.VIEWER], is_active=False)

    response = await auth_api.login(email)
    assert response.status_code == 401
    assert response.json()["error"]["message"] == "Invalid email or password."


async def test_protected_routes_reject_missing_or_invalid_tokens(
    auth_api: AuthHarness,
) -> None:
    anonymous = await auth_api.client.get("/api/v1/vehicles")
    invalid = await auth_api.client.get("/api/v1/vehicles", headers=auth_api.bearer("not-a-jwt"))

    assert anonymous.status_code == 401
    assert anonymous.headers["www-authenticate"] == "Bearer"
    assert invalid.status_code == 401


async def test_health_probes_stay_public(auth_api: AuthHarness) -> None:
    live = await auth_api.client.get("/health/live")
    assert live.status_code == 200


async def test_viewer_is_read_only_and_fleet_admin_can_mutate(
    auth_api: AuthHarness,
) -> None:
    viewer_email = f"{auth_api.prefix}-viewer@example.test"
    await _create_user(auth_api.factory, email=viewer_email, roles=[Role.VIEWER])
    viewer_token = await auth_api.token(viewer_email)

    read = await auth_api.client.get("/api/v1/vehicles", headers=auth_api.bearer(viewer_token))
    write = await auth_api.client.post(
        "/api/v1/vehicles",
        headers=auth_api.bearer(viewer_token),
        json={"registration_number": unique("DENIED"), "vehicle_type": "van"},
    )
    assert read.status_code == 200
    assert write.status_code == 403
    assert write.json()["error"]["code"] == "forbidden"

    admin_token = await auth_api.token(auth_api.admin_email)
    created = await auth_api.client.post(
        "/api/v1/vehicles",
        headers=auth_api.bearer(admin_token),
        json={"registration_number": unique("ALLOWED"), "vehicle_type": "van"},
    )
    assert created.status_code == 201, created.text
    auth_api.created_vehicle_ids.append(UUID(created.json()["id"]))

    denied_events = await _audit_events(auth_api.factory, AuditAction.AUTHZ_DENIED)
    assert any(event.outcome == "denied" for event in denied_events)
    created_events = await _audit_events(auth_api.factory, AuditAction.VEHICLE_CREATE)
    me = await auth_api.client.get("/api/v1/auth/me", headers=auth_api.bearer(admin_token))
    assert UUID(me.json()["id"]) in {event.actor_user_id for event in created_events}


async def test_fleet_admin_can_provision_users_and_roles(
    auth_api: AuthHarness,
) -> None:
    admin_token = await auth_api.token(auth_api.admin_email)
    email = f"{auth_api.prefix}-provisioned@example.test"

    created = await auth_api.client.post(
        "/api/v1/users",
        headers=auth_api.bearer(admin_token),
        json={
            "email": email,
            "password": PASSWORD,
            "roles": ["viewer", "alert_operator"],
        },
    )
    assert created.status_code == 201, created.text
    assert created.json()["roles"] == ["alert_operator", "viewer"]

    login = await auth_api.login(email)
    assert login.status_code == 200


async def test_alert_operator_acknowledges_with_authenticated_attribution(
    auth_api: AuthHarness,
) -> None:
    operator_email = f"{auth_api.prefix}-operator@example.test"
    operator_id = await _create_user(
        auth_api.factory, email=operator_email, roles=[Role.ALERT_OPERATOR]
    )
    vehicle_id = await _create_vehicle(auth_api.factory)
    auth_api.created_vehicle_ids.append(vehicle_id)
    alert_id = await _create_open_alert(auth_api.factory, vehicle_id)
    auth_api.created_alert_ids.append(alert_id)
    token = await auth_api.token(operator_email)

    response = await auth_api.client.post(
        f"/api/v1/alerts/{alert_id}/acknowledge",
        headers=auth_api.bearer(token),
        json={"actor": "spoofed-free-text", "note": "on it"},
    )
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["acknowledged_by"] == f"user:{operator_id}"
    assert body["history"][-1]["actor_user_id"] == str(operator_id)

    async with auth_api.factory() as session:
        alert = await session.get(Alert, alert_id)
        assert alert is not None and alert.acknowledged_by_user_id == operator_id
    events = await _audit_events(auth_api.factory, AuditAction.ALERT_ACKNOWLEDGE)
    assert any(event.actor_user_id == operator_id for event in events)


async def test_refresh_rotation_and_replay_revoke_every_session(
    auth_api: AuthHarness,
) -> None:
    login = await auth_api.login(auth_api.admin_email)
    original_access = login.json()["access_token"]
    original_refresh = login.json()["refresh_token"]

    rotated = await auth_api.client.post(
        "/api/v1/auth/refresh", json={"refresh_token": original_refresh}
    )
    assert rotated.status_code == 200, rotated.text
    new_refresh = rotated.json()["refresh_token"]
    assert new_refresh != original_refresh

    replay = await auth_api.client.post(
        "/api/v1/auth/refresh", json={"refresh_token": original_refresh}
    )
    assert replay.status_code == 401

    # Replay detection bumps the token version, so both the original access
    # token and the rotated access token stop working.
    for token in (original_access, rotated.json()["access_token"]):
        me = await auth_api.client.get("/api/v1/auth/me", headers=auth_api.bearer(token))
        assert me.status_code == 401

    after = await auth_api.client.post("/api/v1/auth/refresh", json={"refresh_token": new_refresh})
    assert after.status_code == 401


async def test_logout_revokes_access_and_refresh_tokens(
    auth_api: AuthHarness,
) -> None:
    login = await auth_api.login(auth_api.admin_email)
    access = login.json()["access_token"]
    refresh = login.json()["refresh_token"]

    logout = await auth_api.client.post(
        "/api/v1/auth/logout",
        headers=auth_api.bearer(access),
        json={"refresh_token": refresh},
    )
    assert logout.status_code == 204

    me = await auth_api.client.get("/api/v1/auth/me", headers=auth_api.bearer(access))
    refreshed = await auth_api.client.post("/api/v1/auth/refresh", json={"refresh_token": refresh})
    assert me.status_code == 401
    assert refreshed.status_code == 401


async def test_deactivating_a_user_invalidates_their_live_access_token(
    auth_api: AuthHarness,
) -> None:
    email = f"{auth_api.prefix}-deactivated@example.test"
    user_id = await _create_user(auth_api.factory, email=email, roles=[Role.VIEWER])
    token = await auth_api.token(email)
    admin_token = await auth_api.token(auth_api.admin_email)

    updated = await auth_api.client.patch(
        f"/api/v1/users/{user_id}",
        headers=auth_api.bearer(admin_token),
        json={"is_active": False},
    )
    assert updated.status_code == 200, updated.text

    me = await auth_api.client.get("/api/v1/auth/me", headers=auth_api.bearer(token))
    assert me.status_code == 401

    events = await _audit_events(auth_api.factory, AuditAction.USER_DEACTIVATE)
    assert any(event.actor_user_id is not None for event in events)


async def test_multi_role_user_receives_the_union_of_permissions(
    auth_api: AuthHarness,
) -> None:
    email = f"{auth_api.prefix}-multi@example.test"
    await _create_user(auth_api.factory, email=email, roles=[Role.VIEWER, Role.REPLAY_OPERATOR])
    token = await auth_api.token(email)

    vehicles = await auth_api.client.get("/api/v1/vehicles", headers=auth_api.bearer(token))
    replay_jobs = await auth_api.client.get("/api/v1/replay-jobs", headers=auth_api.bearer(token))
    users = await auth_api.client.get("/api/v1/users", headers=auth_api.bearer(token))

    assert vehicles.status_code == 200
    assert replay_jobs.status_code == 200
    assert users.status_code == 403


async def test_role_changes_take_effect_on_the_next_request(
    auth_api: AuthHarness,
) -> None:
    email = f"{auth_api.prefix}-role-change@example.test"
    user_id = await _create_user(auth_api.factory, email=email, roles=[Role.VIEWER])
    token = await auth_api.token(email)
    admin_token = await auth_api.token(auth_api.admin_email)

    denied = await auth_api.client.get("/api/v1/users", headers=auth_api.bearer(token))
    assert denied.status_code == 403

    promoted = await auth_api.client.patch(
        f"/api/v1/users/{user_id}",
        headers=auth_api.bearer(admin_token),
        json={"roles": [Role.VIEWER.value, Role.FLEET_ADMIN.value]},
    )
    assert promoted.status_code == 200, promoted.text

    # The same access token now grants the new permission: roles are re-read.
    allowed = await auth_api.client.get("/api/v1/users", headers=auth_api.bearer(token))
    assert allowed.status_code == 200

    demoted = await auth_api.client.patch(
        f"/api/v1/users/{user_id}",
        headers=auth_api.bearer(admin_token),
        json={"roles": [Role.VIEWER.value]},
    )
    assert demoted.status_code == 200, demoted.text

    denied_again = await auth_api.client.get("/api/v1/users", headers=auth_api.bearer(token))
    assert denied_again.status_code == 403


async def test_service_token_can_ingest_gps_but_not_administer(
    auth_api: AuthHarness,
) -> None:
    settings = auth_api.settings.model_copy(
        update={"internal_service_token": SecretStr("service-token-" + "x" * 24)}
    )
    app = _build_app(settings, auth_api.factory)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        headers = {
            "X-Service-Token": settings.internal_service_token.get_secret_value()  # type: ignore[union-attr]
        }

        vehicle_id = await _create_vehicle(auth_api.factory)
        auth_api.created_vehicle_ids.append(vehicle_id)
        ingest = await client.post(
            "/api/v1/locations",
            headers=headers,
            json={
                "event_id": str(uuid4()),
                "vehicle_id": str(vehicle_id),
                "latitude": 52.52,
                "longitude": 13.405,
                "speed_kmph": 30.0,
                "recorded_at": datetime.now(UTC).isoformat(),
            },
        )
        assert ingest.status_code == 202, ingest.text

        forbidden = await client.get("/api/v1/users", headers=headers)
        invalid = await client.get("/api/v1/vehicles", headers={"X-Service-Token": "wrong-token"})
        assert forbidden.status_code == 403
        assert invalid.status_code == 401


async def test_public_registration_is_disabled_by_default(
    auth_api: AuthHarness,
) -> None:
    response = await auth_api.client.post(
        "/api/v1/auth/register",
        json={
            "email": f"{auth_api.prefix}-register@example.test",
            "password": PASSWORD,
        },
    )
    assert response.status_code == 403


async def test_public_registration_can_be_enabled_for_viewers_only(
    auth_api: AuthHarness,
) -> None:
    settings = auth_api.settings.model_copy(update={"auth_allow_public_registration": True})
    app = _build_app(settings, auth_api.factory)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        email = f"{auth_api.prefix}-selfserve@example.test"
        response = await client.post(
            "/api/v1/auth/register", json={"email": email, "password": PASSWORD}
        )
        assert response.status_code == 201, response.text
        token = response.json()["access_token"]
        me = await client.get("/api/v1/auth/me", headers={"Authorization": f"Bearer {token}"})
        assert me.status_code == 200
        assert me.json()["roles"] == [Role.VIEWER.value]


async def test_login_rate_limit_returns_429_with_retry_after(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    settings = _auth_settings().model_copy(
        update={
            "auth_login_rate_limit_enabled": True,
            "auth_login_rate_limit_attempts": 2,
            "auth_login_rate_limit_window_seconds": 60.0,
        }
    )
    app = _build_app(settings, db_session_factory)
    email = f"auth-rate-{uuid4().hex[:8]}@example.test"
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        first = await client.post("/api/v1/auth/login", json={"email": email, "password": "x" * 12})
        second = await client.post(
            "/api/v1/auth/login", json={"email": email, "password": "x" * 12}
        )
        third = await client.post("/api/v1/auth/login", json={"email": email, "password": "x" * 12})
        assert first.status_code == 401
        assert second.status_code == 401
        assert third.status_code == 429
        assert third.headers["retry-after"]


async def test_metrics_token_is_optional_and_enforced_when_set() -> None:
    base = get_settings().model_copy(update={"metrics_enabled": True, "auth_enabled": False})
    open_app = create_app(base)
    with TestClient(open_app) as client:
        assert client.get("/metrics").status_code == 200

    protected_settings = base.model_copy(
        update={"metrics_auth_token": SecretStr("metrics-token-" + "y" * 16)}
    )
    protected_app = create_app(protected_settings)
    with TestClient(protected_app) as client:
        denied = client.get("/metrics")
        allowed = client.get(
            "/metrics",
            headers={
                "Authorization": (
                    f"Bearer {protected_settings.metrics_auth_token.get_secret_value()}"  # type: ignore[union-attr]
                )
            },
        )
        assert denied.status_code == 401
        assert allowed.status_code == 200


async def test_audit_metadata_never_contains_credentials() -> None:
    cleaned = sanitize_details(
        {
            "password": "hunter2",
            "refresh_token": "secret",
            "access_token": "secret",
            "authorization": "Bearer secret",
            "safe": "kept",
            "nested": {"api_key": "nope", "count": 2},
        }
    )
    assert cleaned == {"safe": "kept", "nested": {"count": 2}}


async def test_user_service_rejects_duplicate_email(auth_api: AuthHarness) -> None:
    async with auth_api.factory() as session:
        service = UserService(session, auth_api.settings)
        with pytest.raises(ConflictError):
            await service.create(
                UserCreate(
                    email=auth_api.admin_email,
                    password=PASSWORD,
                    roles=[Role.VIEWER],
                )
            )


async def test_route_plans_and_intelligence_follow_rbac_and_are_audited(
    auth_api: AuthHarness,
) -> None:
    viewer_email = f"{auth_api.prefix}-route-viewer@example.test"
    await _create_user(auth_api.factory, email=viewer_email, roles=[Role.VIEWER])
    viewer = auth_api.bearer(await auth_api.token(viewer_email))
    admin = auth_api.bearer(await auth_api.token(auth_api.admin_email))
    body = {
        "name": unique("rbac-route"),
        "stops": [
            {"latitude": -50.0, "longitude": 10.0},
            {"latitude": -50.0, "longitude": 10.2},
        ],
    }

    assert (await auth_api.client.get("/api/v1/routes")).status_code == 401
    denied = await auth_api.client.post("/api/v1/routes", json=body, headers=viewer)
    assert denied.status_code == 403
    created = await auth_api.client.post("/api/v1/routes", json=body, headers=admin)
    assert created.status_code == 201, created.text
    route_id = UUID(created.json()["id"])
    try:
        assert (
            await auth_api.client.get(f"/api/v1/routes/{route_id}", headers=viewer)
        ).status_code == 200
        revise = await auth_api.client.post(
            f"/api/v1/routes/{route_id}/revisions",
            json={"stops": body["stops"]},
            headers=viewer,
        )
        assert revise.status_code == 403
        unknown_shipment = uuid4()
        assign = await auth_api.client.put(
            f"/api/v1/shipments/{unknown_shipment}/route",
            json={"route_id": str(route_id)},
            headers=viewer,
        )
        assert assign.status_code == 403
        intelligence = await auth_api.client.get(
            f"/api/v1/shipments/{unknown_shipment}/intelligence", headers=viewer
        )
        assert intelligence.status_code == 404  # permitted, the object does not exist

        audited = await _audit_events(auth_api.factory, AuditAction.ROUTE_CREATE)
        me = await auth_api.client.get("/api/v1/auth/me", headers=admin)
        assert any(
            event.resource_id == str(route_id) and event.actor_user_id == UUID(me.json()["id"])
            for event in audited
        )
    finally:
        async with auth_api.factory() as session:
            await session.execute(delete(RouteRevision).where(RouteRevision.route_id == route_id))
            await session.execute(delete(Route).where(Route.id == route_id))
            await session.commit()
