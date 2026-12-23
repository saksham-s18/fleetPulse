"""Harness for multi-tenant API tests: real PostgreSQL, real tokens, two organizations.

Each harness instance names everything it creates with its own prefix and
deletes exactly those rows afterwards.
"""

from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from typing import Any
from uuid import UUID, uuid4

import httpx2 as httpx
from fastapi import FastAPI
from pydantic import SecretStr
from sqlalchemy import delete, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.api.dependencies import get_gps_publisher
from app.core.config import Settings, get_settings
from app.infrastructure.database import Base, get_db_session
from app.main import create_app
from app.models import (
    AuditEvent,
    IdempotencyKey,
    Organization,
    OrganizationMembership,
    User,
    UserRole,
)
from app.models.enums import MembershipStatus
from app.security.passwords import hash_password
from app.security.permissions import OrganizationRole, Role
from app.security.tokens import create_access_token
from tests.gps_publisher_fakes import RecordingGpsEventPublisher

PASSWORD = "correct-horse-battery-staple"
#: Hashing is deliberately slow; every test user shares one digest.
PASSWORD_HASH = hash_password(PASSWORD)
SERVICE_TOKEN = "tenancy-suite-service-token-0123456789"
API = "/api/v1"


def tenancy_settings(**overrides: Any) -> Settings:
    return get_settings().model_copy(
        update={
            "auth_enabled": True,
            "auth_jwt_secret": SecretStr("tenancy-suite-signing-secret-with-32-chars"),
            "auth_login_rate_limit_enabled": False,
            "auth_allow_public_registration": False,
            "organization_self_registration_enabled": True,
            "internal_service_token": SecretStr(SERVICE_TOKEN),
            **overrides,
        }
    )


@dataclass
class Actor:
    """One signed-in user, optionally pinned to an organization by header."""

    harness: "TenancyHarness"
    user_id: UUID
    email: str
    token: str
    organization_id: UUID | None = None

    def headers(self, extra: dict[str, str] | None = None) -> dict[str, str]:
        headers = {"Authorization": f"Bearer {self.token}"}
        if self.organization_id is not None:
            headers["X-Organization-ID"] = str(self.organization_id)
        return {**headers, **(extra or {})}

    async def request(
        self, method: str, path: str, *, headers: dict[str, str] | None = None, **kwargs: Any
    ) -> httpx.Response:
        return await self.harness.client.request(
            method, f"{API}{path}", headers=self.headers(headers), **kwargs
        )

    async def get(self, path: str, **kwargs: Any) -> httpx.Response:
        return await self.request("GET", path, **kwargs)

    async def post(self, path: str, json: Any = None, **kwargs: Any) -> httpx.Response:
        return await self.request("POST", path, json=json, **kwargs)

    async def patch(self, path: str, json: Any = None, **kwargs: Any) -> httpx.Response:
        return await self.request("PATCH", path, json=json, **kwargs)

    async def put(self, path: str, json: Any = None, **kwargs: Any) -> httpx.Response:
        return await self.request("PUT", path, json=json, **kwargs)

    async def delete(self, path: str, **kwargs: Any) -> httpx.Response:
        return await self.request("DELETE", path, **kwargs)

    def at(self, organization_id: UUID | None) -> "Actor":
        return Actor(self.harness, self.user_id, self.email, self.token, organization_id)


@dataclass
class TenancyHarness:
    client: httpx.AsyncClient
    app: FastAPI
    settings: Settings
    factory: async_sessionmaker[AsyncSession]
    publisher: RecordingGpsEventPublisher
    prefix: str = field(default_factory=lambda: f"tn{uuid4().hex[:10]}")
    organization_ids: list[UUID] = field(default_factory=list)

    async def organization(self, name: str = "Org", **values: Any) -> UUID:
        async with self.factory() as session:
            organization = Organization(
                name=f"{name} {self.prefix}",
                slug=f"{self.prefix}-{uuid4().hex[:8]}",
                **values,
            )
            session.add(organization)
            await session.commit()
            self.organization_ids.append(organization.id)
            return organization.id

    async def user(self, name: str = "user", *roles: Role, is_active: bool = True) -> Actor:
        email = f"{self.prefix}-{name}-{uuid4().hex[:6]}@example.test"
        async with self.factory() as session:
            user = User(id=uuid4(), email=email, password_hash=PASSWORD_HASH, is_active=is_active)
            user.roles.extend(UserRole(role=role) for role in roles)
            session.add(user)
            await session.commit()
            await session.refresh(user)
            token, _ = create_access_token(user.id, user.token_version, self.settings)
            return Actor(self, user.id, email, token)

    async def join(
        self,
        actor: Actor,
        organization_id: UUID,
        role: OrganizationRole,
        status: MembershipStatus = MembershipStatus.ACTIVE,
    ) -> UUID:
        async with self.factory() as session:
            membership = OrganizationMembership(
                organization_id=organization_id, user_id=actor.user_id, role=role, status=status
            )
            session.add(membership)
            await session.commit()
            return membership.id

    async def member(self, organization_id: UUID, role: OrganizationRole) -> Actor:
        """A new user with exactly this one membership, pinned to it."""
        actor = await self.user(role.value)
        await self.join(actor, organization_id, role)
        return actor.at(organization_id)

    async def membership_id(self, actor: Actor, organization_id: UUID) -> UUID:
        async with self.factory() as session:
            found = await session.scalar(
                select(OrganizationMembership.id).where(
                    OrganizationMembership.organization_id == organization_id,
                    OrganizationMembership.user_id == actor.user_id,
                )
            )
            assert found is not None
            return found

    async def audit_events(self, organization_id: UUID, action: str) -> list[AuditEvent]:
        async with self.factory() as session:
            rows = await session.execute(
                select(AuditEvent)
                .where(AuditEvent.organization_id == organization_id, AuditEvent.action == action)
                .order_by(AuditEvent.occurred_at)
            )
            return list(rows.scalars())

    async def forget_organizations_named(self) -> None:
        """Track organizations the API itself created (their names carry the prefix)."""
        async with self.factory() as session:
            rows = await session.scalars(
                select(Organization.id).where(Organization.name.contains(self.prefix))
            )
            self.organization_ids = list({*self.organization_ids, *rows})

    async def _delete_unowned_children(self, session: AsyncSession, ids: list[UUID]) -> None:
        """Rows without an owner column that would block deleting their parents."""
        tables = Base.metadata.tables
        for child, column, parent in (
            ("shipment_route_assignments", "shipment_id", "shipments"),
            ("route_revisions", "route_id", "routes"),
            ("vehicle_stops", "vehicle_id", "vehicles"),
            ("vehicle_trips", "vehicle_id", "vehicles"),
            ("gps_telemetry", "vehicle_id", "vehicles"),
        ):
            owned = select(tables[parent].c.id).where(tables[parent].c.organization_id.in_(ids))
            await session.execute(delete(tables[child]).where(tables[child].c[column].in_(owned)))

    async def cleanup(self) -> None:
        await self.forget_organizations_named()
        ids = self.organization_ids
        async with self.factory() as session:
            users = select(User.id).where(User.email.contains(self.prefix))
            await session.execute(
                delete(AuditEvent).where(
                    or_(AuditEvent.organization_id.in_(ids), AuditEvent.actor_user_id.in_(users))
                )
            )
            await session.execute(
                delete(IdempotencyKey).where(
                    or_(*(IdempotencyKey.scope.contains(str(i)) for i in ids))
                )
            ) if ids else None
            await self._delete_unowned_children(session, ids)
            # Children first; only tables that carry an owner column.
            for table in reversed(Base.metadata.sorted_tables):
                if "organization_id" in table.c and table.name != "audit_events":
                    if table.name == "devices":
                        await session.execute(
                            update(table)
                            .where(table.c.organization_id.in_(ids))
                            .values(vehicle_id=None, bound_at=None)
                        )
                    await session.execute(delete(table).where(table.c.organization_id.in_(ids)))
            await session.execute(delete(Organization).where(Organization.id.in_(ids)))
            await session.execute(delete(User).where(User.email.contains(self.prefix)))
            await session.commit()


async def tenancy_harness(
    factory: async_sessionmaker[AsyncSession], **overrides: Any
) -> AsyncIterator[TenancyHarness]:
    settings = tenancy_settings(**overrides)
    app = create_app(settings)
    app.state.db_session_factory = factory

    async def session_override() -> AsyncIterator[AsyncSession]:
        async with factory() as session:
            yield session

    publisher = RecordingGpsEventPublisher()
    app.dependency_overrides[get_db_session] = session_override
    app.dependency_overrides[get_gps_publisher] = lambda: publisher
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        harness = TenancyHarness(client, app, settings, factory, publisher)
        try:
            yield harness
        finally:
            await harness.cleanup()


def vehicle_body(**overrides: Any) -> dict[str, Any]:
    return {
        "registration_number": f"TN-{uuid4().hex[:10]}".upper(),
        "vehicle_type": "van",
        **overrides,
    }


def driver_body(**overrides: Any) -> dict[str, Any]:
    token = uuid4().hex
    return {
        "full_name": "Test Driver",
        "phone": f"+4915{int(token[:8], 16) % 10**9:09d}",
        "license_number": f"LIC-{token[:12]}".upper(),
        **overrides,
    }


def shipment_body(**overrides: Any) -> dict[str, Any]:
    return {
        "reference": f"SHP-{uuid4().hex[:10]}".upper(),
        "origin": {"name": "Hub", "latitude": 52.52, "longitude": 13.405},
        "destination": {"name": "Customer", "latitude": 52.6, "longitude": 13.5},
        **overrides,
    }


async def created(response: httpx.Response) -> dict[str, Any]:
    assert response.status_code == 201, response.text
    body: dict[str, Any] = response.json()
    return body
