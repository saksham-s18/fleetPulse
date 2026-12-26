"""Whose demo it is: the person who signs in, and the organization they work in."""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.models import MembershipStatus, OrganizationMembership
from simulator.api import ApiClient
from simulator.demo.records import DemoError
from simulator.devices import SimulatedDevices

#: Access tokens live 15 minutes; a seed can take longer on a slow computer.
_RENEW_AFTER = timedelta(minutes=10)
_ROLES = ("owner", "admin")


@dataclass(frozen=True, slots=True)
class Membership:
    organization_id: UUID
    name: str
    role: str


class Account:
    """A signed-in person, working in one organization."""

    def __init__(
        self,
        api_url: str,
        email: str,
        password: str,
        *,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self._url = api_url
        self._login = SimulatedDevices(api_url, email, password)
        self._clock = clock
        self._renewing = asyncio.Lock()
        self._client: ApiClient | None = None
        self._since = clock()
        self._organization: dict[str, str] = {}
        self.user_id: UUID

    async def open(self, wanted: str | None) -> Membership:
        """Sign in and choose the organization that every later request is for."""
        self.user_id = UUID((await self.request("GET", "/api/v1/auth/me"))["id"])
        found = await self.request("GET", "/api/v1/organizations")
        membership = choose(
            [
                Membership(
                    UUID(item["organization"]["id"]), item["organization"]["name"], item["role"]
                )
                for item in found
                if item["membership_status"] == "active"
            ],
            wanted,
        )
        self._organization = {"X-Organization-ID": str(membership.organization_id)}
        return membership

    async def request(
        self,
        method: str,
        path: str,
        *,
        body: dict[str, Any] | None = None,
        query: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
    ) -> Any:
        client = await self._signed_in()
        merged = {**(headers or {}), **self._organization}
        return await client.request(method, path, body=body, query=query, headers=merged)

    async def _signed_in(self) -> ApiClient:
        async with self._renewing:
            if self._client is None or self._clock() - self._since > _RENEW_AFTER:
                self._since = self._clock()
                self._client = ApiClient(self._url, access_token=await self._login.sign_in())
            return self._client


def choose(memberships: Sequence[Membership], wanted: str | None) -> Membership:
    """The organization that is meant, and never a guess."""
    if not memberships:
        raise DemoError(
            "This account has no organization. Create one in the web application first."
        )
    if wanted is None:
        if len(memberships) > 1:
            raise DemoError(
                "This account has several organizations. Say which one with "
                f"--organization <id>:\n{_listed(memberships)}"
            )
        chosen = memberships[0]
    else:
        term = wanted.strip().casefold()
        matches = [
            item
            for item in memberships
            if term in (str(item.organization_id), item.name.casefold())
        ]
        if not matches:
            raise DemoError(
                f"This account is not a member of {wanted!r}. Its organizations:\n"
                f"{_listed(memberships)}"
            )
        if len(matches) > 1:
            raise DemoError(
                f"Several organizations have this name; use the id instead:\n{_listed(matches)}"
            )
        chosen = matches[0]
    if chosen.role not in _ROLES:
        raise DemoError(
            f"Demo data can be changed by an owner or an admin; in {chosen.name!r} your role "
            f"is {chosen.role.replace('_', ' ')}."
        )
    return chosen


def confirmed(name: str, given: str | None, ask: Callable[[str], str] = input) -> bool:
    """Whether the person has named the organization."""
    if given is None:
        try:
            given = ask(f"To go on, type the name of the organization ({name}): ")
        except EOFError:
            return False
    return given.strip() == name


async def require_membership(
    factory: async_sessionmaker[AsyncSession], organization_id: UUID, user_id: UUID
) -> None:
    """The API and the database that this command is connected to must be the same."""
    async with factory() as session:
        role = await session.scalar(
            select(OrganizationMembership.role).where(
                OrganizationMembership.organization_id == organization_id,
                OrganizationMembership.user_id == user_id,
                OrganizationMembership.status == MembershipStatus.ACTIVE,
            )
        )
    if role not in _ROLES:
        raise DemoError(
            "The database does not know this account as an owner or an admin of the "
            "organization. Do --api-url and DATABASE_URL belong to the same installation?"
        )


def _listed(memberships: Sequence[Membership]) -> str:
    return "\n".join(
        f"  {item.organization_id}  {item.name} ({item.role.replace('_', ' ')})"
        for item in memberships
    )
