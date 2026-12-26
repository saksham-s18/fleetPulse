"""The demo seed against the real API and the real event handlers, without Kafka."""

from __future__ import annotations

import asyncio
from dataclasses import replace
from datetime import datetime
from pathlib import Path
from typing import Any
from uuid import UUID

import httpx2 as httpx
from redis.asyncio import Redis
from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import get_settings
from app.infrastructure.database import Base
from app.repositories.live_location import LiveLocationRepository
from app.schemas.gps import GpsEvent
from app.security.permissions import OrganizationRole
from app.services.durable_gps_handler import DurableGpsEventHandler
from app.services.evaluation_handler import EvaluationGpsEventHandler
from app.services.geofence_evaluation import GeofenceEvaluator
from app.services.gps_telemetry import GpsTelemetryService
from app.services.intelligence.config import IntelligenceConfig
from app.services.intelligence.engine import IntelligenceEngine
from app.services.live_location import LiveLocationService
from app.services.live_location_handler import LiveLocationGpsEventHandler
from app.services.route_deviation import RouteDeviationConfig, RouteDeviationEvaluator
from app.services.shipment_association import ShipmentAssociationGuard
from simulator.api import ApiError
from simulator.demo.journeys import Drive, drives
from simulator.demo.records import DemoRecords
from simulator.demo.seed import Seeder
from simulator.demo.store import DemoStore
from tests.integration.tenancy_support import API, Actor, TenancyHarness


def sparse(anchor: datetime) -> list[Drive]:
    """The same journeys with a sixth of the positions, for tests that do not count them."""
    return [
        replace(
            drive,
            fixes=tuple(
                fix
                for index, fix in enumerate(drive.fixes)
                if index % 12 == 0 or index >= len(drive.fixes) - 5
            ),
        )
        for drive in drives(anchor)
    ]


class Interrupted(RuntimeError):
    """Stands for a seed that was killed."""


class ApiOfActor:
    """What :class:`simulator.api.ApiClient` does, inside this process."""

    def __init__(self, actor: Actor) -> None:
        self.actor = actor
        self.changes = 0
        self.fail_after: int | None = None

    async def request(
        self,
        method: str,
        path: str,
        *,
        body: dict[str, Any] | None = None,
        query: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
    ) -> Any:
        if method != "GET":
            if self.fail_after is not None and self.changes >= self.fail_after:
                raise Interrupted
            self.changes += 1
        response = await self.actor.request(
            method, path.removeprefix(API), json=body, params=query, headers=headers
        )
        if response.is_error:
            raise ApiError(method, path, response.status_code, response.text)
        return response.json() if response.content else None


class Workers:
    """The handlers as app/workers/gps_worker.py and evaluation_worker.py build them."""

    def __init__(self, factory: async_sessionmaker[AsyncSession], redis: Redis) -> None:
        settings = get_settings()
        self.live = LiveLocationRepository(redis, prefix=settings.redis_key_prefix)
        self.telemetry = DurableGpsEventHandler(
            GpsTelemetryService(factory),
            LiveLocationGpsEventHandler(
                LiveLocationService(
                    self.live, stale_after_seconds=settings.redis_location_stale_after_seconds
                )
            ),
        )
        self.evaluation = EvaluationGpsEventHandler(
            GeofenceEvaluator(factory, cache_ttl_seconds=0),
            RouteDeviationEvaluator(
                factory,
                RouteDeviationConfig(
                    enabled=True,
                    threshold_meters=settings.route_deviation_threshold_meters,
                    min_consecutive_events=settings.route_deviation_min_consecutive_events,
                    clear_ratio=settings.route_deviation_clear_ratio,
                ),
                cache_ttl_seconds=0,
            ),
            IntelligenceEngine(factory, IntelligenceConfig.from_settings(settings)),
            associations=ShipmentAssociationGuard(factory),
        )

    async def handle(self, event: GpsEvent) -> None:
        await self.telemetry.handle(event)
        await self.evaluation.handle(event)


class DevicePublisher:
    """Sends as a device does, then does the workers' part of the work."""

    def __init__(self, harness: TenancyHarness, workers: Workers, tokens: dict[UUID, str]) -> None:
        self._harness = harness
        self._workers = workers
        self._tokens = tokens
        self.sent = 0

    async def publish(self, event: GpsEvent) -> None:
        # A position on its way arrives, even if its sender is stopped.
        await asyncio.shield(self._deliver(event))

    async def _deliver(self, event: GpsEvent) -> None:
        response: httpx.Response = await self._harness.client.post(
            f"{API}/locations",
            json=event.model_dump(mode="json"),
            headers={"X-Device-Token": self._tokens[event.vehicle_id]},
        )
        assert response.status_code == 202, response.text
        await self._workers.handle(event)
        self.sent += 1

    async def close(self) -> None:
        return None


class Demo:
    """One organization with an owner who wants demo data."""

    def __init__(
        self, harness: TenancyHarness, redis: Redis, folder: Path, owner: Actor, name: str
    ) -> None:
        assert owner.organization_id is not None
        self.harness = harness
        self.owner = owner
        self.organization_id = owner.organization_id
        self.name = name
        self.workers = Workers(harness.factory, redis)
        self.store = DemoStore(folder)
        self.records = DemoRecords(harness.factory, self.organization_id, owner.user_id)
        self.api = ApiOfActor(owner)
        self.publishers: list[DevicePublisher] = []
        self.journeys = sparse

    @classmethod
    async def create(cls, harness: TenancyHarness, redis: Redis, folder: Path, name: str) -> Demo:
        organization_id = await harness.organization(name)
        owner = await harness.member(organization_id, OrganizationRole.OWNER)
        return cls(harness, redis, folder, owner, f"{name} {harness.prefix}")

    def publisher(self, tokens: dict[UUID, str]) -> DevicePublisher:
        self.publishers.append(DevicePublisher(self.harness, self.workers, tokens))
        return self.publishers[-1]

    @property
    def sent(self) -> int:
        return sum(item.sent for item in self.publishers)

    async def seed(self, now: datetime | None = None) -> bool:
        seeder = Seeder(
            self.api,
            self.records,
            self.store,
            self.publisher,
            pace_seconds=0,
            journeys=self.journeys,
            say=lambda _: None,
        )
        return await seeder.run(now)

    async def get(self, path: str, **query: Any) -> Any:
        return await self.api.request("GET", f"{API}{path}", query=query)

    async def rows(self) -> dict[str, int]:
        """How many rows of each table belong to the organization, directly or through a parent."""
        counts: dict[str, int] = {}
        tables = Base.metadata.tables
        parents = {
            "gps_telemetry": "vehicle_id", "vehicle_trips": "vehicle_id",
            "vehicle_stops": "vehicle_id", "vehicle_movement": "vehicle_id",
        }  # fmt: skip
        async with self.harness.factory() as session:
            for name, table in tables.items():
                statement = select(func.count()).select_from(table)
                if "organization_id" in table.c:
                    statement = statement.where(table.c.organization_id == self.organization_id)
                elif name in parents:
                    vehicles = tables["vehicles"]
                    statement = statement.join(
                        vehicles, vehicles.c.id == table.c[parents[name]]
                    ).where(vehicles.c.organization_id == self.organization_id)
                else:
                    continue
                counts[name] = int(await session.scalar(statement) or 0)
        return {name: count for name, count in counts.items() if count}

    async def fingerprint(self) -> str:
        """Changes when any row that carries the organization's id does."""
        parts = []
        async with self.harness.factory() as session:
            for name, table in sorted(Base.metadata.tables.items()):
                if "organization_id" in table.c and name != "audit_events":
                    parts.append(
                        str(
                            await session.scalar(
                                text(
                                    f"SELECT md5(coalesce(string_agg(t::text, '' ORDER BY t::text),"
                                    f" '')) FROM {name} t WHERE organization_id = :id"
                                ),
                                {"id": self.organization_id},
                            )
                        )
                    )
        return "".join(parts)
