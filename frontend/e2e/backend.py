"""The FleetPulse API with a realistic fleet, for end-to-end tests and screenshots.

It creates its own database, ``fleetpulse_e2e`` (dropping the one of an earlier run),
fills it, serves the API and keeps some vehicles driving. Nothing is mocked: records are
created through the API, and positions go through the handlers of the GPS and evaluation
workers. Only the past (deliveries of the last 90 days) is written directly, because no
API can create it. Kafka is not needed.

    E2E_DATABASE_URL=postgresql+asyncpg://user:password@host:5432/any \
    E2E_REDIS_URL=redis://host:6379/9 python frontend/e2e/backend.py

``E2E_DATABASE_URL`` names the server; its database is not touched.
"""

from __future__ import annotations

import asyncio
import json
import math
import os
import secrets
import sys
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from itertools import pairwise
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

DATABASE = "fleetpulse_e2e"
PORT = int(os.environ.get("E2E_API_PORT", "8010"))
#: Of the accounts below, which exist only in this database.
PASSWORD = "correct-horse-battery-staple"

Point = tuple[float, float]
BERLIN, HAMBURG, HANOVER, LEIPZIG = (
    (52.52, 13.405),
    (53.551, 9.994),
    (52.375, 9.732),
    (51.34, 12.374),
)
MUNICH, NUREMBERG, COLOGNE, FRANKFURT = (
    (48.137, 11.575),
    (49.452, 11.077),
    (50.938, 6.96),
    (50.11, 8.682),
)
CITIES: dict[str, Point] = {
    "Berlin": BERLIN,
    "Hamburg": HAMBURG,
    "Hanover": HANOVER,
    "Leipzig": LEIPZIG,
    "Munich": MUNICH,
    "Nuremberg": NUREMBERG,
    "Cologne": COLOGNE,
    "Frankfurt": FRANKFURT,
}
#: Points along the motorways, so that a line on the map looks like a road.
ROADS: dict[tuple[str, str], list[Point]] = {
    ("Berlin", "Hamburg"): [
        BERLIN, (52.59, 13.22), (52.72, 12.93), (52.93, 12.63), (53.15, 12.18),
        (53.32, 11.73), (53.42, 11.2), (53.5, 10.75), (53.53, 10.3), HAMBURG,
    ],
    ("Berlin", "Leipzig"): [
        BERLIN, (52.4, 13.17), (52.29, 12.99), (52.12, 12.83), (51.93, 12.6),
        (51.78, 12.4), (51.6, 12.25), (51.44, 12.26), LEIPZIG,
    ],
    ("Hamburg", "Hanover"): [
        HAMBURG, (53.4, 9.98), (53.22, 9.95), (53.0, 9.85), (52.83, 9.8), (52.6, 9.8),
        (52.45, 9.83), HANOVER,
    ],
    ("Munich", "Nuremberg"): [
        MUNICH, (48.28, 11.6), (48.53, 11.55), (48.76, 11.43), (48.97, 11.4), (49.2, 11.24),
        (49.37, 11.15), NUREMBERG,
    ],
    ("Cologne", "Frankfurt"): [
        COLOGNE, (50.84, 7.18), (50.7, 7.4), (50.45, 7.85), (50.3, 8.1), (50.13, 8.35), FRANKFURT,
    ],
    ("Frankfurt", "Nuremberg"): [
        FRANKFURT, (50.03, 8.95), (49.9, 9.35), (49.78, 9.95), (49.72, 10.4), (49.6, 10.85),
        NUREMBERG,
    ],
}  # fmt: skip


def configure() -> str:
    """Settings for this process only; returns the address of the database server."""
    server = os.environ.get("E2E_DATABASE_URL")
    redis = os.environ.get("E2E_REDIS_URL")
    if not server or not redis:
        raise SystemExit("Set E2E_DATABASE_URL and E2E_REDIS_URL; see the top of this file.")
    os.environ.update(
        APP_ENV="test",
        DATABASE_URL=f"{server.rsplit('/', 1)[0]}/{DATABASE}",
        REDIS_URL=redis,
        # A prefix of its own: nothing else in this Redis is read or changed.
        REDIS_KEY_PREFIX=f"e2e-{uuid4().hex[:12]}",
        KAFKA_ENABLED="false",
        AUTH_ENABLED="true",
        AUTH_JWT_SECRET=secrets.token_urlsafe(48),
        AUTH_LOGIN_RATE_LIMIT_ENABLED="false",
        ORGANIZATION_SELF_REGISTRATION_ENABLED="true",
        AUTH_ACCESS_TOKEN_TTL_SECONDS=os.environ.get("E2E_ACCESS_TOKEN_SECONDS", "900"),
        ANALYTICS_CACHE_TTL_SECONDS="0",
        # A geofence that a test draws counts from the next position on.
        EVALUATION_CACHE_TTL_SECONDS="1",
        LOG_LEVEL="WARNING",
    )
    from app.core.config import Settings

    # Somebody's own .env must not decide what is tested, and is not read.
    Settings.model_config["env_file"] = None
    return server


async def recreate_database(server: str) -> None:
    import asyncpg

    connection = await asyncpg.connect(server.replace("+asyncpg", ""))
    try:
        await connection.execute(f"DROP DATABASE IF EXISTS {DATABASE} WITH (FORCE)")
        await connection.execute(f"CREATE DATABASE {DATABASE}")
    finally:
        await connection.close()


def migrate() -> None:
    from alembic import command
    from alembic.config import Config

    config = Config(str(ROOT / "alembic.ini"))
    config.set_main_option("script_location", str(ROOT / "alembic"))
    command.upgrade(config, "head")


def bearing(start: Point, end: Point) -> float:
    east = (end[1] - start[1]) * math.cos(math.radians(start[0]))
    return math.degrees(math.atan2(east, end[0] - start[0])) % 360


def kilometres(start: Point, end: Point) -> float:
    east = (end[1] - start[1]) * math.cos(math.radians((start[0] + end[0]) / 2))
    return math.hypot(end[0] - start[0], east) * 111.2


def along(road: Sequence[Point], distance: float) -> tuple[Point, float]:
    """The point ``distance`` km down the road, and the direction there."""
    for start, end in pairwise(road):
        length = kilometres(start, end)
        if distance <= length:
            share = distance / length
            return (
                (start[0] + (end[0] - start[0]) * share, start[1] + (end[1] - start[1]) * share),
                bearing(start, end),
            )
        distance -= length
    return road[-1], bearing(road[-2], road[-1])


@dataclass
class Trip:
    """A vehicle with a shipment, and how far it is."""

    vehicle_id: UUID
    shipment_id: UUID
    road: list[Point]
    started: datetime
    kmh: float = 78
    #: Moves away from the road between these kilometres.
    detour: tuple[float, float] | None = None
    #: Stands from this kilometre on.
    stands_at: float | None = None
    #: Sends nothing after this time.
    silent_after: datetime | None = None
    done: bool = field(default=False)

    def at(self, moment: datetime) -> tuple[Point, float, float | None]:
        distance = self.kmh * max(0.0, (moment - self.started).total_seconds()) / 3600
        standing = self.stands_at is not None and distance >= self.stands_at
        if self.stands_at is not None and standing:
            distance = self.stands_at
        point, heading = along(self.road, distance)
        if self.detour and self.detour[0] < distance < self.detour[1]:
            middle = sum(self.detour) / 2
            reach = 1 - abs(distance - middle) / (self.detour[1] - middle)
            point = (point[0], point[1] + 0.07 * reach)
        return point, 0.0 if standing else self.kmh, None if standing else heading


class Fleet:
    """Everything the tests find, and the vehicles that go on moving."""

    def __init__(self) -> None:
        from app.core.config import get_settings
        from app.infrastructure.database import create_engine, create_session_factory
        from app.infrastructure.redis import RedisClient
        from app.repositories.live_location import LiveLocationRepository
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

        self.settings = get_settings()
        self.engine = create_engine(self.settings)
        self.factory = create_session_factory(self.engine)
        self.redis = RedisClient(self.settings)
        # The handlers as app/workers/gps_worker.py and evaluation_worker.py build them.
        self.telemetry = DurableGpsEventHandler(
            GpsTelemetryService(self.factory),
            LiveLocationGpsEventHandler(
                LiveLocationService(
                    LiveLocationRepository(
                        self.redis.client,
                        prefix=self.settings.redis_key_prefix,
                        max_future_skew_seconds=self.settings.gps_max_future_skew_seconds,
                    ),
                    stale_after_seconds=self.settings.redis_location_stale_after_seconds,
                )
            ),
        )
        self.evaluation = EvaluationGpsEventHandler(
            GeofenceEvaluator(
                self.factory,
                cache_ttl_seconds=self.settings.evaluation_cache_ttl_seconds,
                max_future_skew_seconds=self.settings.gps_max_future_skew_seconds,
            ),
            RouteDeviationEvaluator(
                self.factory,
                RouteDeviationConfig(
                    enabled=True,
                    threshold_meters=self.settings.route_deviation_threshold_meters,
                    min_consecutive_events=self.settings.route_deviation_min_consecutive_events,
                    clear_ratio=self.settings.route_deviation_clear_ratio,
                ),
                cache_ttl_seconds=self.settings.evaluation_cache_ttl_seconds,
            ),
            IntelligenceEngine(self.factory, IntelligenceConfig.from_settings(self.settings)),
            associations=ShipmentAssociationGuard(self.factory),
        )
        self.trips: list[Trip] = []

    async def report(self, trip: Trip, moment: datetime) -> None:
        from app.schemas.gps import GpsEvent

        point, speed, heading = trip.at(moment)
        event = GpsEvent(
            event_id=uuid4(),
            vehicle_id=trip.vehicle_id,
            shipment_id=trip.shipment_id,
            latitude=point[0],
            longitude=point[1],
            speed_kmph=speed,
            heading=heading,
            recorded_at=moment,
        )
        await self.telemetry.handle(event)
        await self.evaluation.handle(event)

    async def catch_up(self, now: datetime) -> None:
        """What each vehicle reported until now, a position every two minutes."""

        async def one(trip: Trip) -> None:
            moment = trip.started
            while moment <= (trip.silent_after or now):
                await self.report(trip, moment)
                moment += timedelta(minutes=2)

        for trip in self.trips:
            await one(trip)

    async def keep_moving(self) -> None:
        while True:
            now = datetime.now(UTC)
            for trip in self.trips:
                if trip.silent_after is None:
                    await self.report(trip, now)
            await asyncio.sleep(5)


async def seed(fleet: Fleet, client: Any) -> None:
    """Five organizations; people of every role; one fleet with a past and a present."""
    from sqlalchemy import select, text

    from app.models import Organization, OrganizationMembership, User
    from app.models.enums import OrganizationStatus
    from app.security.passwords import hash_password
    from app.security.permissions import OrganizationRole
    from app.services.analytics.reports import ReportRunner
    from app.services.notifications.conditions import ConditionSweeper
    from app.services.notifications.dispatcher import NotificationDispatcher
    from tests.integration.analytics_load import load

    now = datetime.now(UTC)
    digest = hash_password(PASSWORD)
    async with fleet.factory() as session:
        north = Organization(name="Nordlicht Logistics", slug="nordlicht")
        rhine = Organization(name="Rhine Cargo", slug="rhine")
        closed = Organization(name="Dormant Freight", slug="dormant")
        fresh = Organization(name="Fresh Start Haulage", slug="fresh")
        harbour = Organization(name="Harbour Freight", slug="harbour")
        north.settings = {"timezone": "Europe/Berlin"}
        session.add_all([north, rhine, closed, fresh, harbour])
        await session.flush()
        people: list[tuple[str, Organization, OrganizationRole]] = [
            ("owner", north, OrganizationRole.OWNER),
            ("manager", north, OrganizationRole.FLEET_MANAGER),
            ("dispatcher", north, OrganizationRole.DISPATCHER),
            # Signing out ends all sessions of a person, so no other test may be this one.
            ("commuter", north, OrganizationRole.DISPATCHER),
            ("analyst", north, OrganizationRole.ANALYST),
            ("both", north, OrganizationRole.DISPATCHER),
            ("both", rhine, OrganizationRole.ANALYST),
            ("dormant", closed, OrganizationRole.OWNER),
            ("fresh", fresh, OrganizationRole.OWNER),
            ("founder", harbour, OrganizationRole.OWNER),
            ("clerk", harbour, OrganizationRole.DISPATCHER),
            ("revoked", north, OrganizationRole.DISPATCHER),
        ]
        users: dict[str, User] = {}
        for name, organization, role in people:
            if name not in users:
                users[name] = User(email=f"{name}@example.test", password_hash=digest)
                session.add(users[name])
                await session.flush()
            session.add(
                OrganizationMembership(
                    organization_id=organization.id, user_id=users[name].id, role=role
                )
            )
        await load(session, north.id, shipments=900, vehicles=22, days=90)
        await load(session, rhine.id, shipments=20, vehicles=4, days=30)
        await _give_names(session, north.id, "NL")
        await _give_names(session, rhine.id, "RC")
        # A user without any organization.
        session.add(User(email="nobody@example.test", password_hash=digest))
        await session.commit()
        north_id = north.id
        dormant_id = closed.id

    answer = await client.post(
        "/api/v1/auth/login", json={"email": "owner@example.test", "password": PASSWORD}
    )
    answer.raise_for_status()
    client.headers["Authorization"] = f"Bearer {answer.json()['access_token']}"

    async def send(method: str, path: str, body: Any = None) -> Any:
        response = await client.request(method, f"/api/v1{path}", json=body)
        if response.status_code >= 400:
            raise SystemExit(f"{method} {path}: {response.status_code} {response.text}")
        return response.json() if response.content else None

    vehicles = {
        item["registration_number"]: item
        for item in (await send("GET", "/vehicles?status=active&page_size=100"))["items"]
    }
    drivers = (await send("GET", "/drivers?license_status=valid&page_size=100"))["items"]
    routes = {item["name"]: item["id"] for item in (await send("GET", "/routes"))["items"]}
    names = sorted(vehicles)

    async def dispatch(
        number: int,
        origin: str,
        destination: str,
        *,
        minutes: int,
        deadline: timedelta,
        planned: bool = True,
        **behaviour: Any,
    ) -> None:
        """A shipment on its way for ``minutes``, created and started through the API."""
        shipment = await send(
            "POST",
            "/shipments",
            {
                "reference": f"NL-2026-{4100 + number}",
                "origin": _place(origin),
                "destination": _place(destination),
                "latest_delivery_at": (now + deadline).isoformat(),
            },
        )
        vehicle = vehicles[names[number]]
        await send(
            "POST",
            "/assignments",
            {
                "shipment_id": shipment["id"],
                "vehicle_id": vehicle["id"],
                "driver_id": drivers[number]["id"],
            },
        )
        if planned:
            await send(
                "PUT",
                f"/shipments/{shipment['id']}/route",
                {"route_id": routes[f"{origin} to {destination}"]},
            )
        await send("PATCH", f"/shipments/{shipment['id']}/status", {"status": "in_transit"})
        started = now - timedelta(minutes=minutes)
        await _date_back(fleet, UUID(shipment["id"]), started)
        fleet.trips.append(
            Trip(
                UUID(vehicle["id"]),
                UUID(shipment["id"]),
                ROADS[origin, destination],
                started,
                **behaviour,
            )
        )

    hours = timedelta(hours=1)
    await dispatch(0, "Berlin", "Hamburg", minutes=110, deadline=4 * hours)
    await dispatch(1, "Berlin", "Leipzig", minutes=60, deadline=hours / 4, kmh=62)
    await dispatch(2, "Hamburg", "Hanover", minutes=70, deadline=3 * hours, detour=(45, 80))
    await dispatch(3, "Munich", "Nuremberg", minutes=90, deadline=5 * hours, stands_at=52)
    await dispatch(4, "Frankfurt", "Nuremberg", minutes=50, deadline=6 * hours, planned=False)
    await dispatch(
        5, "Cologne", "Frankfurt", minutes=80, deadline=4 * hours,
        silent_after=now - timedelta(minutes=12),
    )  # fmt: skip
    await dispatch(
        6, "Berlin", "Hamburg", minutes=400, deadline=-2 * hours,
        silent_after=now - 4 * hours,
    )  # fmt: skip
    for number, (origin, destination) in enumerate([("Leipzig", "Berlin"), ("Hanover", "Cologne")]):
        await send(
            "POST",
            "/shipments",
            {
                "reference": f"NL-2026-{4120 + number}",
                "origin": _place(origin),
                "destination": _place(destination),
                "expected_delivery_at": (now + 26 * hours).isoformat(),
            },
        )

    in_shop, due = vehicles[names[8]]["id"], vehicles[names[9]]["id"]
    job = await send(
        "POST",
        f"/vehicles/{in_shop}/maintenance",
        {
            "kind": "repair",
            "title": "Brake pads, front axle",
            "scheduled_for": (now + hours).isoformat(),
        },
    )
    await send("POST", f"/maintenance/{job['id']}/start")
    await send(
        "POST",
        f"/vehicles/{due}/maintenance",
        {
            "kind": "inspection",
            "title": "General inspection",
            "scheduled_for": (now + 48 * hours).isoformat(),
        },
    )
    for number, name in enumerate(names[:7]):
        device = await send(
            "POST",
            "/devices",
            {"serial_number": f"TRK-{70010 + number}", "model": "Teltonika FMC130"},
        )
        await send(
            "POST", f"/devices/{device['id']}/provision", {"vehicle_id": vehicles[name]["id"]}
        )
    await send("POST", "/devices", {"serial_number": "TRK-70100", "label": "Spare, Hamburg depot"})
    await send(
        "PUT", f"/vehicles/{vehicles[names[10]]['id']}/driver", {"driver_id": drivers[10]["id"]}
    )

    async with fleet.factory() as session:
        recipient = await session.scalar(select(User.id).where(User.email == "owner@example.test"))
    schedule = await send(
        "POST",
        "/analytics/report-schedules",
        {
            "name": "Weekly delays",
            "report": "delay_analysis",
            "frequency": "weekly",
            "hour": 6,
            "enabled": True,
            "recipient_ids": [str(recipient)],
        },
    )

    # Before the vehicles report, so that they are seen leaving and passing.
    for geofence in (
        {
            "name": "Depot Berlin",
            "shape": "circle",
            "center_latitude": BERLIN[0],
            "center_longitude": BERLIN[1],
            "radius_meters": 6000,
            "notify_on_exit": True,
        },
        {
            "name": "Wittstock interchange",
            "description": "Slot booking: call the customer when a vehicle passes.",
            "shape": "polygon",
            "vertices": [
                {"latitude": latitude, "longitude": longitude}
                for latitude, longitude in [
                    (53.08, 12.32), (53.13, 12.05), (53.22, 12.02), (53.24, 12.2), (53.17, 12.36),
                ]
            ],
            "notify_on_enter": True,
        },
    ):  # fmt: skip
        await send("POST", "/geofences", geofence)

    await fleet.catch_up(now)
    async with fleet.factory() as session:
        await session.execute(
            text("UPDATE report_schedules SET next_run_at = now() WHERE id = :id"),
            {"id": schedule["id"]},
        )
        await session.commit()
    runner = ReportRunner(fleet.factory, fleet.settings, worker_id="e2e")
    while await runner.run_batch():
        pass
    await ConditionSweeper(fleet.factory, fleet.settings, should_stop=lambda: False).run()
    dispatcher = NotificationDispatcher(fleet.factory, fleet.settings)
    while (await dispatcher.run_batch()).events:
        pass

    async with fleet.factory() as session:
        dormant = await session.get(Organization, dormant_id)
        assert dormant is not None
        dormant.status = OrganizationStatus.SUSPENDED
        await session.commit()
    print(json.dumps({"organization": str(north_id), "trips": len(fleet.trips)}), flush=True)


def _place(name: str) -> dict[str, Any]:
    latitude, longitude = CITIES[name]
    return {"name": name, "latitude": latitude, "longitude": longitude}


async def _date_back(fleet: Fleet, shipment_id: UUID, started: datetime) -> None:
    """As if it had been created and started then; the API only knows now."""
    from sqlalchemy import text

    async with fleet.factory() as session:
        for statement in (
            "UPDATE shipments SET created_at = :created WHERE id = :id",
            "UPDATE vehicle_assignments SET assigned_at = :created WHERE shipment_id = :id",
            "UPDATE shipment_route_assignments SET assigned_at = :created WHERE shipment_id = :id",
            "UPDATE status_changes SET changed_at = :started WHERE shipment_id = :id"
            " AND to_status = 'in_transit'",
            "UPDATE status_changes SET changed_at = :created WHERE shipment_id = :id"
            " AND to_status = 'assigned'",
        ):
            values = {"id": shipment_id, "created": started - timedelta(minutes=40)}
            if ":started" in statement:
                values = {"id": shipment_id, "started": started}
            await session.execute(text(statement), values)
        await session.commit()


FIRST = (
    "Jonas",
    "Mila",
    "Emre",
    "Sofia",
    "Lukas",
    "Aylin",
    "Piotr",
    "Hanna",
    "Marco",
    "Ida",
    "Tomasz",
)
LAST = ("Brandt", "Yilmaz", "Kowalski", "Schuster", "Moreau", "Lindner", "Petrov")


async def _give_names(session: Any, organization_id: UUID, code: str) -> None:
    """Readable names for the rows of ``analytics_load``, and six routes instead of 100."""
    from sqlalchemy import text

    async def run(statement: str, **values: Any) -> None:
        await session.execute(text(statement), {"org": organization_id, **values})

    towns = ("B", "HH", "H", "L", "M")
    for number in range(22):
        await run(
            "UPDATE vehicles SET registration_number = :name WHERE organization_id = :org"
            " AND registration_number = :old",
            name=f"{towns[number % 5]}-{code} {101 + 7 * number}",
            old=f"V{number}",
        )
        await run(
            "UPDATE drivers SET full_name = :name, license_number = :license, phone = :phone"
            " WHERE organization_id = :org AND license_number = :old",
            name=f"{FIRST[number % 11]} {LAST[(number * 3) % 7]}",
            license=f"{code}{88 * 10**6 + 7919 * number}",
            phone=f"+49 30 5550{number:03d}",
            old=f"L{number}",
        )
    await run(
        "UPDATE vehicles SET fuel_type = (ARRAY['diesel', 'electric', 'diesel', 'hybrid'])"
        "[1 + abs(hashtext(registration_number)) % 4], capacity_kg = CASE vehicle_type"
        " WHEN 'van' THEN 1200 WHEN 'truck' THEN 12000 ELSE 24000 END"
        " WHERE organization_id = :org"
    )
    pairs = list(ROADS)
    cities = json.dumps([[_place(origin), _place(target)] for origin, target in pairs])
    await run(
        "UPDATE shipments s SET"
        " reference = :code || '-2026-' || lpad(substr(s.reference, 2), 4, '0'),"
        " origin = c.pair -> 0, destination = c.pair -> 1 FROM (SELECT value AS pair, ordinality"
        " FROM jsonb_array_elements(CAST(:cities AS jsonb)) WITH ORDINALITY) c"
        " WHERE s.organization_id = :org AND c.ordinality = 1 + substr(s.reference, 2)::int % 6",
        code=code,
        cities=cities,
    )
    for number, pair in enumerate(pairs):
        road = ROADS[pair]
        distance = 1000 * sum(kilometres(a, b) for a, b in pairwise(road))
        await run(
            "UPDATE route_revisions r SET stops = CAST(:stops AS jsonb),"
            " geometry = CAST(:geometry AS jsonb), distance_m = :distance, duration_s = :duration"
            " FROM routes o WHERE o.id = r.route_id AND o.organization_id = :org AND o.name = :old",
            stops=json.dumps([_place(pair[0]), _place(pair[1])]),
            geometry=json.dumps(road),
            distance=distance,
            duration=round(distance / 1000 / 72 * 3600),
            old=f"Route {number}",
        )
        await run(
            "UPDATE routes SET name = :name WHERE organization_id = :org AND name = :old",
            name=f"{pair[0]} to {pair[1]}",
            old=f"Route {number}",
        )
    await run(
        "UPDATE shipment_route_assignments a SET route_revision_id = keep.id"
        " FROM shipments s, route_revisions keep, routes o"
        " WHERE a.shipment_id = s.id AND s.organization_id = :org AND o.organization_id = :org"
        " AND keep.route_id = o.id"
        " AND o.name = (s.origin ->> 'name') || ' to ' || (s.destination ->> 'name')"
    )
    await run(
        "UPDATE intelligence_events e SET payload = jsonb_set(e.payload, '{route_revision_id}',"
        " to_jsonb(a.route_revision_id)) FROM shipment_route_assignments a"
        " WHERE e.organization_id = :org AND a.shipment_id = e.shipment_id"
        " AND e.event_type = 'vehicle.route_deviation'"
    )
    for table in ("route_revisions r USING routes o WHERE r.route_id = o.id AND", "routes o WHERE"):
        await run(f"DELETE FROM {table} o.organization_id = :org AND o.name LIKE 'Route %'")
    # Where the vehicles are now is for the workers to say.
    for table in ("vehicle_movement", "gps_telemetry"):
        await run(
            f"DELETE FROM {table} USING vehicles v WHERE vehicle_id = v.id"
            " AND v.organization_id = :org"
        )
    await run(
        "UPDATE drivers SET license_expires_on = license_expires_on + 200"
        " WHERE organization_id = :org AND phone NOT LIKE '%013'"
    )
    await run(
        "UPDATE drivers SET license_expires_on = current_date - 3 WHERE organization_id = :org"
        " AND phone LIKE '%012'"
    )


async def main() -> None:
    server = configure()
    import httpx2 as httpx
    import uvicorn

    from app.main import create_app

    await recreate_database(server)
    await asyncio.to_thread(migrate)
    fleet = Fleet()
    app = create_app()
    api = uvicorn.Server(
        uvicorn.Config(app, host="127.0.0.1", port=PORT, log_level="warning", lifespan="on")
    )
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://localhost") as client:
            await seed(fleet, client)
    moving = asyncio.create_task(fleet.keep_moving())
    try:
        # Reachable only now: a test that starts finds everything.
        await api.serve()
    finally:
        moving.cancel()
        await fleet.redis.close()
        await fleet.engine.dispose()


if __name__ == "__main__":
    asyncio.run(main())
