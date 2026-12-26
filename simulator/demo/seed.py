"""Fill one organization with the demo fleet.

Everything goes through the public API, as the signed-in owner, and positions through
``POST /api/v1/locations``, as the vehicles' own devices. What the application then
shows was worked out by the application. :mod:`simulator.demo.records` says which few
things are written directly, and why.

Each step is done once. After an interruption the same command continues.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Mapping
from datetime import UTC, datetime, timedelta
from itertools import groupby
from typing import Any, Protocol
from urllib.error import HTTPError
from uuid import UUID

from app.models import (
    Device,
    Driver,
    DriverVehicleAssignment,
    Geofence,
    MaintenanceRecord,
    Route,
    Shipment,
    StatusChange,
    Vehicle,
    VehicleAssignment,
)
from app.schemas.gps import GpsEvent
from simulator.demo import fleet
from simulator.demo.journeys import Drive, drives, position_reports
from simulator.demo.records import COMPLETED, DemoError, DemoRecords, Run
from simulator.demo.store import DemoState, DemoStore, DemoTracker
from simulator.transport import EventPublisher, TransportError

API = "/api/v1"
#: A device may send 120 positions a minute (DEVICE_INGEST_RATE_LIMIT_PER_MINUTE).
PACE_SECONDS = 0.52
#: How long the workers may make no progress at all.
PATIENCE_SECONDS = 120.0
#: The last positions of a journey that goes on; with them comes the delivery date.
_FRESH = 5
_ATTEMPTS = 8


class Api(Protocol):
    async def request(
        self,
        method: str,
        path: str,
        *,
        body: dict[str, Any] | None = None,
        query: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
    ) -> Any: ...


class Seeder:
    def __init__(
        self,
        api: Api,
        records: DemoRecords,
        store: DemoStore,
        publisher: Callable[[dict[UUID, str]], EventPublisher],
        *,
        pace_seconds: float = PACE_SECONDS,
        journeys: Callable[[datetime], list[Drive]] = drives,
        say: Callable[[str], None] = print,
    ) -> None:
        self._api = api
        self._records = records
        self._store = store
        self._publisher = publisher
        self._pace = pace_seconds
        self._journeys = journeys
        self._say = say
        self._run: Run
        self._done: dict[str, str]
        self._state: DemoState
        self._publish: EventPublisher

    async def run(self, now: datetime | None = None) -> bool:
        """``False`` when the demo was already there."""
        async with self._records.exclusive():
            self._run = run = await self._records.begin(now or datetime.now(UTC))
            self._done = await self._records.steps(run)
            organization_id = self._records.organization_id
            state = self._store.load(organization_id)
            if state is None or state.run != run.id:
                state = DemoState(str(organization_id), run.id)
            self._state = state
            if run.complete and state.ready:
                return False
            if not run.complete:
                await self._fill()
            await self._hand_over()
            if run.complete:
                return False
            await self._records.note(run, "completed", COMPLETED)
            return True

    async def _fill(self) -> None:
        self._say("Vehicles, drivers, devices, routes and geofences ...")
        await self._create_records()
        await self._maintain("completed", "scheduled", "cancelled")
        for vehicle in fleet.VEHICLES:
            await self._tracker(vehicle.key)
        planned = self._journeys(self._run.anchor)
        total = sum(len(drive.fixes) for drive in planned)
        self._say(f"A month of journeys: {total} positions. This takes about four minutes ...")
        self._publish = self._publisher(
            {UUID(item.vehicle_id): item.token for item in self._state.vehicles.values()}
        )
        try:
            await _together([self._history(lane) for lane in _lanes(planned)])
        finally:
            await self._publish.close()
        self._say("Shipments that wait, and work in the workshop ...")
        for shipment in fleet.SHIPMENTS:
            if shipment.outcome in ("created", "assigned", "cancelled"):
                await self._waiting(shipment)
        await self._maintain("in_progress")
        await self._afterwards()

    # -- one step, once ------------------------------------------------------------
    async def _do(
        self, step: str, method: str, path: str, body: dict[str, Any] | None = None
    ) -> str:
        """The id of the record; asks the API only if this was not done before."""
        if step not in self._done:
            answer = await self._api.request(
                method,
                f"{API}{path}",
                body=body,
                headers={"X-Correlation-ID": self._run.step(step)},
            )
            self._done[step] = str((answer or {}).get("id", ""))
        return self._done[step]

    def _id(self, kind: str, key: str) -> str:
        return self._done[f"{kind}-{key}"]

    # -- records ------------------------------------------------------------
    async def _create_records(self) -> None:
        run, records = self._run, self._records
        since = run.anchor - fleet.IN_USE_SINCE
        for index, vehicle in enumerate(fleet.VEHICLES):
            # Not everything was bought on the same day.
            at = since + timedelta(hours=5 * index)
            vehicle_id = await self._do(f"vehicle-{vehicle.key}", "POST", "/vehicles", vehicle.body)
            await records.date_back(run, Vehicle, vehicle_id, created_at=at)
            device_id = await self._do(f"device-{vehicle.key}", "POST", "/devices", vehicle.device)
            await self._fit(vehicle.key, vehicle_id, device_id)
            fitted = at + timedelta(hours=2)
            await records.date_back(run, Device, device_id, created_at=fitted, bound_at=fitted)
        for index, driver in enumerate(fleet.DRIVERS):
            driver_id = await self._do(
                f"driver-{driver.key}", "POST", "/drivers", driver.body(run.anchor)
            )
            at = since + timedelta(hours=7 * index)
            await records.date_back(run, Driver, driver_id, created_at=at)
        for vehicle in fleet.VEHICLES:
            if vehicle.driver is not None:
                pairing = await self._do(
                    f"pairing-{vehicle.key}",
                    "PUT",
                    f"/vehicles/{self._id('vehicle', vehicle.key)}/driver",
                    {"driver_id": self._id("driver", vehicle.driver)},
                )
                at = since + timedelta(days=4)
                await records.date_back(run, DriverVehicleAssignment, pairing, assigned_at=at)
        for route in fleet.ROUTES:
            route_id = await self._do(f"route-{route.key}", "POST", "/routes", route.body)
            await records.date_route(run, route_id, since)
            await records.date_back(run, Route, route_id, created_at=since)
        for zone in fleet.GEOFENCES:
            zone_id = await self._do(f"geofence-{zone.key}", "POST", "/geofences", zone.body)
            await records.date_back(run, Geofence, zone_id, created_at=since)

    async def _fit(self, key: str, vehicle_id: str, device_id: str) -> None:
        """Put the device into the vehicle; its token is shown once, so keep it at once."""
        step = f"fitting-{key}"
        if step in self._done:
            return
        answer = await self._api.request(
            "POST",
            f"{API}/devices/{device_id}/provision",
            body={"vehicle_id": vehicle_id, "label": "Demo", "expires_in_days": 365},
            headers={"X-Correlation-ID": self._run.step(step)},
        )
        self._done[step] = device_id
        self._keep(key, vehicle_id, str(answer["credential"]["token"]))

    async def _tracker(self, key: str) -> DemoTracker:
        """The vehicle's tracker; with a new token if the old one was lost."""
        if key not in self._state.vehicles:
            device_id = self._id("device", key)
            path = f"{API}/devices/{device_id}/credentials"
            for credential in await self._api.request("GET", path):
                if credential["status"] == "active":
                    await self._api.request(
                        "POST",
                        f"{API}/device-credentials/{credential['id']}/revoke",
                        body={"reason": "The demo lost its token"},
                    )
            issued = await self._api.request(
                "POST", path, body={"label": "Demo", "expires_in_days": 365}
            )
            self._keep(key, self._id("vehicle", key), str(issued["token"]))
        return self._state.vehicles[key]

    def _keep(self, key: str, vehicle_id: str, token: str) -> None:
        self._state.vehicles[key] = DemoTracker(vehicle_id, token)
        self._store.save(self._state)

    # -- maintenance ------------------------------------------------------------
    async def _maintain(self, *outcomes: str) -> None:
        run, records = self._run, self._records
        since = run.anchor - fleet.IN_USE_SINCE + timedelta(days=3)
        for work in fleet.MAINTENANCE:
            if work.outcome not in outcomes:
                continue
            step = f"maintenance-{work.key}"
            vehicle_id = self._id("vehicle", work.vehicle)
            path = f"/vehicles/{vehicle_id}/maintenance"
            record = await self._do(step, "POST", path, work.body(run.anchor))
            begun = finished = None
            if work.outcome in ("completed", "in_progress"):
                assert work.due is not None
                begun = run.anchor + work.due
                await self._do(f"{step}.start", "POST", f"/maintenance/{record}/start")
                subject = StatusChange.vehicle_id == UUID(vehicle_id)
                await records.date_status(run, subject, "maintenance", begun)
                if work.outcome == "completed":
                    finished = begun + timedelta(hours=work.hours)
                    path = f"/maintenance/{record}/complete"
                    await self._do(f"{step}.complete", "POST", path, {"notes": work.finding})
                    await records.date_status(run, subject, "active", finished)
            elif work.outcome == "cancelled":
                assert work.due is not None
                finished = run.anchor + work.due - timedelta(days=1)
                path = f"/maintenance/{record}/cancel"
                await self._do(f"{step}.cancel", "POST", path, {"notes": work.finding})
            planned = run.anchor + (work.due or timedelta()) - timedelta(days=9)
            await records.date_back(
                run,
                MaintenanceRecord,
                record,
                created_at=max(min(planned, run.anchor - timedelta(days=2)), since),
                started_at=begun,
                finished_at=finished,
            )

    # -- journeys ------------------------------------------------------------
    async def _history(self, lane: list[Drive]) -> None:
        """The journeys of vehicles that share a driver, one after the other."""
        for drive in lane:
            shipment = _shipment(drive.shipment) if drive.shipment else None
            if shipment is None:
                await self._send(drive, None)
            elif f"shipment-{shipment.number}.delivered" not in self._done:
                await self._transport(shipment, drive)

    async def _transport(self, shipment: fleet.DemoShipment, drive: Drive) -> None:
        run, records = self._run, self._records
        step = f"shipment-{shipment.number}"
        entered = drive.departs - timedelta(hours=20)
        # Without a delivery date for now: until the journey has been told, the watch for
        # late shipments would compare last week's position with today's clock.
        shipment_id = await self._enter(shipment, entered, None)
        await self._assign(shipment, shipment_id, drive.departs - timedelta(minutes=45))
        await self._do(
            f"{step}.depart", "PATCH", f"/shipments/{shipment_id}/status", {"status": "in_transit"}
        )
        subject = StatusChange.shipment_id == UUID(shipment_id)
        await records.date_status(run, subject, "in_transit", drive.departs)
        if drive.under_way:
            await self._send(drive, shipment_id, until=-_FRESH)
            due = run.anchor + timedelta(minutes=shipment.spare_minutes)
            await self._do(
                f"{step}.due",
                "PATCH",
                f"/shipments/{shipment_id}",
                {"expected_delivery_at": due.isoformat()},
            )
            await self._send(drive, shipment_id)
        else:
            await self._send(drive, shipment_id)
            at = drive.ends + timedelta(minutes=3)
            await records.deliver(
                run,
                f"{step}.delivered",
                shipment_id,
                at=at,
                deadline=at + timedelta(minutes=shipment.spare_minutes),
            )
            self._done[f"{step}.delivered"] = shipment_id

    async def _enter(self, shipment: fleet.DemoShipment, at: datetime, due: datetime | None) -> str:
        route = fleet.route(shipment.route)
        body = {
            "reference": shipment.reference,
            "origin": route.origin,
            "destination": route.destination,
            "expected_delivery_at": None if due is None else due.isoformat(),
        }
        step = f"shipment-{shipment.number}"
        shipment_id = await self._do(step, "POST", "/shipments", body)
        await self._records.date_back(self._run, Shipment, shipment_id, created_at=at)
        plan = {"route_id": self._id("route", shipment.route)}
        await self._do(f"{step}.route", "PUT", f"/shipments/{shipment_id}/route", plan)
        planned = at + timedelta(minutes=10)
        await self._records.date_route_use(self._run, shipment_id, planned)
        return shipment_id

    async def _assign(self, shipment: fleet.DemoShipment, shipment_id: str, at: datetime) -> None:
        assert shipment.vehicle is not None and shipment.driver is not None
        assignment = await self._do(
            f"shipment-{shipment.number}.assign",
            "POST",
            "/assignments",
            {
                "vehicle_id": self._id("vehicle", shipment.vehicle),
                "driver_id": self._id("driver", shipment.driver),
                "shipment_id": shipment_id,
            },
        )
        await self._records.date_back(self._run, VehicleAssignment, assignment, assigned_at=at)
        subject = StatusChange.shipment_id == UUID(shipment_id)
        await self._records.date_status(self._run, subject, "assigned", at)

    async def _waiting(self, shipment: fleet.DemoShipment) -> None:
        """Shipments that are not on the road."""
        run = self._run
        entered = run.anchor - shipment.before
        due = run.anchor + timedelta(minutes=shipment.spare_minutes)
        if shipment.outcome == "cancelled":
            due = entered + timedelta(days=1)
        shipment_id = await self._enter(shipment, entered, due)
        if shipment.outcome == "assigned":
            await self._assign(shipment, shipment_id, entered + timedelta(minutes=20))
        elif shipment.outcome == "cancelled":
            path = f"/shipments/{shipment_id}/status"
            step = f"shipment-{shipment.number}.cancel"
            await self._do(step, "PATCH", path, {"status": "cancelled"})
            subject = StatusChange.shipment_id == UUID(shipment_id)
            at = entered + timedelta(hours=7)
            await self._records.date_status(run, subject, "cancelled", at)

    async def _send(
        self, drive: Drive, shipment_id: str | None, *, until: int | None = None
    ) -> None:
        """Report what is not stored yet, then wait for the workers."""
        vehicle_id = UUID(self._id("vehicle", drive.vehicle))
        events = position_reports(
            drive,
            run=self._run.id,
            vehicle_id=vehicle_id,
            shipment_id=None if shipment_id is None else UUID(shipment_id),
        )[:until]
        stored = await self._records.stored(vehicle_id, [event.event_id for event in events])
        for event in events:
            if event.event_id not in stored:
                await self._report(event)
                await asyncio.sleep(self._pace)
        await self._processed(events[-1])

    async def _report(self, event: GpsEvent) -> None:
        for attempt in range(1, _ATTEMPTS + 1):
            try:
                return await self._publish.publish(event)
            except TransportError as exc:
                cause = exc.__cause__
                refused = isinstance(cause, HTTPError) and cause.code < 500 and cause.code != 429
                if refused or attempt == _ATTEMPTS:
                    raise DemoError(f"A position was not accepted: {exc}") from exc
                # The event id makes sending it again safe.
                await asyncio.sleep(min(2.0 * attempt, 10.0))

    async def _processed(self, event: GpsEvent) -> None:
        loop = asyncio.get_running_loop()
        before: tuple[int, datetime | None] | None = None
        since = loop.time()
        while True:
            now = await self._records.progress(event)
            stored = await self._records.stored(event.vehicle_id, [event.event_id])
            if stored and now[1] is not None and now[1] >= event.recorded_at:
                return
            if now != before:
                before, since = now, loop.time()
            elif loop.time() - since > PATIENCE_SECONDS:
                raise DemoError(
                    "The workers do not process positions. Look at the logs of gps-worker and "
                    "evaluation-worker, then run the same command again; it continues."
                )
            await asyncio.sleep(0.5)

    # -- the end ------------------------------------------------------------
    async def _afterwards(self) -> None:
        run = self._run
        for key, ago in fleet.RETIRED.items():
            vehicle_id = self._id("vehicle", key)
            await self._do(f"retire-{key}", "POST", f"/vehicles/{vehicle_id}/deactivate")
            subject = StatusChange.vehicle_id == UUID(vehicle_id)
            await self._records.date_status(run, subject, "inactive", run.anchor - ago)
        for driver in fleet.DRIVERS:
            if change := driver.change(run.anchor):
                path = f"/drivers/{self._id('driver', driver.key)}"
                await self._do(f"change-{driver.key}", "PATCH", path, change)

    async def _hand_over(self) -> None:
        """Tell the traffic where everybody is. It needs no other vehicle's token."""
        under_way = {
            drive.vehicle: drive for drive in self._journeys(self._run.anchor) if drive.under_way
        }
        vehicles: dict[str, DemoTracker] = {}
        for vehicle in fleet.VEHICLES:
            if not vehicle.reports:
                continue
            tracker = await self._tracker(vehicle.key)
            if drive := under_way.get(vehicle.key):
                assert drive.shipment is not None
                tracker.route = drive.route
                tracker.distance_km = round(drive.progress_km, 3)
                tracker.shipment_id = self._id("shipment", drive.shipment.removeprefix("DEMO-"))
            vehicles[vehicle.key] = tracker
        self._state.vehicles = vehicles
        self._state.ready = True
        self._store.save(self._state)


def _shipment(reference: str) -> fleet.DemoShipment:
    return next(item for item in fleet.SHIPMENTS if item.reference == reference)


def _lanes(planned: list[Drive]) -> list[list[Drive]]:
    """What can be told at the same time: no vehicle and no driver is in two lanes."""
    drivers: Mapping[str, str | None] = {
        item.vehicle: item.driver for item in fleet.SHIPMENTS if item.vehicle
    }

    def lane(drive: Drive) -> str:
        return drivers[drive.vehicle] or drive.vehicle

    ordered = sorted(planned, key=lambda drive: (lane(drive), drive.starts))
    return [list(group) for _, group in groupby(ordered, key=lane)]


async def _together(work: list[Awaitable[None]]) -> None:
    """All at once; when one fails, the others stop too."""
    tasks = [asyncio.ensure_future(item) for item in work]
    try:
        await asyncio.gather(*tasks)
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
