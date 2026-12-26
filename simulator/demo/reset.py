"""Remove the demo from one organization, and nothing else.

The audit log says what the seed created; only that is deleted, with what the workers
derived from it. A demo record that the user's own records need stays. The
organization, its members and its audit log are never touched. All of it happens in
one transaction, or none of it.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from typing import Any, Protocol
from uuid import UUID

from sqlalchemy import delete, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import (
    Alert,
    Device,
    DeviceCredential,
    Driver,
    DriverVehicleAssignment,
    Geofence,
    GpsTelemetry,
    GpsTelemetryArchive,
    IntelligenceEvent,
    MaintenanceRecord,
    Notification,
    Route,
    RouteRevision,
    Shipment,
    ShipmentRouteAssignment,
    Vehicle,
    VehicleAssignment,
    VehicleStop,
    VehicleTrip,
)
from simulator.demo.check import created_ids
from simulator.demo.records import RESET, DemoError, DemoRecords
from simulator.demo.store import DemoStore

#: How often to look whether positions still arrive.
_LOOKS = 10


class LivePositions(Protocol):
    async def delete(self, vehicle_id: UUID) -> None: ...


@dataclass(slots=True)
class ResetResult:
    #: Rows by kind, only those that were there.
    removed: dict[str, int] = field(default_factory=dict)
    #: Demo records that the user's own records need.
    kept: list[str] = field(default_factory=list)


#: The kinds of records that others refer to, by their name in the audit log.
_PRINCIPALS: dict[str, tuple[Any, Any]] = {
    "vehicle": (Vehicle, Vehicle.registration_number),
    "driver": (Driver, Driver.full_name),
    "shipment": (Shipment, Shipment.reference),
    "route": (Route, Route.name),
    "device": (Device, Device.serial_number),
}


async def reset(
    records: DemoRecords, store: DemoStore, live: LivePositions, *, settle_seconds: float = 6.0
) -> ResetResult:
    result = ResetResult()
    async with records.exclusive():
        run = await records.current()
        # The traffic stops when its file is gone.
        store.forget(records.organization_id)
        if run is None:
            return result
        ids = await created_ids(records)
        # Positions that are already on their way to the workers.
        await _quiet(records, ids["vehicle"], settle_seconds)
        async with records.session() as session:
            await _lock(session, ids)
            await _spare(session, ids, result)
            await _remove(session, records, ids, result)
            records.record(session, RESET, "demo", run.id, {"run": run.id, **result.removed})
            # Before the commit: if Redis is away, nothing is removed and the same command
            # can be repeated. A live position that is missing comes back with the next report.
            for vehicle_id in ids["vehicle"]:
                await live.delete(vehicle_id)
            await session.commit()
    return result


async def _quiet(records: DemoRecords, vehicles: set[UUID], seconds: float) -> None:
    async def count() -> int:
        async with records.session() as session:
            statement = select(func.count()).where(GpsTelemetry.vehicle_id.in_(vehicles))
            return int(await session.scalar(statement) or 0)

    before = await count()
    for _ in range(_LOOKS):
        await asyncio.sleep(seconds)
        if before == (now := await count()):
            return
        before = now
    raise DemoError(
        "Vehicles of the demo still report positions. Stop what sends them, such as the "
        "simulator, then run the same command again. Nothing was removed."
    )


async def _lock(session: AsyncSession, ids: dict[str, set[UUID]]) -> None:
    """Hold the records until the end: nobody can connect anything with them meanwhile.

    What is left in ``ids`` is only what is really this organization's.
    """
    for kind, (model, _) in _PRINCIPALS.items():
        rows = select(model.id).where(model.id.in_(ids[kind])).order_by(model.id)
        ids[kind] = set(await session.scalars(rows.with_for_update()))


async def _spare(session: AsyncSession, ids: dict[str, set[UUID]], result: ResetResult) -> None:
    """Take what must stay out of ``ids``."""
    vehicles, drivers = set(ids["vehicle"]), set(ids["driver"])
    shipments, devices = set(ids["shipment"]), set(ids["device"])
    needed: dict[str, set[UUID]] = {kind: set() for kind in _PRINCIPALS}

    def need(vehicle: UUID, driver: UUID, shipment: UUID | None = None) -> None:
        """Somebody's own record is in this link, so its demo records are needed."""
        own = vehicle not in vehicles or driver not in drivers
        if own or (shipment is not None and shipment not in shipments):
            needed["vehicle"].add(vehicle)
            needed["driver"].add(driver)
            if shipment is not None:
                needed["shipment"].add(shipment)

    links = select(
        VehicleAssignment.vehicle_id, VehicleAssignment.driver_id, VehicleAssignment.shipment_id
    ).where(
        or_(
            VehicleAssignment.vehicle_id.in_(vehicles),
            VehicleAssignment.driver_id.in_(drivers),
            VehicleAssignment.shipment_id.in_(shipments),
        )
    )
    for vehicle, driver, shipment in await session.execute(links):
        need(vehicle, driver, shipment)
    pairings = select(DriverVehicleAssignment.vehicle_id, DriverVehicleAssignment.driver_id).where(
        or_(
            DriverVehicleAssignment.vehicle_id.in_(vehicles),
            DriverVehicleAssignment.driver_id.in_(drivers),
        )
    )
    for vehicle, driver in await session.execute(pairings):
        need(vehicle, driver)
    needed["vehicle"].update(
        await session.scalars(
            select(Geofence.vehicle_id).where(
                Geofence.vehicle_id.in_(vehicles), Geofence.id.not_in(ids["geofence"])
            )
        )
    )
    fitted = select(Device.id, Device.vehicle_id).where(
        or_(Device.vehicle_id.in_(vehicles), Device.id.in_(devices)), Device.vehicle_id.is_not(None)
    )
    for device, place in await session.execute(fitted):
        if place is not None and (device not in devices or place not in vehicles):
            needed["device"].add(device)
            needed["vehicle"].add(place)
    needed["route"].update(
        await session.scalars(
            select(RouteRevision.route_id)
            .join(
                ShipmentRouteAssignment,
                ShipmentRouteAssignment.route_revision_id == RouteRevision.id,
            )
            .where(
                RouteRevision.route_id.in_(ids["route"]),
                ShipmentRouteAssignment.shipment_id.not_in(shipments),
            )
        )
    )
    for kind, (model, name) in _PRINCIPALS.items():
        stays = needed[kind] & ids[kind]
        ids[kind] -= stays
        names: Any = await session.scalars(select(name).where(model.id.in_(stays)).order_by(name))
        result.kept += [f"{kind} {item}" for item in names]


async def _remove(
    session: AsyncSession, records: DemoRecords, ids: dict[str, set[UUID]], result: ResetResult
) -> None:
    """Children first. The session adds the organization to every condition it can."""
    vehicles, drivers, shipments = ids["vehicle"], ids["driver"], ids["shipment"]
    organization = records.organization_id

    async def remove(label: str, model: Any, *where: Any) -> None:
        statement = delete(model).where(*where).execution_options(synchronize_session=False)
        done: Any = await session.execute(statement)
        if done.rowcount:
            result.removed[label] = result.removed.get(label, 0) + done.rowcount

    events = select(IntelligenceEvent.id).where(
        IntelligenceEvent.organization_id == organization,
        or_(
            IntelligenceEvent.vehicle_id.in_(vehicles),
            IntelligenceEvent.shipment_id.in_(shipments),
            IntelligenceEvent.payload["driver_id"].astext.in_(map(str, drivers)),
        ),
    )
    revisions = select(RouteRevision.id).where(RouteRevision.route_id.in_(ids["route"]))
    await remove("notifications", Notification, Notification.event_id.in_(events))
    await remove("operational events", IntelligenceEvent, IntelligenceEvent.id.in_(events))
    await remove("alerts", Alert, Alert.vehicle_id.in_(vehicles))
    await remove("stops", VehicleStop, VehicleStop.vehicle_id.in_(vehicles))
    await remove("trips", VehicleTrip, VehicleTrip.vehicle_id.in_(vehicles))
    for table in (GpsTelemetry, GpsTelemetryArchive):
        of_demo = or_(table.vehicle_id.in_(vehicles), table.shipment_id.in_(shipments))
        await remove("positions", table, of_demo)
    await remove(
        "assignments",
        VehicleAssignment,
        or_(
            VehicleAssignment.id.in_(ids["assignment"]),
            VehicleAssignment.vehicle_id.in_(vehicles),
            VehicleAssignment.driver_id.in_(drivers),
            VehicleAssignment.shipment_id.in_(shipments),
        ),
    )
    await remove(
        "driver pairings",
        DriverVehicleAssignment,
        or_(
            DriverVehicleAssignment.id.in_(ids["driver_vehicle_assignment"]),
            DriverVehicleAssignment.vehicle_id.in_(vehicles),
            DriverVehicleAssignment.driver_id.in_(drivers),
        ),
    )
    await remove(
        "maintenance records",
        MaintenanceRecord,
        or_(
            MaintenanceRecord.id.in_(ids["maintenance"]), MaintenanceRecord.vehicle_id.in_(vehicles)
        ),
    )
    await remove(
        "route assignments",
        ShipmentRouteAssignment,
        or_(
            ShipmentRouteAssignment.shipment_id.in_(shipments),
            ShipmentRouteAssignment.route_revision_id.in_(revisions),
        ),
    )
    await remove(
        "device credentials",
        DeviceCredential,
        or_(
            DeviceCredential.device_id.in_(ids["device"]), DeviceCredential.vehicle_id.in_(vehicles)
        ),
    )
    await remove("devices", Device, Device.id.in_(ids["device"]))
    await remove("geofences", Geofence, Geofence.id.in_(ids["geofence"]))
    await remove("shipments", Shipment, Shipment.id.in_(shipments))
    await remove("route revisions", RouteRevision, RouteRevision.route_id.in_(ids["route"]))
    await remove("routes", Route, Route.id.in_(ids["route"]))
    await remove("drivers", Driver, Driver.id.in_(drivers))
    await remove("vehicles", Vehicle, Vehicle.id.in_(vehicles))
