"""Is the demo whole, connected, and inside its organization? Reads only."""

from __future__ import annotations

from itertools import combinations
from typing import Any
from uuid import UUID

from sqlalchemy import Table, and_, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import (
    Alert,
    Base,
    Device,
    Driver,
    DriverVehicleAssignment,
    Geofence,
    GpsTelemetry,
    IntelligenceEvent,
    MaintenanceRecord,
    Notification,
    Route,
    RouteRevision,
    Shipment,
    ShipmentRouteAssignment,
    Vehicle,
    VehicleAssignment,
    VehicleTrip,
)
from app.models.enums import ShipmentStatus
from simulator.demo.records import DemoRecords

#: Audit log name of a kind of record: its label and table.
KINDS: dict[str, tuple[str, Any]] = {
    "vehicle": ("Vehicles", Vehicle),
    "driver": ("Drivers", Driver),
    "device": ("Devices", Device),
    "driver_vehicle_assignment": ("Drivers with a usual vehicle", DriverVehicleAssignment),
    "shipment": ("Shipments", Shipment),
    "assignment": ("Assignments to a vehicle and driver", VehicleAssignment),
    "route": ("Routes", Route),
    "geofence": ("Geofences", Geofence),
    "maintenance": ("Maintenance records", MaintenanceRecord),
}


async def created_ids(records: DemoRecords) -> dict[str, set[UUID]]:
    """The records of the current demo by kind, as the audit log has them."""
    found: dict[str, set[UUID]] = {kind: set() for kind in KINDS}
    run = await records.current()
    if run is not None:
        for _, kind, identifier in await records.created(run):
            if kind in found:
                found[kind].add(UUID(identifier))
    return found


async def summary(records: DemoRecords) -> dict[str, int]:
    """What exists now."""
    ids = await created_ids(records)
    counts: dict[str, int] = {}
    async with records.session() as session:

        async def count(model: Any, *where: Any) -> int:
            statement = select(func.count()).select_from(model).where(*where)
            return int(await session.scalar(statement) or 0)

        for kind, (label, model) in KINDS.items():
            counts[label] = await count(model, model.id.in_(ids[kind]))
            if kind == "shipment":
                states = await session.execute(
                    select(Shipment.status, func.count())
                    .where(Shipment.id.in_(ids[kind]))
                    .group_by(Shipment.status)
                    .order_by(Shipment.status)
                )
                for status, number in states:
                    counts[f"  {status.value.replace('_', ' ')}"] = number
        vehicles = ids["vehicle"]
        about = or_(
            IntelligenceEvent.vehicle_id.in_(vehicles),
            IntelligenceEvent.shipment_id.in_(ids["shipment"]),
            IntelligenceEvent.payload["driver_id"].astext.in_(map(str, ids["driver"])),
        )
        events = select(IntelligenceEvent.id).where(
            IntelligenceEvent.organization_id == records.organization_id, about
        )
        counts["Positions"] = await count(GpsTelemetry, GpsTelemetry.vehicle_id.in_(vehicles))
        counts["Trips"] = await count(VehicleTrip, VehicleTrip.vehicle_id.in_(vehicles))
        counts["Alerts"] = await count(Alert, Alert.vehicle_id.in_(vehicles))
        counts["Operational events"] = await count(
            IntelligenceEvent, IntelligenceEvent.id.in_(events)
        )
        counts["Notifications"] = await count(Notification, Notification.event_id.in_(events))
    return counts


async def problems(records: DemoRecords) -> list[str]:
    """Empty when everything is as it should be."""
    run = await records.current()
    if run is None:
        return ["This organization has no demo data."]
    found = [] if run.complete else ["The seed was interrupted; run it again to complete it."]
    ids = await created_ids(records)
    # Without a tenant: a record in the wrong organization must be seen, not hidden.
    async with records.unscoped() as session:
        for kind, (label, model) in KINDS.items():
            table: Table = model.__table__
            foreign = await session.scalar(
                select(func.count())
                .select_from(table)
                .where(
                    table.c.id.in_(ids[kind]), table.c.organization_id != records.organization_id
                )
            )
            if foreign:
                found.append(f"{label}: {foreign} belong to another organization.")
        found += await _crossed_boundaries(session, records.organization_id)
        found += await _shipments(session, ids["shipment"])
    return found


async def _crossed_boundaries(session: AsyncSession, organization_id: UUID) -> list[str]:
    """Rows that connect records of this organization with those of another."""
    found = []
    for table in Base.metadata.sorted_tables:
        owned = "organization_id" in table.c
        parents: list[tuple[str, Any, Table]] = []
        for key in table.foreign_keys:
            parent = key.column.table
            if key.column.name == "id" and "organization_id" in parent.c and parent is not table:
                parents.append((key.parent.name, key.parent, parent.alias()))  # type: ignore[arg-type]
        checks: list[tuple[str, Any, Any]] = []
        if owned:
            for name, column, parent in parents:
                joined = table.join(parent, parent.c.id == column)
                checks.append((f"{table.name}.{name}", joined, (table, parent)))
        else:
            for (one, a, first), (two, b, second) in combinations(parents, 2):
                joined = table.join(first, first.c.id == a).join(second, second.c.id == b)
                checks.append((f"{table.name}.{one}/{two}", joined, (first, second)))
        for label, joined, (left, right) in checks:
            count = await session.scalar(
                select(func.count())
                .select_from(joined)
                .where(
                    left.c.organization_id != right.c.organization_id,
                    or_(
                        left.c.organization_id == organization_id,
                        right.c.organization_id == organization_id,
                    ),
                )
            )
            if count:
                found.append(f"{label}: {count} rows connect two organizations.")
    # Routes own their revisions, which name no organization.
    crossed = await session.scalar(
        select(func.count())
        .select_from(ShipmentRouteAssignment)
        .join(Shipment, Shipment.id == ShipmentRouteAssignment.shipment_id)
        .join(RouteRevision, RouteRevision.id == ShipmentRouteAssignment.route_revision_id)
        .join(Route, Route.id == RouteRevision.route_id)
        .where(
            Shipment.organization_id != Route.organization_id,
            or_(
                Shipment.organization_id == organization_id,
                Route.organization_id == organization_id,
            ),
        )
    )
    if crossed:
        found.append(f"{crossed} shipments follow a route of another organization.")
    return found


async def _shipments(session: AsyncSession, ids: set[UUID]) -> list[str]:
    found = []
    assignments = select(VehicleAssignment.id).where(VehicleAssignment.shipment_id == Shipment.id)
    active = assignments.where(VehicleAssignment.ended_at.is_(None))
    rules = {
        "is delivered, but not when": and_(
            Shipment.status == ShipmentStatus.DELIVERED, Shipment.delivered_at.is_(None)
        ),
        "is delivered, but nobody carried it": and_(
            Shipment.status == ShipmentStatus.DELIVERED, ~assignments.exists()
        ),
        "is on its way, but nobody carries it": and_(
            Shipment.status.in_((ShipmentStatus.IN_TRANSIT, ShipmentStatus.ASSIGNED)),
            ~active.exists(),
        ),
        "waits, but somebody carries it": and_(
            Shipment.status == ShipmentStatus.CREATED, active.exists()
        ),
        "has positions of a vehicle that never carried it": select(GpsTelemetry.event_id)
        .where(
            GpsTelemetry.shipment_id == Shipment.id,
            ~assignments.where(VehicleAssignment.vehicle_id == GpsTelemetry.vehicle_id).exists(),
        )
        .exists(),
    }
    for sentence, rule in rules.items():
        rows = await session.scalars(
            select(Shipment.reference)
            .where(Shipment.id.in_(ids), rule)
            .order_by(Shipment.reference)
        )
        found += [f"Shipment {reference} {sentence}." for reference in rows]
    return found
