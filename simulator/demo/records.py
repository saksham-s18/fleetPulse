"""The database side of the demo seed.

Records are created through the API. Three things cannot be done there, and are done
here, always for one organization and only for rows that the seed created itself:

* knowing what the seed created. Every request of the seed carries the name of its step
  as the correlation id, which the API writes into the organization's audit log in the
  same transaction as the change. That log is the list; names and numbers never are;
* the past. The API only knows "now", so the times of last month's records are set
  afterwards, and past deliveries are closed by the application's own services, which
  take the time as an argument;
* removing everything again (:mod:`simulator.demo.reset`).

Positions, trips, stops, alerts, arrival times and figures are never written here. They
come from the workers.
"""

from __future__ import annotations

import secrets
from collections.abc import AsyncIterator, Collection, Iterable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any
from uuid import UUID

from sqlalchemy import func, select, text, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.context import correlation_scope
from app.models import (
    AuditEvent,
    Device,
    Driver,
    GpsTelemetry,
    Route,
    RouteRevision,
    Shipment,
    ShipmentRouteAssignment,
    StatusChange,
    Vehicle,
    VehicleAssignment,
    VehicleMovement,
)
from app.models.enums import ShipmentStatus
from app.models.tenant import TenantScoped
from app.schemas.gps import GpsEvent
from app.security.tenancy import tenant_scope
from app.services.audit import AuditAction, AuditService
from app.services.intelligence.events import EventType, ShipmentDelivered, record_event
from app.services.intelligence.lifecycle import close_shipment_intelligence
from app.services.shipment_transitions import validate_transition
from simulator.demo import fleet

STARTED = "demo.seed_started"
COMPLETED = "demo.seed_completed"
RESET = "demo.reset"


class DemoError(RuntimeError):
    """Something the person who runs the command has to know."""


class DemoConflictError(DemoError):
    """The organization has records of its own under the numbers of the demo."""


@dataclass(frozen=True, slots=True)
class Run:
    """One seed, from its start until it is reset."""

    id: str
    #: The moment that counts as "now" for the demo's past.
    anchor: datetime
    complete: bool

    def step(self, name: str) -> str:
        return f"demo-{self.id}.{name}"


class DemoRecords:
    def __init__(
        self,
        factory: async_sessionmaker[AsyncSession],
        organization_id: UUID,
        user_id: UUID | None,
    ) -> None:
        self._factory = factory
        self.organization_id = organization_id
        self._user_id = user_id

    @asynccontextmanager
    async def session(self) -> AsyncIterator[AsyncSession]:
        """A session that can neither see nor change another organization's records."""
        with tenant_scope(self.organization_id):
            async with self._factory() as session:
                yield session

    @asynccontextmanager
    async def unscoped(self) -> AsyncIterator[AsyncSession]:
        """For the check, which looks for connections to other organizations. Read only."""
        async with self._factory() as session:
            await session.execute(text("SET TRANSACTION READ ONLY"))
            yield session

    @asynccontextmanager
    async def exclusive(self) -> AsyncIterator[None]:
        """One seed or reset at a time; released even if this process is killed."""
        key = {"key": f"fleetpulse-demo:{self.organization_id}"}
        async with self._factory() as session:
            if not await session.scalar(
                text("SELECT pg_try_advisory_lock(hashtextextended(:key, 0))"), key
            ):
                raise DemoError("The demo data of this organization is already being changed.")
            try:
                yield
            finally:
                await session.execute(
                    text("SELECT pg_advisory_unlock(hashtextextended(:key, 0))"), key
                )

    # -- the run ------------------------------------------------------------
    async def current(self) -> Run | None:
        async with self.session() as session:
            events = select(AuditEvent).where(AuditEvent.organization_id == self.organization_id)
            last = await session.scalar(
                events.where(AuditEvent.action.in_((STARTED, RESET)))
                .order_by(AuditEvent.occurred_at.desc())
                .limit(1)
            )
            if last is None or last.action == RESET:
                return None
            run = Run(last.details["run"], datetime.fromisoformat(last.details["anchor"]), False)
            completed = await session.scalar(
                events.where(
                    AuditEvent.action == COMPLETED,
                    AuditEvent.correlation_id == run.step("completed"),
                ).limit(1)
            )
            return Run(run.id, run.anchor, completed is not None)

    async def begin(self, now: datetime) -> Run:
        """The unfinished or complete seed, or a new one."""
        run = await self.current()
        if run is None:
            await self._refuse_conflicts()
            run = Run(secrets.token_hex(4), now, False)
            await self.note(run, "started", STARTED, {"run": run.id, "anchor": now.isoformat()})
        return run

    async def note(
        self, run: Run, step: str, action: str, details: dict[str, Any] | None = None
    ) -> None:
        with correlation_scope(run.step(step)):
            async with self.session() as session:
                self.record(session, action, "demo", run.id, details or {})
                await session.commit()

    async def steps(self, run: Run) -> dict[str, str]:
        """What has been done, and the id of the record that it was done to."""
        return {step: identifier for step, _, identifier in await self.created(run)}

    async def created(self, run: Run) -> list[tuple[str, str, str]]:
        """``(step, resource type, resource id)`` of everything the seed did."""
        prefix = run.step("")
        async with self.session() as session:
            rows = await session.execute(
                select(AuditEvent.correlation_id, AuditEvent.resource_type, AuditEvent.resource_id)
                .where(
                    AuditEvent.organization_id == self.organization_id,
                    AuditEvent.outcome == "success",
                    AuditEvent.occurred_at >= run.anchor - timedelta(minutes=5),
                    AuditEvent.correlation_id.startswith(prefix, autoescape=True),
                )
                .order_by(AuditEvent.occurred_at)
            )
            return [
                (str(step).removeprefix(prefix), kind, str(identifier))
                for step, kind, identifier in rows
                if identifier is not None
            ]

    async def _refuse_conflicts(self) -> None:
        """Before anything is created: a record of the same number is somebody's own."""
        numbers: list[tuple[Any, Iterable[str]]] = [
            (Vehicle.registration_number, (v.body["registration_number"] for v in fleet.VEHICLES)),
            (Device.serial_number, (v.device["serial_number"] for v in fleet.VEHICLES)),
            (Shipment.reference, (shipment.reference for shipment in fleet.SHIPMENTS)),
        ]
        epoch = datetime(2000, 1, 1)
        bodies = [driver.body(epoch) for driver in fleet.DRIVERS]
        numbers.append((Driver.license_number, (body["license_number"] for body in bodies)))
        numbers.append((Driver.phone, (body["phone"] for body in bodies)))
        found: list[str] = []
        async with self.session() as session:
            for column, values in numbers:
                found += await session.scalars(select(column).where(column.in_(list(values))))
        if found:
            raise DemoConflictError(
                "Nothing was created. The organization already has records with these numbers, "
                f"which the demo would use: {', '.join(sorted(found))}. "
                "Rename them, or use another organization."
            )

    # -- the past ------------------------------------------------------------
    async def date_back(
        self, run: Run, model: type[TenantScoped], identifier: str, **times: datetime | None
    ) -> None:
        """Set the times of a record that still has the time of its creation by the API."""
        table: Any = model
        values = {name: at for name, at in times.items() if at is not None}
        first = "created_at" if hasattr(model, "created_at") else "assigned_at"
        async with self.session() as session:
            await session.execute(
                update(table)
                .where(table.id == UUID(identifier), getattr(table, first) >= run.anchor)
                .values(**values)
                .execution_options(synchronize_session=False)
            )
            await session.commit()

    async def date_route(self, run: Run, route_id: str, at: datetime) -> None:
        async with self.session() as session:
            # Revisions carry no owner; the route is looked up as this organization's.
            if await session.get(Route, UUID(route_id)) is not None:
                await session.execute(
                    update(RouteRevision)
                    .where(
                        RouteRevision.route_id == UUID(route_id),
                        RouteRevision.created_at >= run.anchor,
                    )
                    .values(created_at=at)
                )
                await session.commit()

    async def date_route_use(self, run: Run, shipment_id: str, at: datetime) -> None:
        async with self.session() as session:
            shipment = await session.get(Shipment, UUID(shipment_id))
            assert shipment is not None
            await session.execute(
                update(ShipmentRouteAssignment)
                .where(
                    ShipmentRouteAssignment.shipment_id == shipment.id,
                    ShipmentRouteAssignment.assigned_at >= run.anchor,
                )
                .values(assigned_at=at)
            )
            await session.commit()

    async def date_status(self, run: Run, subject: Any, to_status: str, at: datetime) -> None:
        """``subject`` is ``StatusChange.vehicle_id == id`` or the same of a shipment."""
        async with self.session() as session:
            change = await session.scalar(
                select(StatusChange)
                .where(
                    subject,
                    StatusChange.to_status == to_status,
                    StatusChange.changed_at >= run.anchor,
                )
                .order_by(StatusChange.changed_at)
                .limit(1)
            )
            if change is not None:
                change.changed_at = at
                await session.commit()

    async def deliver(
        self, run: Run, step: str, shipment_id: str, *, at: datetime, deadline: datetime
    ) -> None:
        """As ``ShipmentService.update_status`` does, at a time in the past."""
        with correlation_scope(run.step(step)):
            async with self.session() as session:
                shipment = await session.get(Shipment, UUID(shipment_id), with_for_update=True)
                assert shipment is not None
                validate_transition(shipment.status, ShipmentStatus.DELIVERED)
                shipment.status = ShipmentStatus.DELIVERED
                shipment.delivered_at = at
                shipment.expected_delivery_at = deadline
                await close_shipment_intelligence(
                    session,
                    shipment,
                    now=at,
                    correlation_id=f"shipment-status:{shipment.id}:delivered",
                )
                await record_event(
                    session,
                    event_type=EventType.SHIPMENT_DELIVERED,
                    dedupe_key=f"delivered:{shipment.id}",
                    occurred_at=at,
                    payload=ShipmentDelivered(delivered_at=at, deadline=deadline),
                    vehicle_id=None,
                    shipment_id=shipment.id,
                    correlation_id=run.step(step),
                )
                self.record(
                    session,
                    AuditAction.SHIPMENT_STATUS,
                    "shipment",
                    shipment.id,
                    {"status": ShipmentStatus.DELIVERED.value},
                )
                assignment = await session.scalar(
                    select(VehicleAssignment).where(
                        VehicleAssignment.shipment_id == shipment.id,
                        VehicleAssignment.ended_at.is_(None),
                    )
                )
                assert assignment is not None
                assignment.ended_at = at + timedelta(minutes=5)
                await session.commit()

    # -- positions ------------------------------------------------------------
    async def stored(self, vehicle_id: UUID, events: Collection[UUID]) -> set[UUID]:
        async with self.session() as session:
            rows = await session.scalars(
                select(GpsTelemetry.event_id)
                .join(Vehicle, Vehicle.id == GpsTelemetry.vehicle_id)
                .where(GpsTelemetry.vehicle_id == vehicle_id, GpsTelemetry.event_id.in_(events))
            )
            return set(rows)

    async def progress(self, event: GpsEvent) -> tuple[int, datetime | None]:
        """Positions of the vehicle stored, and the last one that was evaluated."""
        async with self.session() as session:
            count = await session.scalar(
                select(func.count())
                .select_from(GpsTelemetry)
                .join(Vehicle, Vehicle.id == GpsTelemetry.vehicle_id)
                .where(
                    GpsTelemetry.vehicle_id == event.vehicle_id,
                    GpsTelemetry.recorded_at <= event.recorded_at,
                )
            )
            evaluated = await session.scalar(
                select(VehicleMovement.last_recorded_at)
                .join(Vehicle, Vehicle.id == VehicleMovement.vehicle_id)
                .where(VehicleMovement.vehicle_id == event.vehicle_id)
            )
            return int(count or 0), evaluated

    # -- the audit log ------------------------------------------------------------
    def record(
        self,
        session: AsyncSession,
        action: str,
        kind: str,
        identifier: str | UUID,
        details: dict[str, Any],
    ) -> None:
        AuditService(session).record(
            action,
            resource_type=kind,
            resource_id=identifier,
            details=details,
            actor_user_id=self._user_id,
            organization_id=self.organization_id,
        )
