"""A small fleet whose key figures can be worked out by hand.

The reporting week is Monday 2 to Sunday 8 March 2026 (UTC, 168 hours); "now"
is 20 March. Per organization:

=======  ==========================================================  =========
vehicle  history                                                     in service
=======  ==========================================================  =========
V1       active; 2 trips, 3 h, 150 km                                168 h
V2       active; 1 trip 4 h, 200 km; 1 unfinished trip               168 h
V3       active, deactivated on 5 March 00:00; no trip               72 h
V4       created on 15 March                                         0 h
V5       deactivated on 1 February                                   0 h
=======  ==========================================================  =========

========  ==============================================================
shipment  history
========  ==============================================================
S1        due 2 Mar 10:00, delivered 09:45 by D1 with V1, route R1
S2        due 3 Mar 09:00, delivered 09:30 by D1 with V1, route R1
S3        due 4 Mar 10:00, delivered 12:00 by D2, started by D1, V2, R2
S4        no deadline, delivered 5 Mar 12:00 by D2 with V2
S5        due 6 Mar, cancelled 5 Mar
S6        due 7 Mar, still in transit
S7        created 8 Mar 23:30, no deadline, still open
S8        the week before: due 25 Feb 12:00, delivered 11:00 by D1, V1
S9        cancelled before changes were recorded
========  ==============================================================
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.models import (
    Driver,
    GpsTelemetry,
    IntelligenceEvent,
    MaintenanceRecord,
    Route,
    RouteRevision,
    Shipment,
    ShipmentIntelligence,
    ShipmentRouteAssignment,
    StatusChange,
    Vehicle,
    VehicleAssignment,
    VehicleMovement,
    VehicleStop,
    VehicleTrip,
)
from app.models.enums import (
    DelayStatus,
    DriverAvailability,
    DriverStatus,
    MaintenanceKind,
    MaintenanceStatus,
    MovementState,
    ShipmentStatus,
    StopStatus,
    TripStatus,
    VehicleStatus,
)
from app.services.intelligence.events import EventType

FIRST_DAY, LAST_DAY = date(2026, 3, 2), date(2026, 3, 8)
NOW = datetime(2026, 3, 20, 12, tzinfo=UTC)
PLACE = {"name": "Hub", "latitude": 52.5, "longitude": 13.4}


def at(day: int, hour: int = 0, minute: int = 0, month: int = 3) -> datetime:
    return datetime(2026, month, day, hour, minute, tzinfo=UTC)


@dataclass
class World:
    """Builds rows for one organization and remembers their ids by short name."""

    organization_id: UUID
    ids: dict[str, UUID] = field(default_factory=dict)
    rows: list[Any] = field(default_factory=list)

    def __getitem__(self, name: str) -> UUID:
        return self.ids[name]

    def _new(self, name: str) -> UUID:
        return self.ids.setdefault(name, uuid4())

    def vehicle(
        self,
        name: str,
        created: datetime,
        status: VehicleStatus = VehicleStatus.ACTIVE,
        kind: str = "van",
    ) -> None:
        self.rows.append(
            Vehicle(
                id=self._new(name),
                organization_id=self.organization_id,
                registration_number=name,
                vehicle_type=kind,
                status=status,
                created_at=created,
            )
        )

    def driver(self, name: str, **values: Any) -> None:
        self.rows.append(
            Driver(
                id=self._new(name),
                organization_id=self.organization_id,
                full_name=f"Driver {name}",
                license_number=f"L-{name}",
                created_at=at(1, month=1),
                **values,
            )
        )

    def shipment(
        self,
        name: str,
        created: datetime,
        status: ShipmentStatus,
        *,
        delivered: datetime | None = None,
        latest: datetime | None = None,
        expected: datetime | None = None,
    ) -> None:
        self.rows.append(
            Shipment(
                id=self._new(name),
                organization_id=self.organization_id,
                reference=name,
                origin=PLACE,
                destination=PLACE,
                status=status,
                created_at=created,
                delivered_at=delivered,
                latest_delivery_at=latest,
                expected_delivery_at=expected,
            )
        )

    def change(self, name: str, before: str | None, after: str, when: datetime) -> None:
        subject = "vehicle_id" if name.startswith("V") else "shipment_id"
        self.rows.append(
            StatusChange(
                organization_id=self.organization_id,
                from_status=before,
                to_status=after,
                changed_at=when,
                **{subject: self[name]},
            )
        )

    def assign(
        self,
        shipment: str,
        vehicle: str,
        driver: str,
        since: datetime,
        until: datetime | None = None,
    ) -> None:
        self.rows.append(
            VehicleAssignment(
                organization_id=self.organization_id,
                vehicle_id=self[vehicle],
                driver_id=self[driver],
                shipment_id=self[shipment],
                assigned_at=since,
                ended_at=until,
            )
        )

    def trip(
        self,
        name: str,
        vehicle: str,
        started: datetime,
        ended: datetime | None,
        km: float,
        shipment: str | None = None,
    ) -> None:
        self.rows.append(
            VehicleTrip(
                id=self._new(name),
                vehicle_id=self[vehicle],
                shipment_id=self[shipment] if shipment else None,
                status=TripStatus.COMPLETED if ended else TripStatus.ACTIVE,
                started_at=started,
                ended_at=ended,
                start_latitude=52.5,
                start_longitude=13.4,
                distance_m=km * 1000,
            )
        )

    def stop(
        self,
        vehicle: str,
        trip: str,
        started: datetime,
        ended: datetime,
        *,
        prolonged: bool = False,
        gap: bool = False,
        place: tuple[float, float] = (52.501, 13.401),
    ) -> None:
        self.rows.append(
            VehicleStop(
                vehicle_id=self[vehicle],
                trip_id=self[trip],
                status=StopStatus.COMPLETED,
                started_at=started,
                ended_at=ended,
                latitude=place[0],
                longitude=place[1],
                prolonged=prolonged,
                prolonged_at=started + timedelta(minutes=20) if prolonged else None,
                gap_inferred=gap,
            )
        )

    def event(
        self,
        kind: EventType,
        when: datetime,
        *,
        shipment: str | None = None,
        vehicle: str | None = None,
        **payload: Any,
    ) -> None:
        self.rows.append(
            IntelligenceEvent(
                event_type=kind.value,
                schema_version="1.0",
                dedupe_key=str(uuid4()),
                occurred_at=when,
                shipment_id=self[shipment] if shipment else None,
                vehicle_id=self[vehicle] if vehicle else None,
                organization_id=self.organization_id,
                payload=payload,
            )
        )

    def route(self, name: str, hours: float) -> None:
        self.rows.append(
            Route(
                id=self._new(name),
                organization_id=self.organization_id,
                name=name,
                created_at=at(1, month=1),
            )
        )
        self.rows.append(
            RouteRevision(
                id=self._new(f"{name}.1"),
                route_id=self[name],
                revision=1,
                stops=[],
                distance_m=100_000,
                duration_s=round(hours * 3600),
                provider="test",
            )
        )

    def plan(self, shipment: str, route: str, when: datetime) -> None:
        self.rows.append(
            ShipmentRouteAssignment(
                shipment_id=self[shipment], route_revision_id=self[f"{route}.1"], assigned_at=when
            )
        )

    def position(self, vehicle: str, when: datetime, state: MovementState) -> None:
        self.rows.append(
            GpsTelemetry(
                event_id=uuid4(),
                vehicle_id=self[vehicle],
                recorded_at=when,
                received_at=when,
                latitude=52.5,
                longitude=13.4,
                speed_kmh=0,
                heading=0,
            )
        )
        self.rows.append(
            VehicleMovement(vehicle_id=self[vehicle], state=state, last_recorded_at=when)
        )

    async def save(self, factory: async_sessionmaker[AsyncSession]) -> World:
        """Parents first: the models have no relationships that would order them."""
        order = (Vehicle, Driver, Shipment, Route, RouteRevision, VehicleTrip)
        async with factory() as session:
            for kind in order:
                session.add_all([row for row in self.rows if type(row) is kind])
                await session.flush()
            session.add_all([row for row in self.rows if type(row) not in order])
            await session.commit()
        self.rows.clear()
        return self


def build_world(organization_id: UUID) -> World:
    world = World(organization_id)
    world.vehicle("V1", at(1, month=1))
    world.vehicle("V2", at(1, month=1), kind="truck")
    world.vehicle("V3", at(1, month=1), VehicleStatus.INACTIVE)
    world.vehicle("V4", at(15))
    world.vehicle("V5", at(1, month=1), VehicleStatus.INACTIVE)
    world.change("V3", "active", "inactive", at(5))
    world.change("V5", None, "inactive", at(1, month=2))

    world.driver("D1", license_expires_on=date(2026, 3, 31))
    world.driver("D2", availability=DriverAvailability.ON_LEAVE)
    world.driver("D3", status=DriverStatus.INACTIVE, license_expires_on=date(2020, 1, 1))

    world.route("R1", hours=1.5)
    world.route("R2", hours=3)

    delivered, in_transit = ShipmentStatus.DELIVERED, ShipmentStatus.IN_TRANSIT
    world.shipment("S1", at(1, 8), delivered, delivered=at(2, 9, 45), latest=at(2, 10))
    world.shipment("S2", at(2, 8), delivered, delivered=at(3, 9, 30), expected=at(3, 9))
    world.shipment("S3", at(3, 8), delivered, delivered=at(4, 12), latest=at(4, 10))
    world.shipment("S4", at(4, 12), delivered, delivered=at(5, 12))
    world.shipment("S5", at(3, 8), ShipmentStatus.CANCELLED, latest=at(6, 12))
    world.shipment("S6", at(4, 8), in_transit, latest=at(7, 12))
    world.shipment("S7", at(8, 23, 30), ShipmentStatus.CREATED)
    world.shipment(
        "S8", at(24, month=2), delivered, delivered=at(25, 11, month=2), latest=at(25, 12, month=2)
    )
    world.shipment("S9", at(1, month=2), ShipmentStatus.CANCELLED)

    world.assign("S8", "V1", "D1", at(25, 8, month=2), at(25, 12, month=2))
    world.assign("S1", "V1", "D1", at(2, 7), at(2, 11))
    world.assign("S2", "V1", "D1", at(3, 7), at(3, 11))
    world.assign("S3", "V2", "D1", at(3, 12), at(3, 13))
    world.assign("S3", "V2", "D2", at(4, 7), at(4, 13))
    world.assign("S4", "V2", "D2", at(5, 7), at(5, 13))
    world.assign("S6", "V1", "D1", at(6, 7))

    for name, start, end in (
        ("S8", at(25, 8, month=2), at(25, 11, month=2)),
        ("S1", at(2, 8), at(2, 9, 45)),
        ("S2", at(3, 8), at(3, 9, 30)),
        ("S3", at(4, 8), at(4, 12)),
        ("S4", at(5, 8), at(5, 12)),
    ):
        world.change(name, "assigned", "in_transit", start)
        world.change(name, "in_transit", "delivered", end)
    world.change("S5", "created", "cancelled", at(5, 9))
    world.change("S6", "assigned", "in_transit", at(6, 8))

    world.plan("S1", "R1", at(2, 7))
    world.plan("S2", "R1", at(3, 7))
    world.plan("S3", "R2", at(4, 7))

    world.trip("T0", "V1", at(25, 8, month=2), at(25, 9, month=2), 40, "S8")
    world.trip("T1", "V1", at(2, 8), at(2, 10), 100, "S1")
    world.trip("T2", "V1", at(3, 8), at(3, 9), 50, "S2")
    world.trip("T3", "V2", at(4, 8), at(4, 12), 200, "S3")
    world.trip("T4", "V2", at(6, 8), None, 30)
    world.stop("V1", "T1", at(2, 8, 30), at(2, 8, 40))
    # Parking at the end of a trip is not a stop on the way, however long.
    world.stop("V1", "T1", at(2, 10), at(3, 8), prolonged=True)
    world.stop("V2", "T3", at(4, 9), at(4, 9, 30), prolonged=True)
    world.stop("V2", "T3", at(4, 10), at(4, 10, 30), gap=True)

    eta = EventType.ETA_UPDATED
    world.event(eta, at(2, 8, 10), shipment="S1", eta=at(2, 9, 40).isoformat())
    world.event(eta, at(2, 9), shipment="S1", eta=at(2, 9, 45).isoformat())  # too late to count
    world.event(eta, at(3, 8), shipment="S2", eta=at(3, 9).isoformat())
    world.event(eta, at(4, 8), shipment="S3", eta=None)
    world.event(EventType.AT_RISK, at(3, 8), shipment="S2", status="at_risk")
    world.event(EventType.DELAYED, at(3, 8, 30), shipment="S2", status="delayed")
    world.event(EventType.DELAYED, at(4, 9), shipment="S3", status="delayed")
    world.event(EventType.DELAY_RECOVERED, at(4, 9, 10), shipment="S3", status="on_time")
    world.event(EventType.DELAYED, at(4, 9, 30), shipment="S3", status="delayed")
    world.event(EventType.SEVERELY_DELAYED, at(4, 11), shipment="S3", status="severely_delayed")
    for shipment, vehicle, route, when, meters in (
        ("S2", "V1", "R1", at(3, 8, 20), 800),
        ("S3", "V2", "R2", at(4, 8, 20), 300),
        ("S3", "V2", "R2", at(4, 11, 20), 500),
    ):
        world.event(
            EventType.ROUTE_DEVIATION,
            when,
            shipment=shipment,
            vehicle=vehicle,
            route_revision_id=str(world[f"{route}.1"]),
            deviation_meters=meters,
            threshold_meters=200,
            position={"latitude": 52.601, "longitude": 13.501},
        )

    # Now, 20 March 12:00: V1 stands still on S6, V2's position is a day old.
    world.position("V1", NOW - timedelta(minutes=1), MovementState.STOPPED)
    world.position("V2", NOW - timedelta(days=1), MovementState.MOVING)
    for name, shipment_status, deadline in (
        ("S1", DelayStatus.DELIVERED, at(2, 10)),
        ("S6", DelayStatus.SEVERELY_DELAYED, at(7, 12)),
    ):
        world.rows.append(
            ShipmentIntelligence(
                shipment_id=world[name], delay_status=shipment_status, deadline_at=deadline
            )
        )
    scheduled = {"kind": MaintenanceKind.INSPECTION, "title": "Yearly"}
    for vehicle, status, times in (
        ("V1", MaintenanceStatus.SCHEDULED, {"scheduled_for": NOW + timedelta(days=2)}),
        ("V2", MaintenanceStatus.SCHEDULED, {"scheduled_for": NOW - timedelta(days=2)}),
        ("V2", MaintenanceStatus.SCHEDULED, {"scheduled_for": NOW + timedelta(days=90)}),
        ("V1", MaintenanceStatus.COMPLETED, {"started_at": at(7), "finished_at": at(7, 5)}),
    ):
        world.rows.append(
            MaintenanceRecord(
                organization_id=organization_id,
                vehicle_id=world[vehicle],
                status=status,
                **scheduled,
                **times,
            )
        )
    return world
