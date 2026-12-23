"""Helpers for shipment-intelligence integration tests (real PostgreSQL).

Everything a test creates - vehicles, drivers, shipments, assignments, routes
and the derived intelligence rows, events and alerts - is deleted afterwards,
children first.
"""

import math
import random
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

from sqlalchemy import delete, or_, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.models import (
    Alert,
    AlertTransition,
    Driver,
    IntelligenceEvent,
    Route,
    RouteRevision,
    Shipment,
    ShipmentIntelligence,
    ShipmentRouteAssignment,
    Vehicle,
    VehicleAssignment,
    VehicleMovement,
    VehicleStop,
    VehicleTrip,
)
from app.models.enums import AlertType, DriverStatus, ShipmentStatus
from app.schemas.gps import GpsEvent
from app.schemas.route import RouteCreate, ShipmentRouteAssign
from app.services.geometry import EARTH_RADIUS_METERS, Point
from app.services.route import RouteService
from tests.integration.db_helpers import create_vehicle_record, unique

BASE = datetime(2026, 6, 1, 8, 0, tzinfo=UTC)


def offset(anchor: Point, north: float = 0.0, east: float = 0.0) -> Point:
    dlat = math.degrees(north / EARTH_RADIUS_METERS)
    dlon = math.degrees(east / (EARTH_RADIUS_METERS * math.cos(math.radians(anchor[0]))))
    return anchor[0] + dlat, anchor[1] + dlon


def gps(
    vehicle_id: UUID,
    point: Point,
    *,
    seconds: float,
    speed: float,
    shipment_id: UUID | None = None,
    event_id: UUID | None = None,
) -> GpsEvent:
    return GpsEvent(
        event_id=event_id or uuid4(),
        vehicle_id=vehicle_id,
        shipment_id=shipment_id,
        latitude=point[0],
        longitude=point[1],
        speed_kmph=speed,
        recorded_at=BASE + timedelta(seconds=seconds),
    )


@dataclass
class IntelTracker:
    session_factory: async_sessionmaker[AsyncSession]
    anchor: Point = field(
        default_factory=lambda: (random.uniform(-60.0, -40.0), random.uniform(-170.0, 170.0))
    )
    vehicle_ids: list[UUID] = field(default_factory=list)
    driver_ids: list[UUID] = field(default_factory=list)
    shipment_ids: list[UUID] = field(default_factory=list)
    route_ids: list[UUID] = field(default_factory=list)

    # -- setup ----------------------------------------------------------------
    async def vehicle(self) -> UUID:
        vehicle_id = await create_vehicle_record(self.session_factory)
        self.vehicle_ids.append(vehicle_id)
        return vehicle_id

    async def shipment(
        self,
        *,
        origin: Point | None = None,
        destination: Point | None = None,
        status: ShipmentStatus = ShipmentStatus.IN_TRANSIT,
        expected: datetime | None = None,
        latest: datetime | None = None,
    ) -> UUID:
        origin = origin or offset(self.anchor, 0, 0)
        destination = destination or offset(self.anchor, 0, 30_000)
        async with self.session_factory() as session:
            shipment = Shipment(
                reference=unique("INT"),
                origin={"name": "origin", "latitude": origin[0], "longitude": origin[1]},
                destination={
                    "name": "destination",
                    "latitude": destination[0],
                    "longitude": destination[1],
                },
                status=status,
                expected_delivery_at=expected,
                latest_delivery_at=latest,
            )
            session.add(shipment)
            await session.commit()
            self.shipment_ids.append(shipment.id)
            return shipment.id

    async def assign(
        self,
        vehicle_id: UUID,
        shipment_id: UUID,
        *,
        assigned_at: datetime = BASE,
        ended_at: datetime | None = None,
    ) -> UUID:
        """Assign directly (test setup may back-date or end the assignment)."""
        async with self.session_factory() as session:
            driver = Driver(
                full_name="Test Driver",
                license_number=unique("LIC"),
                status=DriverStatus.ACTIVE,
            )
            session.add(driver)
            await session.flush()
            self.driver_ids.append(driver.id)
            assignment = VehicleAssignment(
                vehicle_id=vehicle_id,
                driver_id=driver.id,
                shipment_id=shipment_id,
                assigned_at=assigned_at,
                ended_at=ended_at,
            )
            session.add(assignment)
            await session.commit()
            return assignment.id

    async def route(self, points: list[Point], *, assign_to: UUID | None = None) -> UUID:
        async with self.session_factory() as session:
            service = RouteService(session, planning_speed_kmph=50.0)
            route = await service.create(
                RouteCreate.model_validate(
                    {
                        "name": unique("route"),
                        "stops": [
                            {"latitude": points[0][0], "longitude": points[0][1]},
                            {"latitude": points[-1][0], "longitude": points[-1][1]},
                        ],
                        "geometry": [[lat, lon] for lat, lon in points],
                    }
                )
            )
            self.route_ids.append(route.id)
            if assign_to is not None:
                await service.assign(assign_to, ShipmentRouteAssign(route_id=route.id))
            return route.id

    # -- reads ------------------------------------------------------------------
    async def intelligence(self, shipment_id: UUID) -> ShipmentIntelligence | None:
        async with self.session_factory() as session:
            return await session.get(ShipmentIntelligence, shipment_id)

    async def movement(self, vehicle_id: UUID) -> VehicleMovement | None:
        async with self.session_factory() as session:
            return await session.get(VehicleMovement, vehicle_id)

    async def trips(self, vehicle_id: UUID) -> list[VehicleTrip]:
        async with self.session_factory() as session:
            rows = await session.execute(
                select(VehicleTrip)
                .where(VehicleTrip.vehicle_id == vehicle_id)
                .order_by(VehicleTrip.started_at)
            )
            return list(rows.scalars())

    async def stops(self, vehicle_id: UUID) -> list[VehicleStop]:
        async with self.session_factory() as session:
            rows = await session.execute(
                select(VehicleStop)
                .where(VehicleStop.vehicle_id == vehicle_id)
                .order_by(VehicleStop.started_at)
            )
            return list(rows.scalars())

    async def events(
        self, *, vehicle_id: UUID | None = None, shipment_id: UUID | None = None
    ) -> list[IntelligenceEvent]:
        conditions = []
        if vehicle_id is not None:
            conditions.append(IntelligenceEvent.vehicle_id == vehicle_id)
        if shipment_id is not None:
            conditions.append(IntelligenceEvent.shipment_id == shipment_id)
        async with self.session_factory() as session:
            rows = await session.execute(
                select(IntelligenceEvent)
                .where(*conditions)
                .order_by(IntelligenceEvent.occurred_at, IntelligenceEvent.created_at)
            )
            return list(rows.scalars())

    async def event_types(self, **filters: UUID) -> list[str]:
        return [event.event_type for event in await self.events(**filters)]

    async def alerts(self, alert_type: AlertType, **filters: UUID) -> list[Alert]:
        conditions = [Alert.type == alert_type]
        if "vehicle_id" in filters:
            conditions.append(Alert.vehicle_id == filters["vehicle_id"])
        if "shipment_id" in filters:
            conditions.append(Alert.shipment_id == filters["shipment_id"])
        async with self.session_factory() as session:
            rows = await session.execute(
                select(Alert).where(*conditions).order_by(Alert.created_at)
            )
            return list(rows.scalars())

    async def transitions(self, alert_id: UUID) -> list[AlertTransition]:
        async with self.session_factory() as session:
            rows = await session.execute(
                select(AlertTransition)
                .where(AlertTransition.alert_id == alert_id)
                .order_by(AlertTransition.created_at)
            )
            return list(rows.scalars())

    # -- cleanup ----------------------------------------------------------------
    async def cleanup(self) -> None:
        vehicles, shipments = self.vehicle_ids, self.shipment_ids
        async with self.session_factory() as session:
            if vehicles or shipments:
                scope = or_(
                    IntelligenceEvent.vehicle_id.in_(vehicles),
                    IntelligenceEvent.shipment_id.in_(shipments),
                )
                await session.execute(delete(IntelligenceEvent).where(scope))
                alert_ids = select(Alert.id).where(
                    or_(Alert.vehicle_id.in_(vehicles), Alert.shipment_id.in_(shipments))
                )
                await session.execute(
                    delete(AlertTransition).where(AlertTransition.alert_id.in_(alert_ids))
                )
                await session.execute(
                    delete(Alert).where(
                        or_(Alert.vehicle_id.in_(vehicles), Alert.shipment_id.in_(shipments))
                    )
                )
                await session.execute(
                    delete(VehicleMovement).where(VehicleMovement.vehicle_id.in_(vehicles))
                )
                await session.execute(
                    delete(VehicleStop).where(VehicleStop.vehicle_id.in_(vehicles))
                )
                await session.execute(
                    delete(VehicleTrip).where(VehicleTrip.vehicle_id.in_(vehicles))
                )
                await session.execute(
                    delete(ShipmentIntelligence).where(
                        ShipmentIntelligence.shipment_id.in_(shipments)
                    )
                )
                await session.execute(
                    delete(ShipmentRouteAssignment).where(
                        ShipmentRouteAssignment.shipment_id.in_(shipments)
                    )
                )
                await session.execute(
                    delete(VehicleAssignment).where(
                        or_(
                            VehicleAssignment.vehicle_id.in_(vehicles),
                            VehicleAssignment.shipment_id.in_(shipments),
                        )
                    )
                )
            if self.route_ids:
                await session.execute(
                    delete(RouteRevision).where(RouteRevision.route_id.in_(self.route_ids))
                )
                await session.execute(delete(Route).where(Route.id.in_(self.route_ids)))
            if shipments:
                await session.execute(delete(Shipment).where(Shipment.id.in_(shipments)))
            if self.driver_ids:
                await session.execute(delete(Driver).where(Driver.id.in_(self.driver_ids)))
            if vehicles:
                await session.execute(delete(Vehicle).where(Vehicle.id.in_(vehicles)))
            await session.commit()
