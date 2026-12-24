"""Helpers for geofence/alert integration tests (real PostgreSQL)."""

import math
import random
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import delete, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.models import (
    Alert,
    AlertTransition,
    Geofence,
    GeofenceVehicleState,
    GpsTelemetry,
    IntelligenceEvent,
    Shipment,
)
from app.models.enums import ShipmentStatus
from app.schemas.geofence import GeofenceCreate, GeofenceRead
from app.schemas.gps import GpsEvent
from app.services.geofence import GeofenceService
from app.services.geometry import EARTH_RADIUS_METERS, Point
from tests.integration.db_helpers import create_vehicle_record

BASE = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)


def offset(anchor: Point, north: float = 0.0, east: float = 0.0) -> Point:
    """The point ``north``/``east`` meters from ``anchor`` (small distances)."""
    dlat = math.degrees(north / EARTH_RADIUS_METERS)
    dlon = math.degrees(east / (EARTH_RADIUS_METERS * math.cos(math.radians(anchor[0]))))
    return anchor[0] + dlat, anchor[1] + dlon


def make_event(
    vehicle_id: UUID,
    point: Point,
    *,
    seconds: float,
    event_id: UUID | None = None,
    shipment_id: UUID | None = None,
) -> GpsEvent:
    return GpsEvent(
        event_id=event_id or uuid4(),
        vehicle_id=vehicle_id,
        shipment_id=shipment_id,
        latitude=point[0],
        longitude=point[1],
        speed_kmph=30.0,
        recorded_at=BASE + timedelta(seconds=seconds),
    )


@dataclass
class GeoTracker:
    """Creates vehicles and geofences and removes their alerts/geofences afterwards."""

    session_factory: async_sessionmaker[AsyncSession]
    anchor: Point = field(
        default_factory=lambda: (random.uniform(-60.0, -40.0), random.uniform(-170.0, 170.0))
    )
    vehicle_ids: list[UUID] = field(default_factory=list)
    geofence_ids: list[UUID] = field(default_factory=list)
    telemetry_ids: list[UUID] = field(default_factory=list)

    async def vehicle(self) -> UUID:
        vehicle_id = await create_vehicle_record(self.session_factory)
        self.vehicle_ids.append(vehicle_id)
        return vehicle_id

    async def circle(self, radius: float = 500.0, **fields: Any) -> GeofenceRead:
        return await self.geofence(
            shape="circle",
            center_latitude=self.anchor[0],
            center_longitude=self.anchor[1],
            radius_meters=radius,
            **fields,
        )

    async def square(self, half_side: float = 500.0, **fields: Any) -> GeofenceRead:
        corners = [
            offset(self.anchor, half_side, -half_side),
            offset(self.anchor, half_side, half_side),
            offset(self.anchor, -half_side, half_side),
            offset(self.anchor, -half_side, -half_side),
        ]
        return await self.geofence(
            shape="polygon",
            vertices=[{"latitude": lat, "longitude": lon} for lat, lon in corners],
            **fields,
        )

    async def geofence(self, **fields: Any) -> GeofenceRead:
        fields.setdefault("name", f"zone-{uuid4().hex[:8]}")
        async with self.session_factory() as session:
            created = await GeofenceService(session).create(GeofenceCreate.model_validate(fields))
        self.geofence_ids.append(created.id)
        return created

    async def shipment(
        self,
        origin: Point,
        destination: Point,
        *,
        status: ShipmentStatus = ShipmentStatus.IN_TRANSIT,
    ) -> UUID:
        async with self.session_factory() as session:
            shipment = Shipment(
                reference=f"SHP-{uuid4().hex[:12]}",
                origin={"name": "origin", "latitude": origin[0], "longitude": origin[1]},
                destination={
                    "name": "dest",
                    "latitude": destination[0],
                    "longitude": destination[1],
                },
                status=status,
            )
            session.add(shipment)
            await session.commit()
            return shipment.id

    async def telemetry(
        self,
        vehicle_id: UUID,
        point: Point,
        *,
        seconds: float,
        shipment_id: UUID | None = None,
        received_ago: float | None = None,
        event_id: UUID | None = None,
    ) -> UUID:
        """Persist one telemetry row (optionally pretending it arrived ``received_ago`` s ago)."""
        row = GpsTelemetry(
            event_id=event_id or uuid4(),
            vehicle_id=vehicle_id,
            shipment_id=shipment_id,
            latitude=point[0],
            longitude=point[1],
            speed_kmh=30.0,
            recorded_at=BASE + timedelta(seconds=seconds),
            schema_version="1.0",
        )
        if received_ago is not None:
            row.received_at = datetime.now(UTC) - timedelta(seconds=received_ago)
        async with self.session_factory() as session:
            session.add(row)
            await session.commit()
        self.telemetry_ids.append(row.event_id)
        return row.event_id

    async def set_received_ago(self, event_id: UUID, seconds: float) -> None:
        async with self.session_factory() as session:
            row = await session.get(GpsTelemetry, event_id)
            assert row is not None
            row.received_at = datetime.now(UTC) - timedelta(seconds=seconds)
            await session.commit()

    async def alerts(self, vehicle_id: UUID, *, geofence_id: UUID | None = None) -> list[Alert]:
        async with self.session_factory() as session:
            statement = select(Alert).where(Alert.vehicle_id == vehicle_id)
            if geofence_id is not None:
                statement = statement.where(Alert.geofence_id == geofence_id)
            rows = await session.execute(statement.order_by(Alert.occurred_at, Alert.created_at))
            return list(rows.scalars())

    async def state(self, geofence_id: UUID, vehicle_id: UUID) -> GeofenceVehicleState | None:
        async with self.session_factory() as session:
            return await session.get(GeofenceVehicleState, (geofence_id, vehicle_id))

    async def cleanup(self) -> None:
        async with self.session_factory() as session:
            if self.vehicle_ids:
                alert_ids = select(Alert.id).where(Alert.vehicle_id.in_(self.vehicle_ids))
                await session.execute(
                    delete(AlertTransition).where(AlertTransition.alert_id.in_(alert_ids))
                )
                await session.execute(delete(Alert).where(Alert.vehicle_id.in_(self.vehicle_ids)))
                await session.execute(
                    delete(IntelligenceEvent).where(
                        IntelligenceEvent.vehicle_id.in_(self.vehicle_ids)
                    )
                )
            if self.telemetry_ids:
                await session.execute(
                    delete(GpsTelemetry).where(GpsTelemetry.event_id.in_(self.telemetry_ids))
                )
            if self.geofence_ids:
                await session.execute(delete(Geofence).where(Geofence.id.in_(self.geofence_ids)))
            await session.commit()
