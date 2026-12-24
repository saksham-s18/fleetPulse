"""Read side of shipment and vehicle intelligence (API queries only)."""

from __future__ import annotations

from collections.abc import Collection
from datetime import datetime
from uuid import UUID

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql.elements import ColumnElement

from app.core.exceptions import NotFoundError
from app.models.enums import DelayStatus, EtaBasis, EtaConfidence, MovementState, TripStatus
from app.models.intelligence import (
    IntelligenceEvent,
    ShipmentIntelligence,
    VehicleMovement,
    VehicleStop,
    VehicleTrip,
)
from app.models.shipment import Shipment
from app.models.vehicle import Vehicle
from app.models.vehicle_assignment import VehicleAssignment
from app.schemas.common import Page
from app.schemas.intelligence import (
    Coordinates,
    DelayRead,
    EtaRead,
    IntelligenceEventRead,
    RouteProgressRead,
    ShipmentIntelligenceRead,
    StopRead,
    TripDetailRead,
    TripRead,
    VehicleIntelligenceRead,
)
from app.services.intelligence.engine import snapshot_from_json
from app.services.pagination import build_page


def _position(latitude: float | None, longitude: float | None) -> Coordinates | None:
    if latitude is None or longitude is None:
        return None
    return Coordinates(latitude=latitude, longitude=longitude)


class IntelligenceQueryService:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    # -- shipments ----------------------------------------------------------
    async def shipment(self, shipment_id: UUID) -> ShipmentIntelligenceRead:
        shipment = await self._session.get(Shipment, shipment_id)
        if shipment is None:
            raise NotFoundError("Shipment not found.")
        row = await self._session.get(ShipmentIntelligence, shipment_id)
        if row is None:
            # Not evaluated yet (no GPS, not swept): everything is unknown.
            return ShipmentIntelligenceRead(
                shipment_id=shipment_id,
                vehicle_id=None,
                earliest_delivery_at=shipment.earliest_delivery_at,
                expected_delivery_at=shipment.expected_delivery_at,
                latest_delivery_at=shipment.latest_delivery_at,
                delivered_at=shipment.delivered_at,
                last_position=None,
                last_recorded_at=None,
                route=RouteProgressRead(
                    route_kind=None,
                    route_revision_id=None,
                    along_m=None,
                    remaining_m=None,
                    progress=None,
                    off_route_m=None,
                ),
                eta=EtaRead(
                    eta=None,
                    confidence=EtaConfidence.UNKNOWN,
                    basis=EtaBasis.NONE,
                    computed_at=None,
                    explanation={},
                ),
                delay=DelayRead(
                    status=DelayStatus.UNKNOWN,
                    deadline=shipment.latest_delivery_at or shipment.expected_delivery_at,
                    delay_seconds=None,
                    evaluated_at=None,
                    explanation={},
                ),
                updated_at=None,
            )
        return ShipmentIntelligenceRead(
            shipment_id=shipment_id,
            vehicle_id=row.vehicle_id,
            earliest_delivery_at=shipment.earliest_delivery_at,
            expected_delivery_at=shipment.expected_delivery_at,
            latest_delivery_at=shipment.latest_delivery_at,
            delivered_at=shipment.delivered_at,
            last_position=_position(row.latitude, row.longitude),
            last_recorded_at=row.last_recorded_at,
            route=RouteProgressRead(
                route_kind=row.route_kind,
                route_revision_id=row.route_revision_id,
                along_m=row.along_m,
                remaining_m=row.remaining_m,
                progress=row.progress,
                off_route_m=row.off_route_m,
            ),
            eta=EtaRead(
                eta=row.eta_at,
                confidence=row.eta_confidence,
                basis=row.eta_basis,
                computed_at=row.eta_computed_at,
                explanation=row.eta_explanation,
            ),
            delay=DelayRead(
                status=row.delay_status,
                deadline=row.deadline_at,
                delay_seconds=row.delay_seconds,
                evaluated_at=row.delay_evaluated_at,
                explanation=row.delay_explanation,
            ),
            updated_at=row.updated_at,
        )

    async def events(
        self,
        *,
        shipment_id: UUID | None = None,
        vehicle_id: UUID | None = None,
        event_type: str | None = None,
        since: datetime | None = None,
        hidden: Collection[str] = (),
        page: int,
        page_size: int,
    ) -> Page[IntelligenceEventRead]:
        """``hidden`` event types are neither listed nor counted."""
        if shipment_id is not None and await self._session.get(Shipment, shipment_id) is None:
            raise NotFoundError("Shipment not found.")
        if vehicle_id is not None and await self._session.get(Vehicle, vehicle_id) is None:
            raise NotFoundError("Vehicle not found.")
        conditions: list[ColumnElement[bool]] = []
        if shipment_id is not None:
            conditions.append(IntelligenceEvent.shipment_id == shipment_id)
        if vehicle_id is not None:
            conditions.append(IntelligenceEvent.vehicle_id == vehicle_id)
        if event_type is not None:
            conditions.append(IntelligenceEvent.event_type == event_type)
        if since is not None:
            conditions.append(IntelligenceEvent.occurred_at >= since)
        if hidden:
            conditions.append(IntelligenceEvent.event_type.not_in(sorted(hidden)))
        total = (
            await self._session.execute(
                select(func.count()).select_from(IntelligenceEvent).where(*conditions)
            )
        ).scalar_one()
        rows = (
            await self._session.execute(
                select(IntelligenceEvent)
                .where(*conditions)
                .order_by(IntelligenceEvent.occurred_at.desc(), IntelligenceEvent.id)
                .offset((page - 1) * page_size)
                .limit(page_size)
            )
        ).scalars()
        items = [IntelligenceEventRead.model_validate(row) for row in rows]
        return build_page(items, total, page, page_size)

    # -- vehicles -----------------------------------------------------------
    async def vehicle(self, vehicle_id: UUID) -> VehicleIntelligenceRead:
        await self._require_vehicle(vehicle_id)
        movement = await self._session.get(VehicleMovement, vehicle_id)
        shipment_id = (
            await self._session.execute(
                select(VehicleAssignment.shipment_id).where(
                    VehicleAssignment.vehicle_id == vehicle_id,
                    VehicleAssignment.ended_at.is_(None),
                )
            )
        ).scalar_one_or_none()
        if movement is None:
            return VehicleIntelligenceRead(
                vehicle_id=vehicle_id,
                state=MovementState.UNKNOWN,
                state_since=None,
                last_recorded_at=None,
                last_position=None,
                speed_kmph=None,
                current_trip=None,
                current_stop=None,
                shipment_id=shipment_id,
            )
        snapshot = snapshot_from_json(movement.snapshot)
        trip = (
            None
            if movement.current_trip_id is None
            else await self._session.get(VehicleTrip, movement.current_trip_id)
        )
        stop = (
            None
            if movement.current_stop_id is None
            else await self._session.get(VehicleStop, movement.current_stop_id)
        )
        trip_read = (
            None if trip is None else self._trip(trip, live_distance=snapshot.trip_distance_m)
        )
        return VehicleIntelligenceRead(
            vehicle_id=vehicle_id,
            state=movement.state,
            state_since=movement.state_since,
            last_recorded_at=movement.last_recorded_at,
            last_position=_position(movement.latitude, movement.longitude),
            speed_kmph=movement.speed_kmph,
            current_trip=trip_read,
            current_stop=None if stop is None else StopRead.model_validate(stop),
            shipment_id=shipment_id,
        )

    async def trips(
        self,
        vehicle_id: UUID,
        *,
        status: TripStatus | None,
        since: datetime | None,
        page: int,
        page_size: int,
    ) -> Page[TripRead]:
        await self._require_vehicle(vehicle_id)
        conditions: list[ColumnElement[bool]] = [VehicleTrip.vehicle_id == vehicle_id]
        if status is not None:
            conditions.append(VehicleTrip.status == status)
        if since is not None:
            conditions.append(VehicleTrip.started_at >= since)
        total = (
            await self._session.execute(
                select(func.count()).select_from(VehicleTrip).where(*conditions)
            )
        ).scalar_one()
        rows = list(
            (
                await self._session.execute(
                    select(VehicleTrip)
                    .where(*conditions)
                    .order_by(VehicleTrip.started_at.desc(), VehicleTrip.id)
                    .offset((page - 1) * page_size)
                    .limit(page_size)
                )
            ).scalars()
        )
        live = await self._live_distance(vehicle_id)
        items = [
            self._trip(row, live_distance=live if row.status is TripStatus.ACTIVE else None)
            for row in rows
        ]
        return build_page(items, total, page, page_size)

    async def trip(self, trip_id: UUID) -> TripDetailRead:
        # Trips carry no owner: joining the vehicle applies the tenant filter.
        trip = await self._session.scalar(
            select(VehicleTrip)
            .join(Vehicle, Vehicle.id == VehicleTrip.vehicle_id)
            .where(VehicleTrip.id == trip_id)
        )
        if trip is None:
            raise NotFoundError("Trip not found.")
        live = (
            await self._live_distance(trip.vehicle_id) if trip.status is TripStatus.ACTIVE else None
        )
        stops = (
            await self._session.execute(
                select(VehicleStop)
                .where(VehicleStop.trip_id == trip_id)
                .order_by(VehicleStop.started_at)
                .limit(1000)
            )
        ).scalars()
        base = self._trip(trip, live_distance=live)
        return TripDetailRead(
            **base.model_dump(), stops=[StopRead.model_validate(stop) for stop in stops]
        )

    async def stops(
        self,
        vehicle_id: UUID,
        *,
        prolonged: bool | None,
        since: datetime | None,
        page: int,
        page_size: int,
    ) -> Page[StopRead]:
        await self._require_vehicle(vehicle_id)
        conditions: list[ColumnElement[bool]] = [VehicleStop.vehicle_id == vehicle_id]
        if prolonged is not None:
            conditions.append(VehicleStop.prolonged == prolonged)
        if since is not None:
            conditions.append(VehicleStop.started_at >= since)
        total = (
            await self._session.execute(
                select(func.count()).select_from(VehicleStop).where(*conditions)
            )
        ).scalar_one()
        rows = (
            await self._session.execute(
                select(VehicleStop)
                .where(*conditions)
                .order_by(VehicleStop.started_at.desc(), VehicleStop.id)
                .offset((page - 1) * page_size)
                .limit(page_size)
            )
        ).scalars()
        items = [StopRead.model_validate(row) for row in rows]
        return build_page(items, total, page, page_size)

    # -- helpers ------------------------------------------------------------
    async def _require_vehicle(self, vehicle_id: UUID) -> None:
        if await self._session.get(Vehicle, vehicle_id) is None:
            raise NotFoundError("Vehicle not found.")

    async def _live_distance(self, vehicle_id: UUID) -> float | None:
        movement = await self._session.get(VehicleMovement, vehicle_id)
        if movement is None:
            return None
        return snapshot_from_json(movement.snapshot).trip_distance_m

    @staticmethod
    def _trip(trip: VehicleTrip, *, live_distance: float | None) -> TripRead:
        read = TripRead.model_validate(trip)
        if trip.status is TripStatus.ACTIVE and live_distance is not None:
            read.distance_m = round(live_distance, 1)
        return read
