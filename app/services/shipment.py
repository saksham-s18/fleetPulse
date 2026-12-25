"""Shipment business logic and status transitions."""

from datetime import UTC, datetime
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy.ext.asyncio import AsyncSession

from app.core.context import get_correlation_id
from app.core.exceptions import BadRequestError, ConflictError, NotFoundError
from app.models.enums import ShipmentStatus
from app.models.shipment import Shipment
from app.repositories.shipment import ShipmentRepository
from app.schemas.common import Location, Page
from app.schemas.shipment import (
    ShipmentCreate,
    ShipmentRead,
    ShipmentUpdate,
    validate_delivery_window,
)
from app.services.audit import AuditAction, AuditService
from app.services.intelligence.engine import delivery_window
from app.services.intelligence.events import EventType, ShipmentDelivered, record_event
from app.services.intelligence.lifecycle import close_shipment_intelligence
from app.services.pagination import build_page
from app.services.shipment_transitions import validate_transition
from app.services.transactions import commit_session


class ShipmentService:
    """Create, query and update shipments."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session
        self._shipments = ShipmentRepository(session)
        self._audit = AuditService(session)

    async def create(self, data: ShipmentCreate) -> ShipmentRead:
        await self._ensure_reference_available(data.reference)
        shipment = Shipment(
            id=uuid4(),
            reference=data.reference,
            origin=_location_dict(data.origin),
            destination=_location_dict(data.destination),
            status=ShipmentStatus.CREATED,
            expected_delivery_at=data.expected_delivery_at,
            earliest_delivery_at=data.earliest_delivery_at,
            latest_delivery_at=data.latest_delivery_at,
        )
        self._shipments.add(shipment)
        self._audit.record(
            AuditAction.SHIPMENT_CREATE,
            resource_type="shipment",
            resource_id=shipment.id,
            details={"reference": shipment.reference},
        )
        await commit_session(self._session)
        await self._session.refresh(shipment)
        return ShipmentRead.model_validate(shipment)

    async def list(
        self,
        *,
        page: int,
        page_size: int,
        status: ShipmentStatus | None = None,
        search: str | None = None,
    ) -> Page[ShipmentRead]:
        offset = (page - 1) * page_size
        shipments, total = await self._shipments.list(
            status=status,
            search=search,
            offset=offset,
            limit=page_size,
        )
        items = [ShipmentRead.model_validate(shipment) for shipment in shipments]
        return build_page(items, total, page, page_size)

    async def get(self, shipment_id: UUID) -> ShipmentRead:
        shipment = await self._get_entity(shipment_id)
        return ShipmentRead.model_validate(shipment)

    async def update(self, shipment_id: UUID, data: ShipmentUpdate) -> ShipmentRead:
        shipment = await self._get_entity(shipment_id)
        changes: dict[str, Any] = data.model_dump(exclude_unset=True)
        if not changes:
            raise BadRequestError("No fields were provided for update.")

        for field in ("reference", "origin", "destination"):
            if field in changes and changes[field] is None:
                raise BadRequestError(f"'{field}' cannot be null.")

        if "reference" in changes:
            await self._ensure_reference_available(str(changes["reference"]), shipment=shipment)
        if "origin" in changes and data.origin is not None:
            changes["origin"] = _location_dict(data.origin)
        if "destination" in changes and data.destination is not None:
            changes["destination"] = _location_dict(data.destination)

        window = {
            name: changes.get(name, getattr(shipment, name))
            for name in ("earliest_delivery_at", "expected_delivery_at", "latest_delivery_at")
        }
        try:
            validate_delivery_window(
                window["earliest_delivery_at"],
                window["expected_delivery_at"],
                window["latest_delivery_at"],
            )
        except ValueError as exc:
            raise BadRequestError(str(exc)) from exc

        for field, value in changes.items():
            setattr(shipment, field, value)

        self._audit.record(
            AuditAction.SHIPMENT_UPDATE,
            resource_type="shipment",
            resource_id=shipment.id,
            details={"fields": sorted(changes)},
        )
        await commit_session(self._session)
        await self._session.refresh(shipment)
        return ShipmentRead.model_validate(shipment)

    async def update_status(
        self,
        shipment_id: UUID,
        status: ShipmentStatus,
    ) -> ShipmentRead:
        shipment = await self._shipments.get_for_update(shipment_id)
        if shipment is None:
            raise NotFoundError("Shipment not found.")

        validate_transition(shipment.status, status)
        shipment.status = status
        if status is ShipmentStatus.DELIVERED:
            shipment.delivered_at = datetime.now(UTC)
        if status in (ShipmentStatus.DELIVERED, ShipmentStatus.CANCELLED):
            # Same transaction: the delay status and alerts close with the shipment.
            await close_shipment_intelligence(
                self._session,
                shipment,
                now=datetime.now(UTC),
                correlation_id=f"shipment-status:{shipment.id}:{status.value}",
            )
        if shipment.delivered_at is not None and status is ShipmentStatus.DELIVERED:
            await record_event(
                self._session,
                event_type=EventType.SHIPMENT_DELIVERED,
                dedupe_key=f"delivered:{shipment.id}",
                occurred_at=shipment.delivered_at,
                payload=ShipmentDelivered(
                    delivered_at=shipment.delivered_at, deadline=delivery_window(shipment).deadline
                ),
                vehicle_id=None,
                shipment_id=shipment.id,
                correlation_id=get_correlation_id(),
            )
        self._audit.record(
            AuditAction.SHIPMENT_STATUS,
            resource_type="shipment",
            resource_id=shipment.id,
            details={"status": status.value},
        )
        await commit_session(self._session)
        await self._session.refresh(shipment)
        return ShipmentRead.model_validate(shipment)

    async def _get_entity(self, shipment_id: UUID) -> Shipment:
        shipment = await self._shipments.get(shipment_id)
        if shipment is None:
            raise NotFoundError("Shipment not found.")
        return shipment

    async def _ensure_reference_available(
        self,
        reference: str,
        *,
        shipment: Shipment | None = None,
    ) -> None:
        existing = await self._shipments.get_by_reference(reference)
        if existing is not None and (shipment is None or existing.id != shipment.id):
            raise ConflictError("A shipment with this reference already exists.")


def _location_dict(location: Location) -> dict[str, Any]:
    return location.model_dump()
