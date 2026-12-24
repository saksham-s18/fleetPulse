"""When a shipment or vehicle changed its status.

The row itself only knows its current status, which says nothing about last
month. Analytics reads this history instead: when a shipment was cancelled or
dispatched, how long a vehicle was in service.

A session hook writes it, in the transaction of the change, so every present
and future writer is covered. Creation is not a change (``created_at`` dates
it). Changes made before this table existed were taken over from the audit log
as far as it reaches; those rows have ``backfilled`` set, and their
``from_status`` is empty when the log does not tell it.
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from typing import Any

from sqlalchemy import (
    Boolean,
    CheckConstraint,
    DateTime,
    ForeignKeyConstraint,
    Index,
    String,
    event,
    text,
)
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import Mapped, Session, UOWTransaction, mapped_column
from sqlalchemy.orm.attributes import get_history

from app.infrastructure.database import Base
from app.models.enums import ShipmentStatus
from app.models.shipment import Shipment
from app.models.tenant import TenantScoped
from app.models.vehicle import Vehicle


class StatusChange(TenantScoped, Base):
    __tablename__ = "status_changes"
    __table_args__ = (
        CheckConstraint("(vehicle_id IS NULL) <> (shipment_id IS NULL)", name="one_subject"),
        ForeignKeyConstraint(
            ["organization_id", "vehicle_id"],
            ["vehicles.organization_id", "vehicles.id"],
            name="fk_status_changes_org_vehicle",
            ondelete="CASCADE",
        ),
        ForeignKeyConstraint(
            ["organization_id", "shipment_id"],
            ["shipments.organization_id", "shipments.id"],
            name="fk_status_changes_org_shipment",
            ondelete="CASCADE",
        ),
        Index("ix_status_changes_org_changed_at", "organization_id", "changed_at"),
        Index(
            "ix_status_changes_vehicle",
            "vehicle_id",
            "changed_at",
            postgresql_where=text("vehicle_id IS NOT NULL"),
        ),
        Index(
            "ix_status_changes_shipment",
            "shipment_id",
            "changed_at",
            postgresql_where=text("shipment_id IS NOT NULL"),
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    vehicle_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), nullable=True)
    shipment_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), nullable=True)
    from_status: Mapped[str | None] = mapped_column(String(32), nullable=True)
    to_status: Mapped[str] = mapped_column(String(32), nullable=False)
    changed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    #: Taken over from the audit log by the migration, not recorded live.
    backfilled: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default=text("false")
    )


@event.listens_for(Session, "before_flush")
def _record_status_changes(session: Session, _context: UOWTransaction, _instances: Any) -> None:
    for row in list(session.dirty):
        if not isinstance(row, Shipment | Vehicle):
            continue
        change = get_history(row, "status")
        if not change.added or change.added == change.deleted:
            continue
        changed_at = datetime.now(UTC)
        if isinstance(row, Shipment) and row.status is ShipmentStatus.DELIVERED:
            changed_at = row.delivered_at or changed_at
        session.add(
            StatusChange(
                organization_id=row.organization_id,
                vehicle_id=row.id if isinstance(row, Vehicle) else None,
                shipment_id=row.id if isinstance(row, Shipment) else None,
                from_status=change.deleted[0].value if change.deleted else None,
                to_status=change.added[0].value,
                changed_at=changed_at,
            )
        )
