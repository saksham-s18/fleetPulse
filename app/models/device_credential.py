"""Per-device credentials bound to one vehicle.

Only the SHA-256 digest of a credential's secret is stored; the public
``key_id`` identifies it. A credential is usable while it is neither revoked
nor expired. Rotation issues a successor (``replaced_by_id``) and shortens the
predecessor's ``expires_at`` to the chosen grace period, so both lifecycle
paths end in the same two states: revoked (immediately unusable, with a
reason) or expired (unusable from ``expires_at`` on).
"""

from __future__ import annotations

import uuid
from datetime import datetime

from sqlalchemy import (
    CheckConstraint,
    DateTime,
    ForeignKey,
    ForeignKeyConstraint,
    Index,
    String,
    func,
)
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import Mapped, mapped_column

from app.infrastructure.database import Base
from app.models.tenant import TenantScoped


class DeviceCredential(TenantScoped, Base):
    __tablename__ = "device_credentials"
    __table_args__ = (
        ForeignKeyConstraint(
            ["organization_id", "vehicle_id"],
            ["vehicles.organization_id", "vehicles.id"],
            name="fk_device_credentials_org_vehicle",
            ondelete="CASCADE",
        ),
        ForeignKeyConstraint(
            ["organization_id", "device_id"],
            ["devices.organization_id", "devices.id"],
            name="fk_device_credentials_org_device",
            ondelete="RESTRICT",
        ),
        Index("ix_device_credentials_device_id", "device_id"),
        Index("ix_device_credentials_vehicle_id", "vehicle_id"),
        CheckConstraint("expires_at > created_at", name="expiry_after_creation"),
        CheckConstraint("char_length(secret_hash) = 64", name="secret_hash_is_sha256"),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    vehicle_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("vehicles.id", ondelete="CASCADE"), nullable=False
    )
    #: The registered device it was issued to; ``NULL`` when issued for a
    #: vehicle without a registered device (and for all older credentials).
    device_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), nullable=True)
    key_id: Mapped[str] = mapped_column(String(16), nullable=False, unique=True)
    secret_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    label: Mapped[str | None] = mapped_column(String(100), nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    created_by_user_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="SET NULL"), nullable=True
    )
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    last_used_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    revoked_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    revoked_by_user_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="SET NULL"), nullable=True
    )
    revocation_reason: Mapped[str | None] = mapped_column(String(200), nullable=True)
    #: The credential issued by rotating this one.
    replaced_by_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("device_credentials.id", ondelete="SET NULL"),
        nullable=True,
    )

    def is_usable(self, now: datetime) -> bool:
        return self.revoked_at is None and self.expires_at > now
