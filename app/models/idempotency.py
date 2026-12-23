"""Persistent idempotency keys for retried create requests.

A client that cannot tell whether a create request succeeded (timeout, lost
response) resends it with the same ``Idempotency-Key`` header. The key is
recorded in the same transaction as the resource it created, so the record
exists exactly when the resource does. Keys are scoped to the caller (its
actor label) and the operation, so one caller's key never matches another's.

Only a reference to the outcome is stored (resource type, id and status), never
the response body: a replay re-reads the resource, and token-issuing
operations never have their secret persisted.
"""

from __future__ import annotations

import uuid
from datetime import datetime

from sqlalchemy import CheckConstraint, DateTime, Index, SmallInteger, String, func
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import Mapped, mapped_column

from app.infrastructure.database import Base


class IdempotencyKey(Base):
    __tablename__ = "idempotency_keys"
    __table_args__ = (
        Index("ix_idempotency_keys_expires_at", "expires_at"),
        CheckConstraint("char_length(request_hash) = 64", name="request_hash_is_sha256"),
        CheckConstraint("expires_at > created_at", name="expiry_after_creation"),
    )

    scope: Mapped[str] = mapped_column(String(200), primary_key=True)
    key: Mapped[str] = mapped_column(String(200), primary_key=True)
    request_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    resource_type: Mapped[str] = mapped_column(String(50), nullable=False)
    resource_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)
    status_code: Mapped[int] = mapped_column(SmallInteger, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
