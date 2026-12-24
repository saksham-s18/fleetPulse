"""Derived shipment and vehicle intelligence, trips, stops and the event log.

Every row here is *derived* from GPS telemetry, shipments, routes and
assignments by :mod:`app.services.intelligence`; none of it is entered by
users. Each state row records the ``(last_recorded_at, last_event_id)`` of the
newest observation it reflects, and the evaluator only ever moves it forward,
so duplicate and out-of-order deliveries are harmless and a replay of the same
events produces the same rows.

``IntelligenceEvent`` is the durable, append-only log of meaningful changes
(ETA changes, delay status changes, trips, stops, deviations). It doubles as a
transactional outbox: events are written in the same transaction as the state
change that caused them, ``dedupe_key`` makes every write idempotent, and
``published_at`` records relay to Kafka.
"""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import Any

from sqlalchemy import (
    Boolean,
    CheckConstraint,
    DateTime,
    Float,
    ForeignKey,
    Index,
    Integer,
    String,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import Mapped, mapped_column

from app.infrastructure.database import Base
from app.models.enum_column import enum_column
from app.models.enums import (
    DelayStatus,
    EtaBasis,
    EtaConfidence,
    MovementState,
    StopStatus,
    TripStatus,
)


class ShipmentIntelligence(Base):
    """Current derived state of one shipment (one row per shipment)."""

    __tablename__ = "shipment_intelligence"
    __table_args__ = (
        CheckConstraint("progress IS NULL OR (progress >= 0 AND progress <= 1)", name="progress"),
        CheckConstraint(
            "latitude IS NULL OR (latitude >= -90 AND latitude <= 90)", name="latitude_range"
        ),
        CheckConstraint(
            "longitude IS NULL OR (longitude >= -180 AND longitude <= 180)",
            name="longitude_range",
        ),
        Index("ix_shipment_intelligence_vehicle_id", "vehicle_id"),
        Index("ix_shipment_intelligence_delay_status", "delay_status"),
    )

    shipment_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("shipments.id", ondelete="CASCADE"), primary_key=True
    )
    vehicle_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("vehicles.id", ondelete="SET NULL"), nullable=True
    )
    route_revision_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("route_revisions.id", ondelete="SET NULL"), nullable=True
    )
    # Latest applied observation.
    last_event_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), nullable=True)
    last_recorded_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    latitude: Mapped[float | None] = mapped_column(Float, nullable=True)
    longitude: Mapped[float | None] = mapped_column(Float, nullable=True)
    # Route progress.
    along_m: Mapped[float | None] = mapped_column(Float, nullable=True)
    remaining_m: Mapped[float | None] = mapped_column(Float, nullable=True)
    progress: Mapped[float | None] = mapped_column(Float, nullable=True)
    off_route_m: Mapped[float | None] = mapped_column(Float, nullable=True)
    route_kind: Mapped[str | None] = mapped_column(String(24), nullable=True)
    # ETA.
    eta_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    eta_computed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    eta_confidence: Mapped[EtaConfidence] = mapped_column(
        enum_column(EtaConfidence, "eta_confidence"),
        nullable=False,
        default=EtaConfidence.UNKNOWN,
        server_default=EtaConfidence.UNKNOWN.value,
    )
    eta_basis: Mapped[EtaBasis] = mapped_column(
        enum_column(EtaBasis, "eta_basis", length=24),
        nullable=False,
        default=EtaBasis.NONE,
        server_default=EtaBasis.NONE.value,
    )
    eta_explanation: Mapped[dict[str, Any]] = mapped_column(
        JSONB, nullable=False, default=dict, server_default=text("'{}'::jsonb")
    )
    #: The ETA consumers were last told about (``shipment.eta.updated``).
    published_eta_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    # Delivery window.
    delay_status: Mapped[DelayStatus] = mapped_column(
        enum_column(DelayStatus, "delay_status", length=24),
        nullable=False,
        default=DelayStatus.UNKNOWN,
        server_default=DelayStatus.UNKNOWN.value,
    )
    delay_seconds: Mapped[float | None] = mapped_column(Float, nullable=True)
    deadline_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    delay_evaluated_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    delay_explanation: Mapped[dict[str, Any]] = mapped_column(
        JSONB, nullable=False, default=dict, server_default=text("'{}'::jsonb")
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now()
    )


class VehicleMovement(Base):
    """Persisted trip/stop state machine of one vehicle (one row per vehicle)."""

    __tablename__ = "vehicle_movement"
    __table_args__ = (Index("ix_vehicle_movement_state", "state"),)

    vehicle_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("vehicles.id", ondelete="CASCADE"), primary_key=True
    )
    state: Mapped[MovementState] = mapped_column(
        enum_column(MovementState, "movement_state"),
        nullable=False,
        default=MovementState.UNKNOWN,
        server_default=MovementState.UNKNOWN.value,
    )
    state_since: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_event_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), nullable=True)
    last_recorded_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    latitude: Mapped[float | None] = mapped_column(Float, nullable=True)
    longitude: Mapped[float | None] = mapped_column(Float, nullable=True)
    speed_kmph: Mapped[float | None] = mapped_column(Float, nullable=True)
    current_trip_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("vehicle_trips.id", ondelete="SET NULL"), nullable=True
    )
    current_stop_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("vehicle_stops.id", ondelete="SET NULL"), nullable=True
    )
    #: The full state-machine snapshot (rest/movement candidates, smoothing).
    snapshot: Mapped[dict[str, Any]] = mapped_column(
        JSONB, nullable=False, default=dict, server_default=text("'{}'::jsonb")
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now()
    )


class VehicleTrip(Base):
    __tablename__ = "vehicle_trips"
    __table_args__ = (
        CheckConstraint(
            "(status = 'active' AND ended_at IS NULL) OR "
            "(status = 'completed' AND ended_at IS NOT NULL AND ended_at >= started_at)",
            name="status_times",
        ),
        CheckConstraint("distance_m >= 0", name="distance_non_negative"),
        Index("ix_vehicle_trips_vehicle_id_started_at", "vehicle_id", "started_at"),
        Index("ix_vehicle_trips_shipment_id", "shipment_id"),
        Index(
            "uq_vehicle_trips_active_vehicle",
            "vehicle_id",
            unique=True,
            postgresql_where=text("status = 'active'"),
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    vehicle_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("vehicles.id", ondelete="RESTRICT"), nullable=False
    )
    shipment_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("shipments.id", ondelete="SET NULL"), nullable=True
    )
    status: Mapped[TripStatus] = mapped_column(
        enum_column(TripStatus, "trip_status"), nullable=False, default=TripStatus.ACTIVE
    )
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    start_latitude: Mapped[float] = mapped_column(Float, nullable=False)
    start_longitude: Mapped[float] = mapped_column(Float, nullable=False)
    ended_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    end_latitude: Mapped[float | None] = mapped_column(Float, nullable=True)
    end_longitude: Mapped[float | None] = mapped_column(Float, nullable=True)
    end_reason: Mapped[str | None] = mapped_column(String(24), nullable=True)
    distance_m: Mapped[float] = mapped_column(Float, nullable=False, default=0.0)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now()
    )


class VehicleStop(Base):
    __tablename__ = "vehicle_stops"
    __table_args__ = (
        CheckConstraint(
            "(status = 'active' AND ended_at IS NULL) OR "
            "(status = 'completed' AND ended_at IS NOT NULL AND ended_at >= started_at)",
            name="status_times",
        ),
        Index("ix_vehicle_stops_vehicle_id_started_at", "vehicle_id", "started_at"),
        Index("ix_vehicle_stops_trip_id", "trip_id"),
        Index(
            "uq_vehicle_stops_active_vehicle",
            "vehicle_id",
            unique=True,
            postgresql_where=text("status = 'active'"),
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    vehicle_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("vehicles.id", ondelete="RESTRICT"), nullable=False
    )
    trip_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("vehicle_trips.id", ondelete="SET NULL"), nullable=True
    )
    shipment_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("shipments.id", ondelete="SET NULL"), nullable=True
    )
    status: Mapped[StopStatus] = mapped_column(
        enum_column(StopStatus, "stop_status"), nullable=False, default=StopStatus.ACTIVE
    )
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    ended_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    latitude: Mapped[float] = mapped_column(Float, nullable=False)
    longitude: Mapped[float] = mapped_column(Float, nullable=False)
    prolonged: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default=text("false")
    )
    prolonged_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    #: The start was back-dated over a telemetry gap (see the movement rules).
    gap_inferred: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default=text("false")
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now()
    )


class IntelligenceEvent(Base):
    """One meaningful intelligence change (append-only; also the Kafka outbox)."""

    __tablename__ = "intelligence_events"
    __table_args__ = (
        Index("ix_intelligence_events_vehicle_id_occurred_at", "vehicle_id", "occurred_at"),
        Index("ix_intelligence_events_shipment_id_occurred_at", "shipment_id", "occurred_at"),
        Index("ix_intelligence_events_event_type_occurred_at", "event_type", "occurred_at"),
        Index(
            "ix_intelligence_events_unpublished",
            "created_at",
            postgresql_where=text("published_at IS NULL"),
        ),
        # The notification worker's queue; failed events go to the back of it.
        Index(
            "ix_intelligence_events_notification_queue",
            "notification_attempts",
            "created_at",
            postgresql_where=text("notification_pending"),
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    event_type: Mapped[str] = mapped_column(String(40), nullable=False)
    schema_version: Mapped[str] = mapped_column(String(8), nullable=False)
    dedupe_key: Mapped[str] = mapped_column(String(200), nullable=False, unique=True)
    vehicle_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("vehicles.id", ondelete="SET NULL"), nullable=True
    )
    shipment_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("shipments.id", ondelete="SET NULL"), nullable=True
    )
    occurred_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    #: The triggering GPS ``event_id`` or the sweep / request that caused it.
    correlation_id: Mapped[str | None] = mapped_column(String(100), nullable=True)
    payload: Mapped[dict[str, Any]] = mapped_column(
        JSONB, nullable=False, default=dict, server_default=text("'{}'::jsonb")
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    published_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    publish_attempts: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default=text("0")
    )
    #: Owner, copied from the vehicle, shipment or driver row when the event is
    #: written. ``NULL`` on rows written before notifications existed.
    organization_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("organizations.id", ondelete="RESTRICT"), nullable=True
    )
    #: Waiting for the notification worker. Cleared in the transaction that
    #: creates the notifications. An event that used up its attempts stays
    #: pending, so nothing is lost silently: see the worker's --requeue-failed.
    notification_pending: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default=text("false")
    )
    #: Failed attempts to turn the event into notifications.
    notification_attempts: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default=text("0")
    )
