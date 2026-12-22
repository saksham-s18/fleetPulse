"""shipment intelligence: routes, delivery windows, trips, stops, events

Revision ID: d2e8b4f61a93
Revises: c3f7a9e2d415
Create Date: 2026-12-20 10:00:00.000000

Additive only:

* new, empty tables ``routes``, ``route_revisions``,
  ``shipment_route_assignments``, ``shipment_intelligence``,
  ``vehicle_trips``, ``vehicle_stops``, ``vehicle_movement`` and
  ``intelligence_events``;
* three nullable columns on ``shipments`` (``earliest_delivery_at``,
  ``latest_delivery_at``, ``delivered_at``) - a catalogue-only change in
  PostgreSQL 11+, no table rewrite - plus a CHECK on the window order, added
  ``NOT VALID`` and validated separately so the brief ``ACCESS EXCLUSIVE``
  lock is not held while existing rows are scanned;
* two new alert types (``SHIPMENT_DELAY``, ``PROLONGED_STOP``): the alert type
  CHECK is replaced the same way (``NOT VALID`` then ``VALIDATE``), and two
  partial unique indexes keep at most one unresolved alert of each per
  shipment / vehicle.

``delivered_at`` is back-filled for shipments that are already delivered,
from ``updated_at`` (the best available evidence; documented as approximate).

Downgrade removes everything this revision added. It refuses - without
deleting anything - while alerts of the new types exist, because the old
CHECK constraint cannot hold them; resolve-and-archive or delete those alerts
deliberately first. Derived intelligence (trips, stops, events, route plans)
is dropped by a downgrade; re-upgrading starts it empty again.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "d2e8b4f61a93"
down_revision: str | Sequence[str] | None = "c3f7a9e2d415"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

OLD_ALERT_TYPES = ("GEOFENCE_ENTER", "GEOFENCE_EXIT", "VEHICLE_INACTIVE", "ROUTE_DEVIATION")
NEW_ALERT_TYPES = ("SHIPMENT_DELAY", "PROLONGED_STOP")


def _in_list(values: Sequence[str]) -> str:
    return ", ".join(f"'{value}'" for value in values)


def _timestamps() -> list[sa.Column]:
    return [
        sa.Column(
            "created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        sa.Column(
            "updated_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
    ]


def _check_enum(name: str, values: Sequence[str], length: int = 16) -> sa.Enum:
    return sa.Enum(*values, name=name, native_enum=False, create_constraint=True, length=length)


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")

    # -- routes -----------------------------------------------------------
    op.create_table(
        "routes",
        sa.Column("id", sa.UUID(), nullable=False),
        sa.Column("name", sa.String(length=120), nullable=False),
        sa.Column("description", sa.String(length=500), nullable=True),
        sa.Column("is_active", sa.Boolean(), server_default=sa.text("true"), nullable=False),
        sa.Column("current_revision", sa.Integer(), nullable=False),
        sa.Column("created_by_user_id", sa.UUID(), nullable=True),
        *_timestamps(),
        sa.CheckConstraint(
            "current_revision >= 1", name=op.f("ck_routes_current_revision_positive")
        ),
        sa.ForeignKeyConstraint(
            ["created_by_user_id"],
            ["users.id"],
            name=op.f("fk_routes_created_by_user_id_users"),
            ondelete="SET NULL",
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_routes")),
    )
    op.create_index(
        "ix_routes_is_active_created_at", "routes", ["is_active", "created_at"], unique=False
    )

    op.create_table(
        "route_revisions",
        sa.Column("id", sa.UUID(), nullable=False),
        sa.Column("route_id", sa.UUID(), nullable=False),
        sa.Column("revision", sa.Integer(), nullable=False),
        sa.Column("stops", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("geometry", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.Column("distance_m", sa.Float(), nullable=False),
        sa.Column("duration_s", sa.Integer(), nullable=False),
        sa.Column("provider", sa.String(length=32), nullable=False),
        sa.Column("created_by_user_id", sa.UUID(), nullable=True),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        sa.CheckConstraint("revision >= 1", name=op.f("ck_route_revisions_revision_positive")),
        sa.CheckConstraint("distance_m > 0", name=op.f("ck_route_revisions_distance_positive")),
        sa.CheckConstraint("duration_s > 0", name=op.f("ck_route_revisions_duration_positive")),
        sa.CheckConstraint(
            "jsonb_typeof(stops) = 'array'", name=op.f("ck_route_revisions_stops_is_array")
        ),
        sa.CheckConstraint(
            "geometry IS NULL OR jsonb_typeof(geometry) = 'array'",
            name=op.f("ck_route_revisions_geometry_is_array"),
        ),
        sa.ForeignKeyConstraint(
            ["route_id"],
            ["routes.id"],
            name=op.f("fk_route_revisions_route_id_routes"),
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["created_by_user_id"],
            ["users.id"],
            name=op.f("fk_route_revisions_created_by_user_id_users"),
            ondelete="SET NULL",
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_route_revisions")),
        sa.UniqueConstraint("route_id", "revision", name="uq_route_revisions_route_id_revision"),
    )

    op.create_table(
        "shipment_route_assignments",
        sa.Column("id", sa.UUID(), nullable=False),
        sa.Column("shipment_id", sa.UUID(), nullable=False),
        sa.Column("route_revision_id", sa.UUID(), nullable=False),
        sa.Column("assigned_by_user_id", sa.UUID(), nullable=True),
        sa.Column(
            "assigned_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        sa.Column("ended_at", sa.DateTime(timezone=True), nullable=True),
        sa.CheckConstraint(
            "ended_at IS NULL OR ended_at >= assigned_at",
            name=op.f("ck_shipment_route_assignments_assignment_time_range"),
        ),
        sa.ForeignKeyConstraint(
            ["shipment_id"],
            ["shipments.id"],
            name=op.f("fk_shipment_route_assignments_shipment_id_shipments"),
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["route_revision_id"],
            ["route_revisions.id"],
            name=op.f("fk_shipment_route_assignments_route_revision_id_route_revisions"),
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["assigned_by_user_id"],
            ["users.id"],
            name=op.f("fk_shipment_route_assignments_assigned_by_user_id_users"),
            ondelete="SET NULL",
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_shipment_route_assignments")),
    )
    op.create_index(
        "ix_shipment_route_assignments_shipment_id",
        "shipment_route_assignments",
        ["shipment_id", "assigned_at"],
        unique=False,
    )
    op.create_index(
        "ix_shipment_route_assignments_route_revision_id",
        "shipment_route_assignments",
        ["route_revision_id"],
        unique=False,
    )
    op.create_index(
        "uq_shipment_route_assignments_active_shipment",
        "shipment_route_assignments",
        ["shipment_id"],
        unique=True,
        postgresql_where=sa.text("ended_at IS NULL"),
    )

    # -- shipments: delivery window ----------------------------------------
    op.add_column(
        "shipments", sa.Column("earliest_delivery_at", sa.DateTime(timezone=True), nullable=True)
    )
    op.add_column(
        "shipments", sa.Column("latest_delivery_at", sa.DateTime(timezone=True), nullable=True)
    )
    op.add_column("shipments", sa.Column("delivered_at", sa.DateTime(timezone=True), nullable=True))
    op.execute(
        "ALTER TABLE shipments ADD CONSTRAINT ck_shipments_delivery_window_order CHECK ("
        "earliest_delivery_at IS NULL OR latest_delivery_at IS NULL "
        "OR earliest_delivery_at <= latest_delivery_at) NOT VALID"
    )
    op.execute("ALTER TABLE shipments VALIDATE CONSTRAINT ck_shipments_delivery_window_order")
    op.execute(
        "UPDATE shipments SET delivered_at = updated_at "
        "WHERE status = 'delivered' AND delivered_at IS NULL"
    )

    # -- derived intelligence ---------------------------------------------
    op.create_table(
        "shipment_intelligence",
        sa.Column("shipment_id", sa.UUID(), nullable=False),
        sa.Column("vehicle_id", sa.UUID(), nullable=True),
        sa.Column("route_revision_id", sa.UUID(), nullable=True),
        sa.Column("last_event_id", sa.UUID(), nullable=True),
        sa.Column("last_recorded_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("latitude", sa.Float(), nullable=True),
        sa.Column("longitude", sa.Float(), nullable=True),
        sa.Column("along_m", sa.Float(), nullable=True),
        sa.Column("remaining_m", sa.Float(), nullable=True),
        sa.Column("progress", sa.Float(), nullable=True),
        sa.Column("off_route_m", sa.Float(), nullable=True),
        sa.Column("route_kind", sa.String(length=24), nullable=True),
        sa.Column("eta_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("eta_computed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "eta_confidence",
            _check_enum("eta_confidence", ("high", "medium", "low", "unknown")),
            server_default="unknown",
            nullable=False,
        ),
        sa.Column(
            "eta_basis",
            _check_enum(
                "eta_basis",
                (
                    "arrived",
                    "blended",
                    "observed_speed",
                    "planned_speed",
                    "default_speed",
                    "planned_schedule",
                    "none",
                ),
                length=24,
            ),
            server_default="none",
            nullable=False,
        ),
        sa.Column(
            "eta_explanation",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'{}'::jsonb"),
            nullable=False,
        ),
        sa.Column("published_eta_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "delay_status",
            _check_enum(
                "delay_status",
                ("on_time", "at_risk", "delayed", "severely_delayed", "delivered", "unknown"),
                length=24,
            ),
            server_default="unknown",
            nullable=False,
        ),
        sa.Column("delay_seconds", sa.Float(), nullable=True),
        sa.Column("deadline_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("delay_evaluated_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "delay_explanation",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'{}'::jsonb"),
            nullable=False,
        ),
        *_timestamps(),
        sa.CheckConstraint(
            "progress IS NULL OR (progress >= 0 AND progress <= 1)",
            name=op.f("ck_shipment_intelligence_progress"),
        ),
        sa.CheckConstraint(
            "latitude IS NULL OR (latitude >= -90 AND latitude <= 90)",
            name=op.f("ck_shipment_intelligence_latitude_range"),
        ),
        sa.CheckConstraint(
            "longitude IS NULL OR (longitude >= -180 AND longitude <= 180)",
            name=op.f("ck_shipment_intelligence_longitude_range"),
        ),
        sa.ForeignKeyConstraint(
            ["shipment_id"],
            ["shipments.id"],
            name=op.f("fk_shipment_intelligence_shipment_id_shipments"),
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["vehicle_id"],
            ["vehicles.id"],
            name=op.f("fk_shipment_intelligence_vehicle_id_vehicles"),
            ondelete="SET NULL",
        ),
        sa.ForeignKeyConstraint(
            ["route_revision_id"],
            ["route_revisions.id"],
            name=op.f("fk_shipment_intelligence_route_revision_id_route_revisions"),
            ondelete="SET NULL",
        ),
        sa.PrimaryKeyConstraint("shipment_id", name=op.f("pk_shipment_intelligence")),
    )
    op.create_index("ix_shipment_intelligence_vehicle_id", "shipment_intelligence", ["vehicle_id"])
    op.create_index(
        "ix_shipment_intelligence_delay_status", "shipment_intelligence", ["delay_status"]
    )

    op.create_table(
        "vehicle_trips",
        sa.Column("id", sa.UUID(), nullable=False),
        sa.Column("vehicle_id", sa.UUID(), nullable=False),
        sa.Column("shipment_id", sa.UUID(), nullable=True),
        sa.Column("status", _check_enum("trip_status", ("active", "completed")), nullable=False),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("start_latitude", sa.Float(), nullable=False),
        sa.Column("start_longitude", sa.Float(), nullable=False),
        sa.Column("ended_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("end_latitude", sa.Float(), nullable=True),
        sa.Column("end_longitude", sa.Float(), nullable=True),
        sa.Column("end_reason", sa.String(length=24), nullable=True),
        sa.Column("distance_m", sa.Float(), nullable=False),
        *_timestamps(),
        sa.CheckConstraint(
            "(status = 'active' AND ended_at IS NULL) OR "
            "(status = 'completed' AND ended_at IS NOT NULL AND ended_at >= started_at)",
            name=op.f("ck_vehicle_trips_status_times"),
        ),
        sa.CheckConstraint("distance_m >= 0", name=op.f("ck_vehicle_trips_distance_non_negative")),
        sa.ForeignKeyConstraint(
            ["vehicle_id"],
            ["vehicles.id"],
            name=op.f("fk_vehicle_trips_vehicle_id_vehicles"),
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["shipment_id"],
            ["shipments.id"],
            name=op.f("fk_vehicle_trips_shipment_id_shipments"),
            ondelete="SET NULL",
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_vehicle_trips")),
    )
    op.create_index(
        "ix_vehicle_trips_vehicle_id_started_at", "vehicle_trips", ["vehicle_id", "started_at"]
    )
    op.create_index("ix_vehicle_trips_shipment_id", "vehicle_trips", ["shipment_id"])
    op.create_index(
        "uq_vehicle_trips_active_vehicle",
        "vehicle_trips",
        ["vehicle_id"],
        unique=True,
        postgresql_where=sa.text("status = 'active'"),
    )

    op.create_table(
        "vehicle_stops",
        sa.Column("id", sa.UUID(), nullable=False),
        sa.Column("vehicle_id", sa.UUID(), nullable=False),
        sa.Column("trip_id", sa.UUID(), nullable=True),
        sa.Column("shipment_id", sa.UUID(), nullable=True),
        sa.Column("status", _check_enum("stop_status", ("active", "completed")), nullable=False),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("ended_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("latitude", sa.Float(), nullable=False),
        sa.Column("longitude", sa.Float(), nullable=False),
        sa.Column("prolonged", sa.Boolean(), server_default=sa.text("false"), nullable=False),
        sa.Column("prolonged_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("gap_inferred", sa.Boolean(), server_default=sa.text("false"), nullable=False),
        *_timestamps(),
        sa.CheckConstraint(
            "(status = 'active' AND ended_at IS NULL) OR "
            "(status = 'completed' AND ended_at IS NOT NULL AND ended_at >= started_at)",
            name=op.f("ck_vehicle_stops_status_times"),
        ),
        sa.ForeignKeyConstraint(
            ["vehicle_id"],
            ["vehicles.id"],
            name=op.f("fk_vehicle_stops_vehicle_id_vehicles"),
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["trip_id"],
            ["vehicle_trips.id"],
            name=op.f("fk_vehicle_stops_trip_id_vehicle_trips"),
            ondelete="SET NULL",
        ),
        sa.ForeignKeyConstraint(
            ["shipment_id"],
            ["shipments.id"],
            name=op.f("fk_vehicle_stops_shipment_id_shipments"),
            ondelete="SET NULL",
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_vehicle_stops")),
    )
    op.create_index(
        "ix_vehicle_stops_vehicle_id_started_at", "vehicle_stops", ["vehicle_id", "started_at"]
    )
    op.create_index("ix_vehicle_stops_trip_id", "vehicle_stops", ["trip_id"])
    op.create_index(
        "uq_vehicle_stops_active_vehicle",
        "vehicle_stops",
        ["vehicle_id"],
        unique=True,
        postgresql_where=sa.text("status = 'active'"),
    )

    op.create_table(
        "vehicle_movement",
        sa.Column("vehicle_id", sa.UUID(), nullable=False),
        sa.Column(
            "state",
            _check_enum("movement_state", ("unknown", "moving", "stopped")),
            server_default="unknown",
            nullable=False,
        ),
        sa.Column("state_since", sa.DateTime(timezone=True), nullable=True),
        sa.Column("last_event_id", sa.UUID(), nullable=True),
        sa.Column("last_recorded_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("latitude", sa.Float(), nullable=True),
        sa.Column("longitude", sa.Float(), nullable=True),
        sa.Column("speed_kmph", sa.Float(), nullable=True),
        sa.Column("current_trip_id", sa.UUID(), nullable=True),
        sa.Column("current_stop_id", sa.UUID(), nullable=True),
        sa.Column(
            "snapshot",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'{}'::jsonb"),
            nullable=False,
        ),
        sa.Column(
            "updated_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        sa.ForeignKeyConstraint(
            ["vehicle_id"],
            ["vehicles.id"],
            name=op.f("fk_vehicle_movement_vehicle_id_vehicles"),
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["current_trip_id"],
            ["vehicle_trips.id"],
            name=op.f("fk_vehicle_movement_current_trip_id_vehicle_trips"),
            ondelete="SET NULL",
        ),
        sa.ForeignKeyConstraint(
            ["current_stop_id"],
            ["vehicle_stops.id"],
            name=op.f("fk_vehicle_movement_current_stop_id_vehicle_stops"),
            ondelete="SET NULL",
        ),
        sa.PrimaryKeyConstraint("vehicle_id", name=op.f("pk_vehicle_movement")),
    )
    op.create_index("ix_vehicle_movement_state", "vehicle_movement", ["state"])

    op.create_table(
        "intelligence_events",
        sa.Column("id", sa.UUID(), nullable=False),
        sa.Column("event_type", sa.String(length=40), nullable=False),
        sa.Column("schema_version", sa.String(length=8), nullable=False),
        sa.Column("dedupe_key", sa.String(length=200), nullable=False),
        sa.Column("vehicle_id", sa.UUID(), nullable=True),
        sa.Column("shipment_id", sa.UUID(), nullable=True),
        sa.Column("occurred_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("correlation_id", sa.String(length=100), nullable=True),
        sa.Column(
            "payload",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'{}'::jsonb"),
            nullable=False,
        ),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        sa.Column("published_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("publish_attempts", sa.Integer(), server_default=sa.text("0"), nullable=False),
        sa.ForeignKeyConstraint(
            ["vehicle_id"],
            ["vehicles.id"],
            name=op.f("fk_intelligence_events_vehicle_id_vehicles"),
            ondelete="SET NULL",
        ),
        sa.ForeignKeyConstraint(
            ["shipment_id"],
            ["shipments.id"],
            name=op.f("fk_intelligence_events_shipment_id_shipments"),
            ondelete="SET NULL",
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_intelligence_events")),
        sa.UniqueConstraint("dedupe_key", name=op.f("uq_intelligence_events_dedupe_key")),
    )
    op.create_index(
        "ix_intelligence_events_vehicle_id_occurred_at",
        "intelligence_events",
        ["vehicle_id", "occurred_at"],
    )
    op.create_index(
        "ix_intelligence_events_shipment_id_occurred_at",
        "intelligence_events",
        ["shipment_id", "occurred_at"],
    )
    op.create_index(
        "ix_intelligence_events_event_type_occurred_at",
        "intelligence_events",
        ["event_type", "occurred_at"],
    )
    op.create_index(
        "ix_intelligence_events_unpublished",
        "intelligence_events",
        ["created_at"],
        postgresql_where=sa.text("published_at IS NULL"),
    )

    # -- alerts: new types ------------------------------------------------
    op.execute("ALTER TABLE alerts DROP CONSTRAINT ck_alerts_alert_type")
    op.execute(
        "ALTER TABLE alerts ADD CONSTRAINT ck_alerts_alert_type CHECK "
        f"(type IN ({_in_list(OLD_ALERT_TYPES + NEW_ALERT_TYPES)})) NOT VALID"
    )
    op.execute("ALTER TABLE alerts VALIDATE CONSTRAINT ck_alerts_alert_type")
    op.create_index(
        "uq_alerts_unresolved_shipment_delay",
        "alerts",
        ["shipment_id"],
        unique=True,
        postgresql_where=sa.text("type = 'SHIPMENT_DELAY' AND status <> 'resolved'"),
    )
    op.create_index(
        "uq_alerts_unresolved_prolonged_stop",
        "alerts",
        ["vehicle_id"],
        unique=True,
        postgresql_where=sa.text("type = 'PROLONGED_STOP' AND status <> 'resolved'"),
    )


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    bind = op.get_bind()
    remaining = bind.execute(
        sa.text(f"SELECT count(*) FROM alerts WHERE type IN ({_in_list(NEW_ALERT_TYPES)})")
    ).scalar_one()
    if remaining:
        raise RuntimeError(
            f"refusing to downgrade: {remaining} alert(s) of type "
            f"{', '.join(NEW_ALERT_TYPES)} exist and the previous schema cannot store them; "
            "archive or delete them deliberately, then retry"
        )

    op.drop_index("uq_alerts_unresolved_prolonged_stop", table_name="alerts")
    op.drop_index("uq_alerts_unresolved_shipment_delay", table_name="alerts")
    op.execute("ALTER TABLE alerts DROP CONSTRAINT ck_alerts_alert_type")
    op.execute(
        "ALTER TABLE alerts ADD CONSTRAINT ck_alerts_alert_type CHECK "
        f"(type IN ({_in_list(OLD_ALERT_TYPES)}))"
    )

    op.drop_table("intelligence_events")
    op.drop_table("vehicle_movement")
    op.drop_table("vehicle_stops")
    op.drop_table("vehicle_trips")
    op.drop_table("shipment_intelligence")

    op.execute("ALTER TABLE shipments DROP CONSTRAINT ck_shipments_delivery_window_order")
    op.drop_column("shipments", "delivered_at")
    op.drop_column("shipments", "latest_delivery_at")
    op.drop_column("shipments", "earliest_delivery_at")

    op.drop_table("shipment_route_assignments")
    op.drop_table("route_revisions")
    op.drop_table("routes")
