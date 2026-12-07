"""add alerts

Revision ID: f6d3a0b25c89
Revises: e5c2f9a14b78
Create Date: 2026-12-07 01:54:41.449977

"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "f6d3a0b25c89"
down_revision: str | Sequence[str] | None = "e5c2f9a14b78"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "alerts",
        sa.Column("id", sa.UUID(), nullable=False),
        sa.Column(
            "type",
            sa.Enum(
                "GEOFENCE_ENTER",
                "GEOFENCE_EXIT",
                "VEHICLE_INACTIVE",
                "ROUTE_DEVIATION",
                name="alert_type",
                native_enum=False,
                create_constraint=True,
                length=24,
            ),
            nullable=False,
        ),
        sa.Column(
            "severity",
            sa.Enum(
                "info",
                "warning",
                "critical",
                name="alert_severity",
                native_enum=False,
                create_constraint=True,
                length=16,
            ),
            nullable=False,
        ),
        sa.Column(
            "status",
            sa.Enum(
                "open",
                "acknowledged",
                "resolved",
                name="alert_status",
                native_enum=False,
                create_constraint=True,
                length=16,
            ),
            server_default="open",
            nullable=False,
        ),
        sa.Column("vehicle_id", sa.UUID(), nullable=False),
        sa.Column("shipment_id", sa.UUID(), nullable=True),
        sa.Column("geofence_id", sa.UUID(), nullable=True),
        sa.Column("event_id", sa.UUID(), nullable=True),
        sa.Column("dedupe_key", sa.String(length=200), nullable=False),
        sa.Column("title", sa.String(length=200), nullable=False),
        sa.Column("message", sa.String(length=500), nullable=False),
        sa.Column(
            "details",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'{}'::jsonb"),
            nullable=False,
        ),
        sa.Column("occurred_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("acknowledged_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("acknowledged_by", sa.String(length=100), nullable=True),
        sa.Column("resolved_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("resolved_by", sa.String(length=100), nullable=True),
        sa.Column("resolution_note", sa.String(length=500), nullable=True),
        sa.CheckConstraint(
            (
                "(status = 'open' AND acknowledged_at IS NULL AND resolved_at IS NULL) OR "
                "(status = 'acknowledged' AND acknowledged_at IS NOT NULL "
                "AND resolved_at IS NULL) OR "
                "(status = 'resolved' AND resolved_at IS NOT NULL)"
            ),
            name=op.f("ck_alerts_status_timestamps"),
        ),
        sa.ForeignKeyConstraint(
            ["geofence_id"],
            ["geofences.id"],
            name=op.f("fk_alerts_geofence_id_geofences"),
            ondelete="SET NULL",
        ),
        sa.ForeignKeyConstraint(
            ["shipment_id"],
            ["shipments.id"],
            name=op.f("fk_alerts_shipment_id_shipments"),
            ondelete="SET NULL",
        ),
        sa.ForeignKeyConstraint(
            ["vehicle_id"],
            ["vehicles.id"],
            name=op.f("fk_alerts_vehicle_id_vehicles"),
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_alerts")),
        sa.UniqueConstraint("dedupe_key", name=op.f("uq_alerts_dedupe_key")),
    )
    op.create_index("ix_alerts_geofence_id", "alerts", ["geofence_id"], unique=False)
    op.create_index("ix_alerts_shipment_id", "alerts", ["shipment_id"], unique=False)
    op.create_index("ix_alerts_status_created_at", "alerts", ["status", "created_at"], unique=False)
    op.create_index("ix_alerts_type_status", "alerts", ["type", "status"], unique=False)
    op.create_index(
        "ix_alerts_vehicle_id_created_at", "alerts", ["vehicle_id", "created_at"], unique=False
    )
    op.create_index(
        "uq_alerts_unresolved_deviation",
        "alerts",
        ["vehicle_id", "shipment_id"],
        unique=True,
        postgresql_where=sa.text("type = 'ROUTE_DEVIATION' AND status <> 'resolved'"),
    )
    op.create_index(
        "uq_alerts_unresolved_inactive_vehicle",
        "alerts",
        ["vehicle_id"],
        unique=True,
        postgresql_where=sa.text("type = 'VEHICLE_INACTIVE' AND status <> 'resolved'"),
    )
    op.create_table(
        "alert_transitions",
        sa.Column("id", sa.UUID(), nullable=False),
        sa.Column("alert_id", sa.UUID(), nullable=False),
        sa.Column(
            "from_status",
            sa.Enum(
                "open",
                "acknowledged",
                "resolved",
                name="alert_transition_from",
                native_enum=False,
                create_constraint=True,
                length=16,
            ),
            nullable=True,
        ),
        sa.Column(
            "to_status",
            sa.Enum(
                "open",
                "acknowledged",
                "resolved",
                name="alert_transition_to",
                native_enum=False,
                create_constraint=True,
                length=16,
            ),
            nullable=False,
        ),
        sa.Column("actor", sa.String(length=100), nullable=False),
        sa.Column("note", sa.String(length=500), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(
            ["alert_id"],
            ["alerts.id"],
            name=op.f("fk_alert_transitions_alert_id_alerts"),
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_alert_transitions")),
    )
    op.create_index(
        "ix_alert_transitions_alert_id_created_at",
        "alert_transitions",
        ["alert_id", "created_at"],
        unique=False,
    )
    op.create_index(
        "ix_gps_telemetry_vehicle_received_at",
        "gps_telemetry",
        ["vehicle_id", sa.literal_column("received_at DESC")],
        unique=False,
    )


def downgrade() -> None:
    op.drop_index("ix_gps_telemetry_vehicle_received_at", table_name="gps_telemetry")
    op.drop_index("ix_alert_transitions_alert_id_created_at", table_name="alert_transitions")
    op.drop_table("alert_transitions")
    op.drop_index(
        "uq_alerts_unresolved_inactive_vehicle",
        table_name="alerts",
        postgresql_where=sa.text("type = 'VEHICLE_INACTIVE' AND status <> 'resolved'"),
    )
    op.drop_index(
        "uq_alerts_unresolved_deviation",
        table_name="alerts",
        postgresql_where=sa.text("type = 'ROUTE_DEVIATION' AND status <> 'resolved'"),
    )
    op.drop_index("ix_alerts_vehicle_id_created_at", table_name="alerts")
    op.drop_index("ix_alerts_type_status", table_name="alerts")
    op.drop_index("ix_alerts_status_created_at", table_name="alerts")
    op.drop_index("ix_alerts_shipment_id", table_name="alerts")
    op.drop_index("ix_alerts_geofence_id", table_name="alerts")
    op.drop_table("alerts")
