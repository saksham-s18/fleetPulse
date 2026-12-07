"""add geofences

Revision ID: e5c2f9a14b78
Revises: d4b8e1f03a67
Create Date: 2026-12-07 01:53:49.691349

"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "e5c2f9a14b78"
down_revision: str | Sequence[str] | None = "d4b8e1f03a67"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "geofences",
        sa.Column("id", sa.UUID(), nullable=False),
        sa.Column("name", sa.String(length=120), nullable=False),
        sa.Column("description", sa.String(length=500), nullable=True),
        sa.Column(
            "shape",
            sa.Enum(
                "circle",
                "polygon",
                name="geofence_shape",
                native_enum=False,
                create_constraint=True,
                length=16,
            ),
            nullable=False,
        ),
        sa.Column("center_latitude", sa.Float(), nullable=True),
        sa.Column("center_longitude", sa.Float(), nullable=True),
        sa.Column("radius_meters", sa.Float(), nullable=True),
        sa.Column("vertices", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.Column("min_latitude", sa.Float(), nullable=False),
        sa.Column("max_latitude", sa.Float(), nullable=False),
        sa.Column("min_longitude", sa.Float(), nullable=False),
        sa.Column("max_longitude", sa.Float(), nullable=False),
        sa.Column("vehicle_id", sa.UUID(), nullable=True),
        sa.Column("dwell_seconds", sa.Integer(), server_default="0", nullable=False),
        sa.Column("is_active", sa.Boolean(), server_default=sa.text("true"), nullable=False),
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
        sa.Column("deactivated_at", sa.DateTime(timezone=True), nullable=True),
        sa.CheckConstraint(
            (
                "(shape = 'circle' AND center_latitude IS NOT NULL "
                "AND center_longitude IS NOT NULL AND radius_meters IS NOT NULL "
                "AND vertices IS NULL) OR "
                "(shape = 'polygon' AND vertices IS NOT NULL AND center_latitude IS NULL "
                "AND center_longitude IS NULL AND radius_meters IS NULL)"
            ),
            name=op.f("ck_geofences_shape_fields"),
        ),
        sa.CheckConstraint(
            "center_latitude IS NULL OR (center_latitude >= -90 AND center_latitude <= 90)",
            name=op.f("ck_geofences_center_latitude_range"),
        ),
        sa.CheckConstraint(
            "center_longitude IS NULL OR (center_longitude >= -180 AND center_longitude <= 180)",
            name=op.f("ck_geofences_center_longitude_range"),
        ),
        sa.CheckConstraint(
            "dwell_seconds >= 0 AND dwell_seconds <= 86400", name=op.f("ck_geofences_dwell_range")
        ),
        sa.CheckConstraint(
            (
                "min_latitude <= max_latitude AND min_longitude <= max_longitude "
                "AND min_latitude >= -90 AND max_latitude <= 90 "
                "AND min_longitude >= -180 AND max_longitude <= 180"
            ),
            name=op.f("ck_geofences_bounding_box_valid"),
        ),
        sa.CheckConstraint(
            "radius_meters IS NULL OR radius_meters > 0", name=op.f("ck_geofences_radius_positive")
        ),
        sa.ForeignKeyConstraint(
            ["vehicle_id"],
            ["vehicles.id"],
            name=op.f("fk_geofences_vehicle_id_vehicles"),
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_geofences")),
    )
    op.create_index(
        "ix_geofences_active_vehicle", "geofences", ["is_active", "vehicle_id"], unique=False
    )
    op.create_index("ix_geofences_vehicle_id", "geofences", ["vehicle_id"], unique=False)
    op.create_table(
        "geofence_vehicle_states",
        sa.Column("geofence_id", sa.UUID(), nullable=False),
        sa.Column("vehicle_id", sa.UUID(), nullable=False),
        sa.Column(
            "zone_state",
            sa.Enum(
                "inside",
                "outside",
                name="geofence_zone_state",
                native_enum=False,
                create_constraint=True,
                length=8,
            ),
            nullable=False,
        ),
        sa.Column(
            "pending_state",
            sa.Enum(
                "inside",
                "outside",
                name="geofence_pending_state",
                native_enum=False,
                create_constraint=True,
                length=8,
            ),
            nullable=True,
        ),
        sa.Column("pending_since", sa.DateTime(timezone=True), nullable=True),
        sa.Column("last_event_id", sa.UUID(), nullable=False),
        sa.Column("last_recorded_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("state_changed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint(
            "(pending_state IS NULL) = (pending_since IS NULL)",
            name=op.f("ck_geofence_vehicle_states_pending_complete"),
        ),
        sa.CheckConstraint(
            "pending_state IS NULL OR pending_state <> zone_state",
            name=op.f("ck_geofence_vehicle_states_pending_differs"),
        ),
        sa.ForeignKeyConstraint(
            ["geofence_id"],
            ["geofences.id"],
            name=op.f("fk_geofence_vehicle_states_geofence_id_geofences"),
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["vehicle_id"],
            ["vehicles.id"],
            name=op.f("fk_geofence_vehicle_states_vehicle_id_vehicles"),
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint(
            "geofence_id", "vehicle_id", name=op.f("pk_geofence_vehicle_states")
        ),
    )
    op.create_index(
        "ix_geofence_vehicle_states_vehicle_id",
        "geofence_vehicle_states",
        ["vehicle_id"],
        unique=False,
    )


def downgrade() -> None:
    op.drop_index("ix_geofence_vehicle_states_vehicle_id", table_name="geofence_vehicle_states")
    op.drop_table("geofence_vehicle_states")
    op.drop_index("ix_geofences_vehicle_id", table_name="geofences")
    op.drop_index("ix_geofences_active_vehicle", table_name="geofences")
    op.drop_table("geofences")
