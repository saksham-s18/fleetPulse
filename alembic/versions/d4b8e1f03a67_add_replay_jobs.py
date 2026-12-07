"""add replay jobs

Revision ID: d4b8e1f03a67
Revises: c3a1d7e92b54
Create Date: 2026-12-07 01:34:26.793326

"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "d4b8e1f03a67"
down_revision: str | Sequence[str] | None = "c3a1d7e92b54"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "replay_jobs",
        sa.Column("id", sa.UUID(), nullable=False),
        sa.Column(
            "kind",
            sa.Enum(
                "incremental",
                "rebuild",
                name="replay_job_kind",
                native_enum=False,
                create_constraint=True,
                length=16,
            ),
            nullable=False,
        ),
        sa.Column(
            "status",
            sa.Enum(
                "queued",
                "running",
                "completed",
                "failed",
                "cancelled",
                name="replay_job_status",
                native_enum=False,
                create_constraint=True,
                length=16,
            ),
            server_default="queued",
            nullable=False,
        ),
        sa.Column("scope_key", sa.String(length=255), nullable=False),
        sa.Column("vehicle_id", sa.UUID(), nullable=True),
        sa.Column("shipment_id", sa.UUID(), nullable=True),
        sa.Column("window_start", sa.DateTime(timezone=True), nullable=True),
        sa.Column("window_end", sa.DateTime(timezone=True), nullable=True),
        sa.Column("batch_size", sa.Integer(), nullable=False),
        sa.Column("max_events", sa.BigInteger(), nullable=True),
        sa.Column("cursor_recorded_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("cursor_event_id", sa.UUID(), nullable=True),
        sa.Column("batches_done", sa.BigInteger(), nullable=False),
        sa.Column("events_scanned", sa.BigInteger(), nullable=False),
        sa.Column("events_applied", sa.BigInteger(), nullable=False),
        sa.Column("events_unchanged", sa.BigInteger(), nullable=False),
        sa.Column("events_stale", sa.BigInteger(), nullable=False),
        sa.Column("events_rejected", sa.BigInteger(), nullable=False),
        sa.Column("phase", sa.String(length=24), nullable=True),
        sa.Column("target_namespace", sa.String(length=64), nullable=True),
        sa.Column("previous_namespace", sa.String(length=64), nullable=True),
        sa.Column("watermark_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "cancel_requested", sa.Boolean(), server_default=sa.text("false"), nullable=False
        ),
        sa.Column("attempts", sa.Integer(), server_default="0", nullable=False),
        sa.Column("not_before", sa.DateTime(timezone=True), nullable=True),
        sa.Column("locked_by", sa.String(length=128), nullable=True),
        sa.Column("lease_expires_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("heartbeat_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("error_code", sa.String(length=64), nullable=True),
        sa.Column("error_message", sa.String(length=500), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("finished_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint(
            "status <> 'running' OR (locked_by IS NOT NULL AND lease_expires_at IS NOT NULL)",
            name=op.f("ck_replay_jobs_running_has_lease"),
        ),
        sa.CheckConstraint(
            "(cursor_recorded_at IS NULL) = (cursor_event_id IS NULL)",
            name=op.f("ck_replay_jobs_cursor_complete"),
        ),
        sa.CheckConstraint(
            "batch_size >= 1 AND batch_size <= 5000", name=op.f("ck_replay_jobs_batch_size_range")
        ),
        sa.CheckConstraint(
            (
                "events_scanned >= 0 AND events_applied >= 0 AND events_unchanged >= 0 "
                "AND events_stale >= 0 AND events_rejected >= 0 AND batches_done >= 0"
            ),
            name=op.f("ck_replay_jobs_counters_non_negative"),
        ),
        sa.CheckConstraint(
            "max_events IS NULL OR max_events >= 1", name=op.f("ck_replay_jobs_max_events_positive")
        ),
        sa.CheckConstraint(
            "vehicle_id IS NULL OR shipment_id IS NULL",
            name=op.f("ck_replay_jobs_single_entity_scope"),
        ),
        sa.CheckConstraint(
            "window_start IS NULL OR window_end IS NULL OR window_start <= window_end",
            name=op.f("ck_replay_jobs_window_order"),
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_replay_jobs")),
    )
    op.create_index(
        "ix_replay_jobs_status_created_at", "replay_jobs", ["status", "created_at"], unique=False
    )
    op.create_index(
        "uq_replay_jobs_active_scope",
        "replay_jobs",
        ["kind", "scope_key"],
        unique=True,
        postgresql_where=sa.text("status IN ('queued', 'running')"),
    )
    op.create_index("ix_gps_telemetry_received_at", "gps_telemetry", ["received_at"], unique=False)


def downgrade() -> None:
    op.drop_index("ix_gps_telemetry_received_at", table_name="gps_telemetry")
    op.drop_index(
        "uq_replay_jobs_active_scope",
        table_name="replay_jobs",
        postgresql_where=sa.text("status IN ('queued', 'running')"),
    )
    op.drop_index("ix_replay_jobs_status_created_at", table_name="replay_jobs")
    op.drop_table("replay_jobs")
