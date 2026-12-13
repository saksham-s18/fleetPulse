"""add retention runs, per-policy progress, telemetry archive and alert retention index

Revision ID: e4f7a2c95d18
Revises: d9a3e6b17c52
Create Date: 2026-12-13 09:30:00.000000

Additive only. Creates three new, empty tables and one partial index on
``alerts``. No existing row, column or constraint is modified, so the upgrade is
safe on a populated database. The index is created with a plain ``CREATE
INDEX`` (Alembic runs migrations in a transaction); on a very large ``alerts``
table, build it first with ``CREATE INDEX CONCURRENTLY`` under the same name,
which this migration then skips (``if_not_exists``).
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "e4f7a2c95d18"
down_revision: str | Sequence[str] | None = "d9a3e6b17c52"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "retention_runs",
        sa.Column("id", sa.UUID(), nullable=False),
        sa.Column("lock_key", sa.String(length=16), server_default="retention", nullable=False),
        sa.Column(
            "status",
            sa.Enum(
                "queued",
                "running",
                "succeeded",
                "failed",
                "cancelled",
                name="retention_run_status",
                native_enum=False,
                create_constraint=True,
                length=16,
            ),
            server_default="queued",
            nullable=False,
        ),
        sa.Column(
            "trigger",
            sa.Enum(
                "scheduled",
                "manual",
                name="retention_trigger",
                native_enum=False,
                create_constraint=True,
                length=16,
            ),
            nullable=False,
        ),
        sa.Column("dry_run", sa.Boolean(), nullable=False),
        sa.Column("reason", sa.String(length=300), nullable=True),
        sa.Column("requested_by_user_id", sa.UUID(), nullable=True),
        sa.Column("requested_by_label", sa.String(length=128), nullable=True),
        sa.Column("correlation_id", sa.String(length=64), nullable=True),
        sa.Column("trace_parent", sa.String(length=55), nullable=True),
        sa.Column(
            "cancel_requested", sa.Boolean(), server_default=sa.text("false"), nullable=False
        ),
        sa.Column("attempts", sa.Integer(), server_default="0", nullable=False),
        sa.Column("max_attempts", sa.Integer(), nullable=False),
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
            name=op.f("ck_retention_runs_running_has_lease"),
        ),
        sa.CheckConstraint("attempts >= 0", name=op.f("ck_retention_runs_attempts_non_negative")),
        sa.CheckConstraint(
            "max_attempts >= 1", name=op.f("ck_retention_runs_max_attempts_positive")
        ),
        sa.ForeignKeyConstraint(
            ["requested_by_user_id"],
            ["users.id"],
            name=op.f("fk_retention_runs_requested_by_user_id_users"),
            ondelete="SET NULL",
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_retention_runs")),
    )
    op.create_index("ix_retention_runs_status_created", "retention_runs", ["status", "created_at"])
    op.create_index("ix_retention_runs_created_at_id", "retention_runs", ["created_at", "id"])
    op.create_index(
        "uq_retention_runs_active",
        "retention_runs",
        ["lock_key"],
        unique=True,
        postgresql_where=sa.text("status IN ('queued', 'running')"),
    )

    op.create_table(
        "retention_run_policies",
        sa.Column("run_id", sa.UUID(), nullable=False),
        sa.Column(
            "policy",
            sa.Enum(
                "gps_telemetry",
                "alerts",
                "audit_events",
                "dlq_messages",
                "replay_jobs",
                "retention_runs",
                name="retention_policy_name",
                native_enum=False,
                create_constraint=True,
                length=32,
            ),
            nullable=False,
        ),
        sa.Column("position", sa.Integer(), nullable=False),
        sa.Column(
            "status",
            sa.Enum(
                "pending",
                "running",
                "completed",
                "truncated",
                "deferred",
                "failed",
                "cancelled",
                name="retention_policy_status",
                native_enum=False,
                create_constraint=True,
                length=16,
            ),
            server_default="pending",
            nullable=False,
        ),
        sa.Column("retention_days", sa.Integer(), nullable=False),
        sa.Column("action", sa.String(length=16), nullable=False),
        sa.Column("cutoff", sa.DateTime(timezone=True), nullable=True),
        sa.Column("cursor_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("cursor_id", sa.UUID(), nullable=True),
        sa.Column("scanned", sa.BigInteger(), nullable=False),
        sa.Column("eligible", sa.BigInteger(), nullable=False),
        sa.Column("deleted", sa.BigInteger(), nullable=False),
        sa.Column("archived", sa.BigInteger(), nullable=False),
        sa.Column("protected", sa.BigInteger(), nullable=False),
        sa.Column("cascaded", sa.BigInteger(), nullable=False),
        sa.Column("batches", sa.Integer(), nullable=False),
        sa.Column("duration_seconds", sa.Float(), nullable=False),
        sa.Column("detail", sa.String(length=300), nullable=True),
        sa.Column("error_code", sa.String(length=64), nullable=True),
        sa.Column("error_message", sa.String(length=500), nullable=True),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("finished_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint(
            "(cursor_at IS NULL) = (cursor_id IS NULL)",
            name=op.f("ck_retention_run_policies_cursor_complete"),
        ),
        sa.CheckConstraint(
            "scanned >= 0 AND eligible >= 0 AND deleted >= 0 AND archived >= 0 "
            "AND protected >= 0 AND cascaded >= 0 AND batches >= 0",
            name=op.f("ck_retention_run_policies_counters_non_negative"),
        ),
        sa.CheckConstraint(
            "retention_days >= 1", name=op.f("ck_retention_run_policies_retention_days_positive")
        ),
        sa.CheckConstraint(
            "action IN ('delete', 'archive')", name=op.f("ck_retention_run_policies_action_valid")
        ),
        sa.ForeignKeyConstraint(
            ["run_id"],
            ["retention_runs.id"],
            name=op.f("fk_retention_run_policies_run_id_retention_runs"),
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("run_id", "policy", name=op.f("pk_retention_run_policies")),
    )

    op.create_table(
        "gps_telemetry_archive",
        sa.Column("event_id", sa.UUID(), nullable=False),
        sa.Column("vehicle_id", sa.UUID(), nullable=False),
        sa.Column("shipment_id", sa.UUID(), nullable=True),
        sa.Column("latitude", sa.Float(), nullable=False),
        sa.Column("longitude", sa.Float(), nullable=False),
        sa.Column("speed_kmh", sa.Float(), nullable=False),
        sa.Column("heading", sa.Float(), nullable=True),
        sa.Column("recorded_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("received_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("schema_version", sa.String(length=32), nullable=False),
        sa.Column(
            "archived_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("event_id", name=op.f("pk_gps_telemetry_archive")),
    )
    op.create_index(
        "ix_gps_telemetry_archive_recorded_at", "gps_telemetry_archive", ["recorded_at"]
    )

    op.create_index(
        "ix_alerts_resolved_retention",
        "alerts",
        ["resolved_at", "id"],
        postgresql_where=sa.text("status = 'resolved'"),
        if_not_exists=True,
    )


def downgrade() -> None:
    op.drop_index("ix_alerts_resolved_retention", table_name="alerts")
    op.drop_index("ix_gps_telemetry_archive_recorded_at", table_name="gps_telemetry_archive")
    op.drop_table("gps_telemetry_archive")
    op.drop_table("retention_run_policies")
    op.drop_index("uq_retention_runs_active", table_name="retention_runs")
    op.drop_index("ix_retention_runs_created_at_id", table_name="retention_runs")
    op.drop_index("ix_retention_runs_status_created", table_name="retention_runs")
    op.drop_table("retention_runs")
