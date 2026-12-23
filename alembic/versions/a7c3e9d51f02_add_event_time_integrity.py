"""event-time integrity: quarantine table, remediation runs, NOT VALID ceiling

Revision ID: a7c3e9d51f02
Revises: e4f7a2c95d18
Create Date: 2026-12-13 14:00:00.000000

Additive only, and safe on a populated database:

- ``telemetry_remediation_runs`` and ``gps_telemetry_quarantine`` are new,
  empty tables;
- ``dlq_messages.original_ingested_at`` is a new nullable column (no rewrite);
- ``ck_gps_telemetry_recorded_at_not_future`` is added ``NOT VALID``: from now
  on every INSERT/UPDATE must satisfy ``recorded_at <= received_at + 1 hour``,
  but existing rows are not checked, so the migration never scans the table
  and never fails on legacy data. Adding a CHECK constraint still needs a
  brief ``ACCESS EXCLUSIVE`` lock on ``gps_telemetry``; ``lock_timeout`` makes
  the migration fail fast (and be retried) instead of queueing behind a long
  transaction and blocking every telemetry write meanwhile. Remediation
  (``python -m app.workers.telemetry_remediation``) quarantines the legacy
  rows; ``--validate-constraint`` then runs ``VALIDATE CONSTRAINT``.

Downgrade restores every quarantined row into ``gps_telemetry`` before dropping
the quarantine table, and refuses (rolls back) if any row cannot be restored,
so a downgrade never loses telemetry.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "a7c3e9d51f02"
down_revision: str | Sequence[str] | None = "e4f7a2c95d18"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

CONSTRAINT = "ck_gps_telemetry_recorded_at_not_future"


def upgrade() -> None:
    op.create_table(
        "telemetry_remediation_runs",
        sa.Column("id", sa.UUID(), nullable=False),
        sa.Column("status", sa.String(length=16), nullable=False),
        sa.Column("phase", sa.String(length=32), nullable=False),
        sa.Column("operator", sa.String(length=200), nullable=False),
        sa.Column("reason", sa.String(length=300), nullable=True),
        sa.Column("max_future_skew_seconds", sa.Integer(), nullable=False),
        sa.Column("batch_size", sa.Integer(), nullable=False),
        sa.Column("repair_redis", sa.Boolean(), nullable=False),
        sa.Column("telemetry_quarantined", sa.Integer(), server_default="0", nullable=False),
        sa.Column("geofence_states_repaired", sa.Integer(), server_default="0", nullable=False),
        sa.Column("redis_entries_replaced", sa.Integer(), server_default="0", nullable=False),
        sa.Column("redis_entries_removed", sa.Integer(), server_default="0", nullable=False),
        sa.Column("redis_entries_skipped", sa.Integer(), server_default="0", nullable=False),
        sa.Column("last_error", sa.String(length=500), nullable=True),
        sa.Column(
            "started_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        sa.Column(
            "updated_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        sa.Column("finished_at", sa.DateTime(timezone=True), nullable=True),
        sa.CheckConstraint(
            "status IN ('running', 'succeeded', 'failed', 'interrupted')",
            name=op.f("ck_telemetry_remediation_runs_status_valid"),
        ),
        sa.CheckConstraint(
            "max_future_skew_seconds >= 0",
            name=op.f("ck_telemetry_remediation_runs_skew_non_negative"),
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_telemetry_remediation_runs")),
    )
    op.create_index(
        "ix_telemetry_remediation_runs_started_at",
        "telemetry_remediation_runs",
        ["started_at"],
    )

    op.create_table(
        "gps_telemetry_quarantine",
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
        sa.Column("reason", sa.String(length=64), nullable=False),
        sa.Column("detail", sa.String(length=500), nullable=False),
        sa.Column("max_future_skew_seconds", sa.Integer(), nullable=False),
        sa.Column("run_id", sa.UUID(), nullable=True),
        sa.Column(
            "quarantined_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(
            ["run_id"],
            ["telemetry_remediation_runs.id"],
            name=op.f("fk_gps_telemetry_quarantine_run_id_telemetry_remediation_runs"),
            ondelete="SET NULL",
        ),
        sa.PrimaryKeyConstraint("event_id", name=op.f("pk_gps_telemetry_quarantine")),
    )
    op.create_index(
        "ix_gps_telemetry_quarantine_vehicle_recorded_at",
        "gps_telemetry_quarantine",
        ["vehicle_id", "recorded_at"],
    )
    op.create_index("ix_gps_telemetry_quarantine_run_id", "gps_telemetry_quarantine", ["run_id"])
    op.create_index(
        "ix_gps_telemetry_quarantine_quarantined_at",
        "gps_telemetry_quarantine",
        ["quarantined_at"],
    )

    op.add_column(
        "dlq_messages",
        sa.Column("original_ingested_at", sa.DateTime(timezone=True), nullable=True),
    )

    # NOT VALID: enforced for new writes immediately, existing rows untouched.
    # The ALTER needs ACCESS EXCLUSIVE for a moment; never wait for it.
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute(
        f"ALTER TABLE gps_telemetry ADD CONSTRAINT {CONSTRAINT} "
        "CHECK (recorded_at <= received_at + interval '1 hour') NOT VALID"
    )


def downgrade() -> None:
    op.execute(f"ALTER TABLE gps_telemetry DROP CONSTRAINT IF EXISTS {CONSTRAINT}")
    op.drop_column("dlq_messages", "original_ingested_at")

    # Put every quarantined observation back exactly as it was. Vehicles and
    # shipments are RESTRICT-referenced from gps_telemetry and cannot have been
    # deleted while the row lived there, but the check below guards anyway.
    op.execute(
        """
        INSERT INTO gps_telemetry
            (event_id, vehicle_id, shipment_id, latitude, longitude, speed_kmh,
             heading, recorded_at, received_at, schema_version)
        SELECT q.event_id, q.vehicle_id, q.shipment_id, q.latitude, q.longitude,
               q.speed_kmh, q.heading, q.recorded_at, q.received_at, q.schema_version
        FROM gps_telemetry_quarantine AS q
        WHERE EXISTS (SELECT 1 FROM vehicles AS v WHERE v.id = q.vehicle_id)
          AND (q.shipment_id IS NULL
               OR EXISTS (SELECT 1 FROM shipments AS s WHERE s.id = q.shipment_id))
        ON CONFLICT (event_id) DO NOTHING
        """
    )
    op.execute(
        """
        DO $$
        DECLARE missing bigint;
        BEGIN
            SELECT count(*) INTO missing
            FROM gps_telemetry_quarantine AS q
            WHERE NOT EXISTS (SELECT 1 FROM gps_telemetry AS t WHERE t.event_id = q.event_id);
            IF missing > 0 THEN
                RAISE EXCEPTION
                    'downgrade refused: % quarantined telemetry rows cannot be restored',
                    missing;
            END IF;
        END
        $$
        """
    )
    op.drop_index("ix_gps_telemetry_quarantine_quarantined_at", "gps_telemetry_quarantine")
    op.drop_index("ix_gps_telemetry_quarantine_run_id", "gps_telemetry_quarantine")
    op.drop_index("ix_gps_telemetry_quarantine_vehicle_recorded_at", "gps_telemetry_quarantine")
    op.drop_table("gps_telemetry_quarantine")
    op.drop_index("ix_telemetry_remediation_runs_started_at", "telemetry_remediation_runs")
    op.drop_table("telemetry_remediation_runs")
