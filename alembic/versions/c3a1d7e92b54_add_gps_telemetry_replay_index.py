"""add gps telemetry replay index

Revision ID: c3a1d7e92b54
Revises: 9f1e4b60af2e
Create Date: 2026-12-07 10:00:00.000000

"""

from collections.abc import Sequence

from alembic import op

revision: str = "c3a1d7e92b54"
down_revision: str | Sequence[str] | None = "9f1e4b60af2e"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_index(
        "ix_gps_telemetry_recorded_at_event_id",
        "gps_telemetry",
        ["recorded_at", "event_id"],
    )


def downgrade() -> None:
    op.drop_index("ix_gps_telemetry_recorded_at_event_id", table_name="gps_telemetry")
