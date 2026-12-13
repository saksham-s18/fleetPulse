"""add DLQ failure metadata and replay correlation id

Revision ID: c8f2a1d90e44
Revises: b7e3c9f14d20
Create Date: 2026-12-11 12:30:00.000000

Additive only: existing DLQ rows keep their identity, payload and coordinates.
``last_failure_at`` is backfilled from ``quarantined_at`` so an upgraded
database has a truthful first-observation time before the column becomes
mandatory.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "c8f2a1d90e44"
down_revision: str | Sequence[str] | None = "b7e3c9f14d20"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column(
        "dlq_messages",
        sa.Column("attempts", sa.Integer(), nullable=False, server_default="1"),
    )
    op.add_column(
        "dlq_messages",
        sa.Column("failure_count", sa.Integer(), nullable=False, server_default="1"),
    )
    op.add_column(
        "dlq_messages",
        sa.Column("last_failure_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.execute("UPDATE dlq_messages SET last_failure_at = quarantined_at")
    # Keep a server-side default so a writer that does not know about this
    # column (an older worker, or a direct SQL insert) still gets a valid time.
    op.alter_column(
        "dlq_messages",
        "last_failure_at",
        nullable=False,
        server_default=sa.text("now()"),
    )
    op.create_check_constraint("ck_dlq_messages_attempts_positive", "dlq_messages", "attempts >= 1")
    op.create_check_constraint(
        "ck_dlq_messages_failure_count_positive", "dlq_messages", "failure_count >= 1"
    )
    op.create_index(
        "ix_dlq_messages_consumer_last_failure",
        "dlq_messages",
        ["consumer", "last_failure_at"],
    )

    op.add_column(
        "dlq_replays",
        sa.Column("correlation_id", sa.String(length=64), nullable=True),
    )


def downgrade() -> None:
    op.drop_column("dlq_replays", "correlation_id")
    op.drop_index("ix_dlq_messages_consumer_last_failure", table_name="dlq_messages")
    op.drop_constraint(
        "ck_dlq_messages_failure_count_positive",
        "dlq_messages",
        type_="check",
    )
    op.drop_constraint("ck_dlq_messages_attempts_positive", "dlq_messages", type_="check")
    op.drop_column("dlq_messages", "last_failure_at")
    op.drop_column("dlq_messages", "failure_count")
    op.drop_column("dlq_messages", "attempts")
