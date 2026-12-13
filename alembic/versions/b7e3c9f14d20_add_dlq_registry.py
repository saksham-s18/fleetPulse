"""add durable DLQ registry and controlled replay records

Revision ID: b7e3c9f14d20
Revises: a1b7c4d92e30
Create Date: 2026-12-11 09:00:00.000000

"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "b7e3c9f14d20"
down_revision: str | Sequence[str] | None = "a1b7c4d92e30"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "dlq_messages",
        sa.Column("id", sa.UUID(), nullable=False),
        sa.Column("consumer", sa.String(length=32), nullable=False),
        sa.Column("consumer_group", sa.String(length=249), nullable=False),
        sa.Column("original_topic", sa.String(length=249), nullable=False),
        sa.Column("original_partition", sa.Integer(), nullable=False),
        sa.Column("original_offset", sa.BigInteger(), nullable=False),
        sa.Column("original_timestamp_ms", sa.BigInteger(), nullable=True),
        sa.Column("original_key", sa.LargeBinary(), nullable=True),
        sa.Column("dlq_topic", sa.String(length=249), nullable=True),
        sa.Column("dlq_partition", sa.Integer(), nullable=True),
        sa.Column("dlq_offset", sa.BigInteger(), nullable=True),
        sa.Column("dlq_timestamp_ms", sa.BigInteger(), nullable=True),
        sa.Column("event_id", sa.UUID(), nullable=True),
        sa.Column("vehicle_id", sa.UUID(), nullable=True),
        sa.Column("payload", sa.LargeBinary(), nullable=True),
        sa.Column("payload_size", sa.Integer(), nullable=False),
        sa.Column("payload_sha256", sa.String(length=64), nullable=True),
        sa.Column("payload_stored", sa.Boolean(), nullable=False, server_default=sa.text("false")),
        sa.Column("payload_purged_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "failure_category",
            sa.Enum(
                "invalid_message",
                "schema_validation",
                "database",
                "redis",
                "handler",
                "evaluation",
                "unknown",
                name="dlq_failure_category",
                native_enum=False,
                create_constraint=True,
                length=24,
            ),
            nullable=False,
        ),
        sa.Column("error_type", sa.String(length=64), nullable=False),
        sa.Column("error_message", sa.String(length=500), nullable=False),
        sa.Column(
            "status",
            sa.Enum(
                "registered",
                "replay_requested",
                "replaying",
                "replayed",
                "replay_failed",
                "discarded",
                name="dlq_message_status",
                native_enum=False,
                create_constraint=True,
                length=20,
            ),
            nullable=False,
            server_default="registered",
        ),
        sa.Column("replay_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("last_replayed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("discarded_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("discarded_by_user_id", sa.UUID(), nullable=True),
        sa.Column("discard_reason", sa.String(length=300), nullable=True),
        sa.Column(
            "quarantined_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.Column(
            "registered_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.CheckConstraint(
            "original_partition >= 0 AND original_offset >= 0",
            name="ck_dlq_messages_origin_coordinates_non_negative",
        ),
        sa.CheckConstraint(
            "payload_size >= 0 AND error_type IS NOT NULL",
            name="ck_dlq_messages_payload_and_error_valid",
        ),
        sa.CheckConstraint(
            "payload_stored = false OR payload IS NOT NULL",
            name="ck_dlq_messages_stored_payload_present",
        ),
        sa.CheckConstraint(
            "replay_count >= 0",
            name="ck_dlq_messages_replay_count_non_negative",
        ),
        sa.ForeignKeyConstraint(
            ["discarded_by_user_id"],
            ["users.id"],
            name="fk_dlq_messages_discarded_by_user_id_users",
            ondelete="SET NULL",
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint(
            "consumer_group",
            "original_topic",
            "original_partition",
            "original_offset",
            name="uq_dlq_messages_origin",
        ),
    )
    op.create_index(
        "ix_dlq_messages_consumer_status",
        "dlq_messages",
        ["consumer", "status", "quarantined_at"],
    )
    op.create_index(
        "ix_dlq_messages_category_quarantined",
        "dlq_messages",
        ["failure_category", "quarantined_at"],
    )
    op.create_index("ix_dlq_messages_event_id", "dlq_messages", ["event_id"])
    op.create_index("ix_dlq_messages_vehicle_id", "dlq_messages", ["vehicle_id"])
    op.create_index("ix_dlq_messages_quarantined_at", "dlq_messages", ["quarantined_at"])
    op.create_index(
        "ix_dlq_messages_dlq_coordinates",
        "dlq_messages",
        ["dlq_topic", "dlq_partition", "dlq_offset"],
    )
    op.create_index(
        "ix_dlq_messages_payload_retention",
        "dlq_messages",
        ["payload_purged_at", "quarantined_at"],
    )

    op.create_table(
        "dlq_replays",
        sa.Column("id", sa.UUID(), nullable=False),
        sa.Column("message_id", sa.UUID(), nullable=False),
        sa.Column("idempotency_key", sa.String(length=128), nullable=False),
        sa.Column(
            "status",
            sa.Enum(
                "requested",
                "publishing",
                "published",
                "processing",
                "completed",
                "failed",
                "cancelled",
                name="dlq_replay_status",
                native_enum=False,
                create_constraint=True,
                length=16,
            ),
            nullable=False,
            server_default="requested",
        ),
        sa.Column("target_topic", sa.String(length=249), nullable=False),
        sa.Column("partition_key", sa.String(length=128), nullable=True),
        sa.Column("payload_sha256", sa.String(length=64), nullable=True),
        sa.Column("reason", sa.String(length=500), nullable=True),
        sa.Column("requested_by_user_id", sa.UUID(), nullable=True),
        sa.Column("requested_by_label", sa.String(length=128), nullable=True),
        sa.Column("attempts", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("max_attempts", sa.Integer(), nullable=False),
        sa.Column("not_before", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "cancel_requested",
            sa.Boolean(),
            nullable=False,
            server_default=sa.text("false"),
        ),
        sa.Column("locked_by", sa.String(length=128), nullable=True),
        sa.Column("lease_expires_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("heartbeat_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("published_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("completed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("finished_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("error_code", sa.String(length=64), nullable=True),
        sa.Column("error_message", sa.String(length=500), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.CheckConstraint("attempts >= 0", name="ck_dlq_replays_attempts_non_negative"),
        sa.CheckConstraint("max_attempts >= 1", name="ck_dlq_replays_max_attempts_positive"),
        sa.CheckConstraint(
            "status <> 'publishing' OR (locked_by IS NOT NULL AND lease_expires_at IS NOT NULL)",
            name="ck_dlq_replays_publishing_has_lease",
        ),
        sa.ForeignKeyConstraint(
            ["message_id"],
            ["dlq_messages.id"],
            name="fk_dlq_replays_message_id_dlq_messages",
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["requested_by_user_id"],
            ["users.id"],
            name="fk_dlq_replays_requested_by_user_id_users",
            ondelete="SET NULL",
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint(
            "message_id",
            "idempotency_key",
            name="uq_dlq_replays_idempotency",
        ),
    )
    op.create_index(
        "ix_dlq_replays_status_created",
        "dlq_replays",
        ["status", "created_at"],
    )
    op.create_index(
        "ix_dlq_replays_message_created",
        "dlq_replays",
        ["message_id", "created_at"],
    )
    op.create_index(
        "ix_dlq_replays_requested_by",
        "dlq_replays",
        ["requested_by_user_id", "created_at"],
    )
    op.create_index(
        "uq_dlq_replays_active_message",
        "dlq_replays",
        ["message_id"],
        unique=True,
        postgresql_where=sa.text("status IN ('requested', 'publishing', 'processing')"),
    )


def downgrade() -> None:
    op.drop_index("uq_dlq_replays_active_message", table_name="dlq_replays")
    op.drop_index("ix_dlq_replays_requested_by", table_name="dlq_replays")
    op.drop_index("ix_dlq_replays_message_created", table_name="dlq_replays")
    op.drop_index("ix_dlq_replays_status_created", table_name="dlq_replays")
    op.drop_table("dlq_replays")
    op.drop_index("ix_dlq_messages_payload_retention", table_name="dlq_messages")
    op.drop_index("ix_dlq_messages_dlq_coordinates", table_name="dlq_messages")
    op.drop_index("ix_dlq_messages_quarantined_at", table_name="dlq_messages")
    op.drop_index("ix_dlq_messages_vehicle_id", table_name="dlq_messages")
    op.drop_index("ix_dlq_messages_event_id", table_name="dlq_messages")
    op.drop_index("ix_dlq_messages_category_quarantined", table_name="dlq_messages")
    op.drop_index("ix_dlq_messages_consumer_status", table_name="dlq_messages")
    op.drop_table("dlq_messages")
