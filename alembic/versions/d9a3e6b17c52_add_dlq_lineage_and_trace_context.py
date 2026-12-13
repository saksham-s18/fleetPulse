"""add DLQ replay lineage, stored trace context and normalized constraint names

Revision ID: d9a3e6b17c52
Revises: c8f2a1d90e44
Create Date: 2026-12-13 09:00:00.000000

Additive only:

- ``dlq_messages.replay_of_message_id`` / ``replay_id`` link a record that failed
  *again* after a controlled replay to the quarantine and replay it came from
  (``ON DELETE SET NULL``: retention of the older row keeps the newer one);
- ``trace_parent`` (W3C ``traceparent``) on ``dlq_messages``, ``dlq_replays`` and
  ``replay_jobs`` carries a trace across the asynchronous API -> worker hand-off.

It also renames nine CHECK constraints that revisions ``b7e3c9f14d20`` and
``c8f2a1d90e44`` created with a doubled prefix (the explicit name was prefixed
again by the metadata naming convention, e.g.
``ck_dlq_messages_ck_dlq_messages_attempts_positive``). Renaming a constraint is
a catalog-only change: no table rewrite, no re-validation, no lock beyond a
brief ACCESS EXCLUSIVE on the catalog entry. The rename is guarded, so a database
whose constraints already carry the conventional name is left untouched.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "d9a3e6b17c52"
down_revision: str | Sequence[str] | None = "c8f2a1d90e44"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

#: (table, short name) of the constraints created with a doubled prefix.
_DOUBLED_CHECKS: tuple[tuple[str, str], ...] = (
    ("dlq_messages", "origin_coordinates_non_negative"),
    ("dlq_messages", "payload_and_error_valid"),
    ("dlq_messages", "stored_payload_present"),
    ("dlq_messages", "replay_count_non_negative"),
    ("dlq_messages", "attempts_positive"),
    ("dlq_messages", "failure_count_positive"),
    ("dlq_replays", "attempts_non_negative"),
    ("dlq_replays", "max_attempts_positive"),
    ("dlq_replays", "publishing_has_lease"),
)


def _rename_constraint(table: str, old: str, new: str) -> None:
    op.execute(
        sa.text(
            f"""
            DO $$
            BEGIN
                IF EXISTS (
                    SELECT 1 FROM pg_constraint
                    WHERE conrelid = '{table}'::regclass AND conname = '{old}'
                ) AND NOT EXISTS (
                    SELECT 1 FROM pg_constraint
                    WHERE conrelid = '{table}'::regclass AND conname = '{new}'
                ) THEN
                    ALTER TABLE {table} RENAME CONSTRAINT "{old}" TO "{new}";
                END IF;
            END
            $$;
            """
        )
    )


def upgrade() -> None:
    for table, name in _DOUBLED_CHECKS:
        _rename_constraint(table, f"ck_{table}_ck_{table}_{name}", f"ck_{table}_{name}")

    op.add_column(
        "dlq_messages",
        sa.Column("replay_of_message_id", sa.UUID(), nullable=True),
    )
    op.add_column("dlq_messages", sa.Column("replay_id", sa.UUID(), nullable=True))
    op.add_column("dlq_messages", sa.Column("trace_parent", sa.String(length=55), nullable=True))
    op.create_foreign_key(
        "fk_dlq_messages_replay_of_message_id_dlq_messages",
        "dlq_messages",
        "dlq_messages",
        ["replay_of_message_id"],
        ["id"],
        ondelete="SET NULL",
    )
    op.create_foreign_key(
        "fk_dlq_messages_replay_id_dlq_replays",
        "dlq_messages",
        "dlq_replays",
        ["replay_id"],
        ["id"],
        ondelete="SET NULL",
    )
    op.create_index(
        "ix_dlq_messages_replay_id",
        "dlq_messages",
        ["replay_id"],
        postgresql_where=sa.text("replay_id IS NOT NULL"),
    )
    op.create_index(
        "ix_dlq_messages_replay_of_message_id",
        "dlq_messages",
        ["replay_of_message_id"],
        postgresql_where=sa.text("replay_of_message_id IS NOT NULL"),
    )
    op.add_column("dlq_replays", sa.Column("trace_parent", sa.String(length=55), nullable=True))
    op.add_column("replay_jobs", sa.Column("trace_parent", sa.String(length=55), nullable=True))


def downgrade() -> None:
    op.drop_column("replay_jobs", "trace_parent")
    op.drop_column("dlq_replays", "trace_parent")
    op.drop_index("ix_dlq_messages_replay_of_message_id", table_name="dlq_messages")
    op.drop_index("ix_dlq_messages_replay_id", table_name="dlq_messages")
    op.drop_constraint("fk_dlq_messages_replay_id_dlq_replays", "dlq_messages", type_="foreignkey")
    op.drop_constraint(
        "fk_dlq_messages_replay_of_message_id_dlq_messages", "dlq_messages", type_="foreignkey"
    )
    op.drop_column("dlq_messages", "trace_parent")
    op.drop_column("dlq_messages", "replay_id")
    op.drop_column("dlq_messages", "replay_of_message_id")

    for table, name in _DOUBLED_CHECKS:
        _rename_constraint(table, f"ck_{table}_{name}", f"ck_{table}_ck_{table}_{name}")
