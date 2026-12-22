"""device identity: per-device credentials bound to one vehicle

Revision ID: b8d4f2c6e913
Revises: a7c3e9d51f02
Create Date: 2026-12-16 11:24:49.845996

Additive only: one new, empty table. No existing table is rewritten or
locked beyond the brief catalogue locks taken by the foreign keys on
``vehicles`` and ``users`` (``CREATE TABLE ... REFERENCES`` takes ``SHARE ROW
EXCLUSIVE`` on the referenced tables; ``lock_timeout`` makes the migration fail
fast instead of queueing behind a long transaction).

Only the SHA-256 digest of each device secret is stored. Downgrade drops the
table: every issued device credential stops working, and devices must be
re-enrolled after a later re-upgrade. Audit events of the credential lifecycle
live in ``audit_events`` and survive the downgrade.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "b8d4f2c6e913"
down_revision: str | Sequence[str] | None = "a7c3e9d51f02"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.create_table(
        "device_credentials",
        sa.Column("id", sa.UUID(), nullable=False),
        sa.Column("vehicle_id", sa.UUID(), nullable=False),
        sa.Column("key_id", sa.String(length=16), nullable=False),
        sa.Column("secret_hash", sa.String(length=64), nullable=False),
        sa.Column("label", sa.String(length=100), nullable=True),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        sa.Column("created_by_user_id", sa.UUID(), nullable=True),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("last_used_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("revoked_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("revoked_by_user_id", sa.UUID(), nullable=True),
        sa.Column("revocation_reason", sa.String(length=200), nullable=True),
        sa.Column("replaced_by_id", sa.UUID(), nullable=True),
        sa.CheckConstraint(
            "char_length(secret_hash) = 64",
            name=op.f("ck_device_credentials_secret_hash_is_sha256"),
        ),
        sa.CheckConstraint(
            "expires_at > created_at",
            name=op.f("ck_device_credentials_expiry_after_creation"),
        ),
        sa.ForeignKeyConstraint(
            ["created_by_user_id"],
            ["users.id"],
            name=op.f("fk_device_credentials_created_by_user_id_users"),
            ondelete="SET NULL",
        ),
        sa.ForeignKeyConstraint(
            ["replaced_by_id"],
            ["device_credentials.id"],
            name=op.f("fk_device_credentials_replaced_by_id_device_credentials"),
            ondelete="SET NULL",
        ),
        sa.ForeignKeyConstraint(
            ["revoked_by_user_id"],
            ["users.id"],
            name=op.f("fk_device_credentials_revoked_by_user_id_users"),
            ondelete="SET NULL",
        ),
        sa.ForeignKeyConstraint(
            ["vehicle_id"],
            ["vehicles.id"],
            name=op.f("fk_device_credentials_vehicle_id_vehicles"),
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_device_credentials")),
        sa.UniqueConstraint("key_id", name=op.f("uq_device_credentials_key_id")),
    )
    op.create_index(
        "ix_device_credentials_vehicle_id", "device_credentials", ["vehicle_id"], unique=False
    )


def downgrade() -> None:
    op.drop_index("ix_device_credentials_vehicle_id", table_name="device_credentials")
    op.drop_table("device_credentials")
