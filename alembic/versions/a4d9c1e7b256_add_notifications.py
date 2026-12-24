"""notifications: event queue columns, notifications, deliveries, preferences

Revision ID: a4d9c1e7b256
Revises: f2b6d8e04a31
Create Date: 2026-12-24 09:00:00.000000

Additive only; no existing row is rewritten:

* ``intelligence_events`` gains its owner (nullable) and the two columns that
  make it the queue of the notification worker. ``notification_pending`` is
  false for every existing row and for rows written by the previous application
  version, so upgrading never sends notifications about the past;
* new tables ``notifications``, ``notification_deliveries`` and
  ``notification_preferences``;
* ``organization_invitations.email_token_hash`` (nullable) for invitations sent
  by e-mail. Tokens issued before keep working;
* the retention policy ``notifications`` becomes a valid value.

Lock note: every column has a constant default or none, so no table is
rewritten. Validating the new foreign key and building
``ix_intelligence_events_notification_queue`` read ``intelligence_events`` once,
blocking writes to it for that long. On a large table create the index first,
with ``CREATE INDEX CONCURRENTLY`` under the same name after adding the columns
by hand, or upgrade while the evaluation worker is stopped (Kafka keeps its
events). ``lock_timeout`` makes a blocked upgrade fail instead of queueing.

Downgrade refuses, without changing anything, while notifications, deliveries,
preferences or their retention history exist.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "a4d9c1e7b256"
down_revision: str | Sequence[str] | None = "f2b6d8e04a31"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

DEFAULT_ORGANIZATION_ID = "00000000-0000-4000-8000-000000000001"
CATEGORIES = ("shipment", "vehicle", "device", "maintenance", "driver", "security")
SEVERITIES = ("info", "warning", "critical")
DELIVERY_STATUSES = ("pending", "sending", "accepted", "failed", "dead", "suppressed")
RETENTION_POLICIES = (
    "gps_telemetry",
    "alerts",
    "audit_events",
    "dlq_messages",
    "replay_jobs",
    "retention_runs",
)
NEW_TABLES = ("notification_deliveries", "notification_preferences", "notifications")


def _enum(name: str, values: Sequence[str]) -> sa.Enum:
    return sa.Enum(*values, name=name, native_enum=False, create_constraint=True, length=16)


def _time(name: str, *, nullable: bool = True, now: bool = False) -> sa.Column:
    return sa.Column(
        name,
        sa.DateTime(timezone=True),
        server_default=sa.func.now() if now else None,
        nullable=nullable,
    )


def _owned(table: str) -> list[sa.schema.SchemaItem]:
    return [
        sa.Column("id", sa.UUID(), nullable=False),
        sa.Column(
            "organization_id",
            sa.UUID(),
            server_default=sa.text(f"'{DEFAULT_ORGANIZATION_ID}'::uuid"),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("id", name=f"pk_{table}"),
        sa.ForeignKeyConstraint(
            ["organization_id"],
            ["organizations.id"],
            name=f"fk_{table}_organization_id_organizations",
            ondelete="RESTRICT",
        ),
    ]


def _user(table: str) -> list[sa.schema.SchemaItem]:
    return [
        sa.Column("user_id", sa.UUID(), nullable=False),
        sa.ForeignKeyConstraint(
            ["user_id"], ["users.id"], name=f"fk_{table}_user_id_users", ondelete="CASCADE"
        ),
    ]


def _allow_retention_policies(values: Sequence[str]) -> None:
    name = "ck_retention_run_policies_retention_policy_name"
    op.drop_constraint(op.f(name), "retention_run_policies", type_="check")
    allowed = ", ".join(f"'{value}'" for value in values)
    op.create_check_constraint(op.f(name), "retention_run_policies", f"policy IN ({allowed})")


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")

    op.add_column("intelligence_events", sa.Column("organization_id", sa.UUID(), nullable=True))
    op.add_column(
        "intelligence_events",
        sa.Column(
            "notification_pending", sa.Boolean(), server_default=sa.text("false"), nullable=False
        ),
    )
    op.add_column(
        "intelligence_events",
        sa.Column(
            "notification_attempts", sa.Integer(), server_default=sa.text("0"), nullable=False
        ),
    )
    op.create_foreign_key(
        "fk_intelligence_events_organization_id_organizations",
        "intelligence_events",
        "organizations",
        ["organization_id"],
        ["id"],
        ondelete="RESTRICT",
    )
    op.create_index(
        "ix_intelligence_events_notification_queue",
        "intelligence_events",
        ["notification_attempts", "created_at"],
        postgresql_where=sa.text("notification_pending"),
        if_not_exists=True,
    )

    op.add_column(
        "organization_invitations",
        sa.Column("email_token_hash", sa.String(length=64), nullable=True),
    )
    op.create_unique_constraint(
        "uq_organization_invitations_email_token_hash",
        "organization_invitations",
        ["email_token_hash"],
    )
    op.create_check_constraint(
        "email_token_hash_is_sha256",
        "organization_invitations",
        "char_length(email_token_hash) = 64",
    )

    op.create_table(
        "notifications",
        *_owned("notifications"),
        *_user("notifications"),
        sa.Column("event_id", sa.UUID(), nullable=False),
        sa.Column("event_type", sa.String(length=40), nullable=False),
        sa.Column("category", _enum("notification_category", CATEGORIES), nullable=False),
        sa.Column("severity", _enum("notification_severity", SEVERITIES), nullable=False),
        sa.Column("title", sa.String(length=200), nullable=False),
        sa.Column("body", sa.String(length=1000), nullable=False),
        sa.Column(
            "subject",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'{}'::jsonb"),
            nullable=False,
        ),
        sa.Column("in_app", sa.Boolean(), server_default=sa.text("true"), nullable=False),
        sa.Column("correlation_id", sa.String(length=100), nullable=True),
        _time("occurred_at", nullable=False),
        _time("created_at", nullable=False, now=True),
        _time("read_at"),
        sa.UniqueConstraint("event_id", "user_id", name="uq_notifications_event_recipient"),
        sa.UniqueConstraint("organization_id", "id", name="uq_notifications_org_id"),
    )
    op.create_index(
        "ix_notifications_inbox", "notifications", ["organization_id", "user_id", "created_at"]
    )
    op.create_index(
        "ix_notifications_unread",
        "notifications",
        ["organization_id", "user_id"],
        postgresql_where=sa.text("read_at IS NULL AND in_app"),
    )
    op.create_index("ix_notifications_created_at", "notifications", ["created_at", "id"])
    op.create_index("ix_notifications_user_id", "notifications", ["user_id"])

    op.create_table(
        "notification_deliveries",
        *_owned("notification_deliveries"),
        sa.Column("notification_id", sa.UUID(), nullable=True),
        sa.Column("invitation_id", sa.UUID(), nullable=True),
        sa.Column("channel", _enum("notification_channel", ("email",)), nullable=False),
        sa.Column(
            "status",
            _enum("delivery_status", DELIVERY_STATUSES),
            server_default="pending",
            nullable=False,
        ),
        sa.Column("attempts", sa.Integer(), server_default=sa.text("0"), nullable=False),
        _time("next_attempt_at", nullable=False, now=True),
        sa.Column("locked_by", sa.String(length=128), nullable=True),
        _time("lease_expires_at"),
        sa.Column("last_error", sa.String(length=64), nullable=True),
        sa.Column("provider", sa.String(length=32), nullable=True),
        _time("accepted_at"),
        _time("created_at", nullable=False, now=True),
        _time("updated_at", nullable=False, now=True),
        sa.ForeignKeyConstraint(
            ["organization_id", "notification_id"],
            ["notifications.organization_id", "notifications.id"],
            name="fk_notification_deliveries_org_notification",
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["invitation_id"],
            ["organization_invitations.id"],
            name="fk_notification_deliveries_invitation",
            ondelete="CASCADE",
        ),
        sa.UniqueConstraint(
            "notification_id", "channel", name="uq_notification_deliveries_channel"
        ),
        sa.CheckConstraint(
            "(notification_id IS NULL) <> (invitation_id IS NULL)",
            name=op.f("ck_notification_deliveries_one_subject"),
        ),
        sa.CheckConstraint(
            "(status = 'sending') = (locked_by IS NOT NULL AND lease_expires_at IS NOT NULL)",
            name=op.f("ck_notification_deliveries_sending_has_lease"),
        ),
        sa.CheckConstraint(
            "(status = 'accepted') = (accepted_at IS NOT NULL)",
            name=op.f("ck_notification_deliveries_accepted_time"),
        ),
    )
    op.create_index(
        "ix_notification_deliveries_failed",
        "notification_deliveries",
        ["organization_id", "created_at"],
        postgresql_where=sa.text("status IN ('failed', 'dead')"),
    )
    op.create_index(
        "ix_notification_deliveries_due",
        "notification_deliveries",
        ["next_attempt_at"],
        postgresql_where=sa.text("status IN ('pending', 'sending')"),
    )
    op.create_index(
        "ix_notification_deliveries_org_created_at",
        "notification_deliveries",
        ["organization_id", "created_at"],
    )
    op.create_index(
        "ix_notification_deliveries_invitation_id", "notification_deliveries", ["invitation_id"]
    )

    op.create_table(
        "notification_preferences",
        *_owned("notification_preferences"),
        *_user("notification_preferences"),
        sa.Column("category", _enum("preference_category", CATEGORIES), nullable=False),
        sa.Column("in_app", sa.Boolean(), nullable=False),
        sa.Column(
            "in_app_min_severity", _enum("preference_in_app_severity", SEVERITIES), nullable=False
        ),
        sa.Column("email", sa.Boolean(), nullable=False),
        sa.Column(
            "email_min_severity", _enum("preference_email_severity", SEVERITIES), nullable=False
        ),
        _time("updated_at", nullable=False, now=True),
        sa.UniqueConstraint(
            "organization_id", "user_id", "category", name="uq_notification_preferences_choice"
        ),
    )
    op.create_index("ix_notification_preferences_user_id", "notification_preferences", ["user_id"])

    _allow_retention_policies((*RETENTION_POLICIES, "notifications"))


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    bind = op.get_bind()
    queries = {table: f"SELECT count(*) FROM {table}" for table in NEW_TABLES}
    queries["retention_run_policies"] = (
        "SELECT count(*) FROM retention_run_policies WHERE policy = 'notifications'"
    )
    used = {
        table: count
        for table, query in queries.items()
        if (count := bind.execute(sa.text(query)).scalar_one())
    }
    if used:
        raise RuntimeError(
            f"Cannot downgrade: rows exist in {used} and the previous schema cannot hold them. "
            "Export and delete them deliberately first."
        )
    _allow_retention_policies(RETENTION_POLICIES)
    for table in NEW_TABLES:
        op.drop_table(table)
    # Dropping a column drops the constraints that use only that column.
    op.drop_column("organization_invitations", "email_token_hash")
    op.drop_index("ix_intelligence_events_notification_queue", table_name="intelligence_events")
    for column in ("notification_attempts", "notification_pending", "organization_id"):
        op.drop_column("intelligence_events", column)
