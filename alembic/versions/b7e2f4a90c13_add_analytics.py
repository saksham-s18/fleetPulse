"""analytics: status history, scheduled reports, reporting indexes

Revision ID: b7e2f4a90c13
Revises: a4d9c1e7b256
Create Date: 2026-12-24 18:00:00.000000

Additive only; no existing row is changed:

* ``status_changes``: when shipments and vehicles changed status. Filled from
  the audit log as far as that reaches (``backfilled``); the application records
  every later change. Changes made by the previous application version while a
  rolling deployment is in progress are not recorded;
* ``report_schedules``, ``report_recipients`` and ``report_runs``;
* two indexes on ``shipments`` for reporting by delivery time and by deadline;
* the notification category ``report`` becomes a valid value.

Lock note: building the indexes on ``shipments`` blocks writes to that table for
as long as reading it once takes. On a large table create them first, with
``CREATE INDEX CONCURRENTLY`` under the same names: the upgrade then keeps them.
``lock_timeout`` makes a blocked upgrade fail instead of queueing.

Downgrade refuses, without changing anything, while there is recorded history,
a schedule or a notification that the previous schema cannot hold. Backfilled
history is not a reason to refuse: upgrading again recreates it.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "b7e2f4a90c13"
down_revision: str | Sequence[str] | None = "a4d9c1e7b256"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

DEFAULT_ORGANIZATION_ID = "00000000-0000-4000-8000-000000000001"
CATEGORIES = ("shipment", "vehicle", "device", "maintenance", "driver", "security")
REPORTS = (
    "fleet_utilization",
    "driver_performance",
    "shipment_delivery",
    "delay_analysis",
    "route_performance",
)
NEW_TABLES = ("report_runs", "report_recipients", "report_schedules", "status_changes")

#: The audit log names the new status only; the previous one is the new status
#: of the change before it. An assignment is recorded as its own action.
BACKFILL = """
INSERT INTO status_changes
    (id, organization_id, {subject}_id, from_status, to_status, changed_at, backfilled)
SELECT gen_random_uuid(), organization_id, id,
       lag(status) OVER (PARTITION BY id ORDER BY occurred_at, event_id),
       status, occurred_at, true
FROM (
    SELECT s.organization_id, s.id, a.id AS event_id, a.occurred_at,
           {status} AS status
    FROM audit_events a
    JOIN {subject}s s ON s.id::text = {reference}
    WHERE a.action IN ({actions}) AND a.outcome = 'success'
) known
WHERE status IN ({statuses})
"""


def _enum(name: str, values: Sequence[str], length: int = 16) -> sa.Enum:
    return sa.Enum(*values, name=name, native_enum=False, create_constraint=True, length=length)


def _time(name: str, *, nullable: bool = True, now: bool = False) -> sa.Column:
    return sa.Column(
        name,
        sa.DateTime(timezone=True),
        server_default=sa.func.now() if now else None,
        nullable=nullable,
    )


def _flag(name: str) -> sa.Column:
    return sa.Column(name, sa.Boolean(), server_default=sa.text("false"), nullable=False)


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


def _own(table: str, subject: str, target: str) -> sa.ForeignKeyConstraint:
    """The referenced row belongs to the same organization."""
    return sa.ForeignKeyConstraint(
        ["organization_id", f"{subject}_id"],
        [f"{target}.organization_id", f"{target}.id"],
        name=f"fk_{table}_org_{subject}",
        ondelete="CASCADE",
    )


def _allow_categories(values: Sequence[str]) -> None:
    allowed = ", ".join(f"'{value}'" for value in values)
    for table, name in (
        ("notifications", "ck_notifications_notification_category"),
        ("notification_preferences", "ck_notification_preferences_preference_category"),
    ):
        op.drop_constraint(op.f(name), table, type_="check")
        op.create_check_constraint(op.f(name), table, f"category IN ({allowed})")


def _backfill() -> None:
    op.execute(
        BACKFILL.format(
            subject="shipment",
            status="CASE a.action WHEN 'assignment.create' THEN 'assigned' "
            "ELSE a.details ->> 'status' END",
            reference="CASE a.action WHEN 'assignment.create' THEN a.details ->> 'shipment_id' "
            "ELSE a.resource_id END",
            actions="'shipment.status', 'assignment.create'",
            statuses="'created', 'assigned', 'in_transit', 'delivered', 'cancelled'",
        )
    )
    op.execute(
        BACKFILL.format(
            subject="vehicle",
            status="CASE a.action WHEN 'vehicle.deactivate' THEN 'inactive' "
            "ELSE a.details ->> 'status' END",
            reference="a.resource_id",
            actions="'vehicle.status', 'vehicle.deactivate'",
            statuses="'active', 'inactive', 'maintenance'",
        )
    )


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")

    op.create_table(
        "status_changes",
        *_owned("status_changes"),
        sa.Column("vehicle_id", sa.UUID(), nullable=True),
        sa.Column("shipment_id", sa.UUID(), nullable=True),
        sa.Column("from_status", sa.String(length=32), nullable=True),
        sa.Column("to_status", sa.String(length=32), nullable=False),
        _time("changed_at", nullable=False),
        _flag("backfilled"),
        _own("status_changes", "vehicle", "vehicles"),
        _own("status_changes", "shipment", "shipments"),
        sa.CheckConstraint(
            "(vehicle_id IS NULL) <> (shipment_id IS NULL)",
            name=op.f("ck_status_changes_one_subject"),
        ),
    )
    _backfill()
    op.create_index(
        "ix_status_changes_org_changed_at", "status_changes", ["organization_id", "changed_at"]
    )
    for subject in ("vehicle", "shipment"):
        op.create_index(
            f"ix_status_changes_{subject}",
            "status_changes",
            [f"{subject}_id", "changed_at"],
            postgresql_where=sa.text(f"{subject}_id IS NOT NULL"),
        )

    op.create_index(
        "ix_shipments_org_delivered_at",
        "shipments",
        ["organization_id", "delivered_at"],
        postgresql_where=sa.text("delivered_at IS NOT NULL"),
        if_not_exists=True,
    )
    op.create_index(
        "ix_shipments_org_deadline",
        "shipments",
        ["organization_id", sa.text("COALESCE(latest_delivery_at, expected_delivery_at)")],
        if_not_exists=True,
    )

    op.create_table(
        "report_schedules",
        *_owned("report_schedules"),
        sa.Column("name", sa.String(length=120), nullable=False),
        sa.Column("report", _enum("report_kind", REPORTS, 32), nullable=False),
        sa.Column(
            "frequency",
            _enum("report_frequency", ("daily", "weekly", "monthly")),
            nullable=False,
        ),
        sa.Column("hour", sa.SmallInteger(), nullable=False),
        _flag("enabled"),
        _flag("email"),
        _time("next_run_at"),
        sa.Column("created_by_user_id", sa.UUID(), nullable=True),
        _time("created_at", nullable=False, now=True),
        _time("updated_at", nullable=False, now=True),
        sa.ForeignKeyConstraint(
            ["created_by_user_id"],
            ["users.id"],
            name="fk_report_schedules_created_by_user_id_users",
            ondelete="SET NULL",
        ),
        sa.UniqueConstraint("organization_id", "id", name="uq_report_schedules_org_id"),
        sa.CheckConstraint("hour BETWEEN 0 AND 23", name=op.f("ck_report_schedules_hour_of_day")),
        sa.CheckConstraint(
            "enabled = (next_run_at IS NOT NULL)",
            name=op.f("ck_report_schedules_enabled_has_next_run"),
        ),
    )
    op.create_index(
        "ix_report_schedules_due",
        "report_schedules",
        ["next_run_at"],
        postgresql_where=sa.text("enabled"),
    )

    op.create_table(
        "report_recipients",
        *_owned("report_recipients"),
        sa.Column("schedule_id", sa.UUID(), nullable=False),
        sa.Column("user_id", sa.UUID(), nullable=False),
        _own("report_recipients", "schedule", "report_schedules"),
        sa.ForeignKeyConstraint(
            ["user_id"],
            ["users.id"],
            name="fk_report_recipients_user_id_users",
            ondelete="CASCADE",
        ),
        sa.UniqueConstraint("schedule_id", "user_id", name="uq_report_recipients_member"),
    )
    op.create_index("ix_report_recipients_user_id", "report_recipients", ["user_id"])

    op.create_table(
        "report_runs",
        *_owned("report_runs"),
        sa.Column("schedule_id", sa.UUID(), nullable=False),
        sa.Column("report", _enum("report_run_kind", REPORTS, 32), nullable=False),
        sa.Column("first_day", sa.Date(), nullable=False),
        sa.Column("last_day", sa.Date(), nullable=False),
        sa.Column("timezone", sa.String(length=64), nullable=False),
        sa.Column(
            "status",
            _enum("report_run_status", ("pending", "running", "succeeded", "failed")),
            server_default="pending",
            nullable=False,
        ),
        sa.Column("attempts", sa.Integer(), server_default=sa.text("0"), nullable=False),
        _time("next_attempt_at", nullable=False, now=True),
        sa.Column("locked_by", sa.String(length=128), nullable=True),
        _time("lease_expires_at"),
        sa.Column("last_error", sa.String(length=64), nullable=True),
        sa.Column("row_count", sa.Integer(), nullable=True),
        sa.Column("content", sa.LargeBinary(), nullable=True),
        _time("created_at", nullable=False, now=True),
        _time("finished_at"),
        _own("report_runs", "schedule", "report_schedules"),
        sa.UniqueConstraint("schedule_id", "first_day", "last_day", name="uq_report_runs_period"),
        sa.CheckConstraint("first_day <= last_day", name=op.f("ck_report_runs_period_order")),
        sa.CheckConstraint(
            "(status = 'running') = (locked_by IS NOT NULL AND lease_expires_at IS NOT NULL)",
            name=op.f("ck_report_runs_running_has_lease"),
        ),
        sa.CheckConstraint(
            "(status = 'succeeded') = (content IS NOT NULL AND row_count IS NOT NULL)",
            name=op.f("ck_report_runs_succeeded_has_content"),
        ),
        sa.CheckConstraint(
            "(status IN ('succeeded', 'failed')) = (finished_at IS NOT NULL)",
            name=op.f("ck_report_runs_finished_time"),
        ),
    )
    op.create_index(
        "ix_report_runs_due",
        "report_runs",
        ["next_attempt_at"],
        postgresql_where=sa.text("status IN ('pending', 'running')"),
    )
    op.create_index(
        "ix_report_runs_org_created_at", "report_runs", ["organization_id", "created_at"]
    )
    op.create_index("ix_report_runs_finished_at", "report_runs", ["finished_at"])

    _allow_categories((*CATEGORIES, "report"))


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    bind = op.get_bind()
    queries = {
        "status_changes": "SELECT count(*) FROM status_changes WHERE NOT backfilled",
        "report_schedules": "SELECT count(*) FROM report_schedules",
        "notifications": "SELECT count(*) FROM notifications WHERE category = 'report'",
        "notification_preferences": (
            "SELECT count(*) FROM notification_preferences WHERE category = 'report'"
        ),
    }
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
    _allow_categories(CATEGORIES)
    op.drop_index("ix_shipments_org_deadline", table_name="shipments")
    op.drop_index("ix_shipments_org_delivered_at", table_name="shipments")
    for table in NEW_TABLES:
        op.drop_table(table)
