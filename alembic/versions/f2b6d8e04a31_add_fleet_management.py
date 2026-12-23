"""fleet management: devices, driver pairings, maintenance, profile fields

Revision ID: f2b6d8e04a31
Revises: e1a5c7d93f20
Create Date: 2026-12-23 11:00:00.000000

Additive only; no existing row is rewritten:

* vehicles gain nullable capacity and fuel type; drivers gain nullable contact
  and licence metadata and an availability (constant default ``available``);
* new tables ``devices``, ``driver_vehicle_assignments`` and
  ``maintenance_records``, with composite foreign keys that keep references
  inside one organization;
* ``device_credentials.device_id`` (nullable) links a credential to a
  registered device. Existing credentials and the free-text
  ``vehicles.device_id`` stay exactly as they are: devices are not guessed from
  them, they are registered when an operator does so;
* three partial expression indexes on ``audit_events`` for activity histories.

Lock note: as for the previous revision. Unlike its indexes, the
``ix_audit_events_about_*`` ones can be created before the upgrade, with
``CREATE INDEX CONCURRENTLY`` under the same names; they are then skipped.

Downgrade refuses, without changing anything, while devices, driver pairings or
maintenance records exist, because dropping their tables would lose history.
The added profile columns are dropped with their values.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "f2b6d8e04a31"
down_revision: str | Sequence[str] | None = "e1a5c7d93f20"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

DEFAULT_ORGANIZATION_ID = "00000000-0000-4000-8000-000000000001"
NEW_TABLES = ("maintenance_records", "driver_vehicle_assignments", "devices")
AUDIT_SUBJECTS = ("vehicle", "driver", "device")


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
    """The primary key, owner column and constraints every new table shares."""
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
        sa.ForeignKeyConstraint(
            ["organization_id", "vehicle_id"],
            ["vehicles.organization_id", "vehicles.id"],
            name=f"fk_{table}_org_vehicle",
            ondelete="RESTRICT",
        ),
    ]


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.add_column("vehicles", sa.Column("capacity_kg", sa.Float(), nullable=True))
    op.add_column("vehicles", sa.Column("capacity_volume_m3", sa.Float(), nullable=True))
    op.add_column("vehicles", sa.Column("fuel_type", sa.String(length=16), nullable=True))
    op.create_check_constraint("capacity_kg_non_negative", "vehicles", "capacity_kg >= 0")
    op.create_check_constraint(
        "capacity_volume_non_negative", "vehicles", "capacity_volume_m3 >= 0"
    )
    op.create_check_constraint(
        "fuel_type",
        "vehicles",
        "fuel_type IN ('diesel', 'petrol', 'electric', 'hybrid', 'cng', 'lpg', 'hydrogen')",
    )

    op.add_column("drivers", sa.Column("email", sa.String(length=320), nullable=True))
    op.add_column("drivers", sa.Column("license_class", sa.String(length=32), nullable=True))
    op.add_column(
        "drivers", sa.Column("license_issuing_country", sa.String(length=2), nullable=True)
    )
    op.add_column("drivers", sa.Column("license_expires_on", sa.Date(), nullable=True))
    op.add_column(
        "drivers",
        sa.Column("availability", sa.String(length=16), server_default="available", nullable=False),
    )
    op.create_check_constraint(
        "driver_availability", "drivers", "availability IN ('available', 'off_duty', 'on_leave')"
    )
    op.create_index(
        "ix_drivers_org_license_expires_on", "drivers", ["organization_id", "license_expires_on"]
    )

    op.create_table(
        "devices",
        *_owned("devices"),
        sa.Column("serial_number", sa.String(length=100), nullable=False),
        sa.Column("label", sa.String(length=100), nullable=True),
        sa.Column("model", sa.String(length=100), nullable=True),
        sa.Column("firmware_version", sa.String(length=50), nullable=True),
        sa.Column(
            "status",
            _enum("device_status", ("active", "disabled", "retired")),
            server_default="active",
            nullable=False,
        ),
        sa.Column("vehicle_id", sa.UUID(), nullable=True),
        _time("bound_at"),
        _time("created_at", nullable=False, now=True),
        _time("updated_at", nullable=False, now=True),
        sa.CheckConstraint(
            "(vehicle_id IS NULL) = (bound_at IS NULL)", name=op.f("ck_devices_binding_time")
        ),
        sa.CheckConstraint(
            "status <> 'retired' OR vehicle_id IS NULL",
            name=op.f("ck_devices_retired_is_unbound"),
        ),
        sa.UniqueConstraint("organization_id", "serial_number", name="uq_devices_serial_number"),
        sa.UniqueConstraint("organization_id", "id", name="uq_devices_org_id"),
        sa.UniqueConstraint("vehicle_id", name="uq_devices_vehicle_id"),
    )
    op.create_index("ix_devices_org_created_at", "devices", ["organization_id", "created_at"])

    op.add_column("device_credentials", sa.Column("device_id", sa.UUID(), nullable=True))
    op.create_foreign_key(
        "fk_device_credentials_org_device",
        "device_credentials",
        "devices",
        ["organization_id", "device_id"],
        ["organization_id", "id"],
        ondelete="RESTRICT",
    )
    op.create_index("ix_device_credentials_device_id", "device_credentials", ["device_id"])

    op.create_table(
        "driver_vehicle_assignments",
        *_owned("driver_vehicle_assignments"),
        sa.Column("vehicle_id", sa.UUID(), nullable=False),
        sa.Column("driver_id", sa.UUID(), nullable=False),
        _time("assigned_at", nullable=False, now=True),
        _time("ended_at"),
        sa.Column("end_reason", sa.String(length=32), nullable=True),
        sa.CheckConstraint(
            "ended_at IS NULL OR ended_at >= assigned_at",
            name=op.f("ck_driver_vehicle_assignments_time_range"),
        ),
        sa.ForeignKeyConstraint(
            ["organization_id", "driver_id"],
            ["drivers.organization_id", "drivers.id"],
            name="fk_driver_vehicle_assignments_org_driver",
            ondelete="RESTRICT",
        ),
    )
    for subject in ("vehicle", "driver"):
        op.create_index(
            f"uq_driver_vehicle_assignments_active_{subject}",
            "driver_vehicle_assignments",
            [f"{subject}_id"],
            unique=True,
            postgresql_where=sa.text("ended_at IS NULL"),
        )
        op.create_index(
            f"ix_driver_vehicle_assignments_{subject}",
            "driver_vehicle_assignments",
            [f"{subject}_id", "assigned_at"],
        )

    op.create_table(
        "maintenance_records",
        *_owned("maintenance_records"),
        sa.Column("vehicle_id", sa.UUID(), nullable=False),
        sa.Column(
            "kind",
            _enum("maintenance_kind", ("inspection", "service", "repair", "other")),
            nullable=False,
        ),
        sa.Column(
            "status",
            _enum("maintenance_status", ("scheduled", "in_progress", "completed", "cancelled")),
            server_default="scheduled",
            nullable=False,
        ),
        sa.Column("title", sa.String(length=200), nullable=False),
        sa.Column("notes", sa.String(length=1000), nullable=True),
        _time("scheduled_for"),
        _time("started_at"),
        _time("finished_at"),
        _time("created_at", nullable=False, now=True),
        _time("updated_at", nullable=False, now=True),
        sa.CheckConstraint(
            "(status = 'scheduled' AND started_at IS NULL AND finished_at IS NULL)"
            " OR (status = 'in_progress' AND started_at IS NOT NULL AND finished_at IS NULL)"
            " OR (status = 'completed' AND started_at IS NOT NULL AND finished_at IS NOT NULL)"
            " OR (status = 'cancelled' AND finished_at IS NOT NULL)",
            name=op.f("ck_maintenance_records_status_times"),
        ),
    )
    op.create_index(
        "uq_maintenance_records_in_progress_vehicle",
        "maintenance_records",
        ["vehicle_id"],
        unique=True,
        postgresql_where=sa.text("status = 'in_progress'"),
    )
    op.create_index(
        "ix_maintenance_records_vehicle", "maintenance_records", ["vehicle_id", "created_at"]
    )

    for subject in AUDIT_SUBJECTS:
        op.create_index(
            f"ix_audit_events_about_{subject}",
            "audit_events",
            [sa.text(f"(details ->> '{subject}_id')"), "occurred_at"],
            postgresql_where=sa.text(f"(details ->> '{subject}_id') IS NOT NULL"),
            if_not_exists=True,
        )


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    bind = op.get_bind()
    used = {
        table: count
        for table in NEW_TABLES
        if (count := bind.execute(sa.text(f"SELECT count(*) FROM {table}")).scalar_one())
    }
    if used:
        raise RuntimeError(
            f"Cannot downgrade: rows exist in {used} and the previous schema cannot hold them. "
            "Export and delete them deliberately first."
        )
    for subject in AUDIT_SUBJECTS:
        op.drop_index(f"ix_audit_events_about_{subject}", table_name="audit_events")
    op.drop_index("ix_device_credentials_device_id", table_name="device_credentials")
    op.drop_constraint("fk_device_credentials_org_device", "device_credentials", type_="foreignkey")
    op.drop_column("device_credentials", "device_id")
    for table in NEW_TABLES:
        op.drop_table(table)
    op.drop_index("ix_drivers_org_license_expires_on", table_name="drivers")
    # Dropping a column drops the check constraints that use only that column.
    for column in (
        "availability",
        "license_expires_on",
        "license_issuing_country",
        "license_class",
        "email",
    ):
        op.drop_column("drivers", column)
    for column in ("fuel_type", "capacity_volume_m3", "capacity_kg"):
        op.drop_column("vehicles", column)
