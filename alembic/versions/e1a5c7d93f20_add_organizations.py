"""organizations: tenants, memberships, invitations and tenant ownership

Revision ID: e1a5c7d93f20
Revises: d2e8b4f61a93
Create Date: 2026-12-23 10:00:00.000000

* new tables ``organizations``, ``organization_memberships`` and
  ``organization_invitations``, and one row: the *default organization*, which
  owns everything that existed before this revision;
* ``organization_id NOT NULL`` on every fleet table. The column is added with a
  constant default, a catalogue-only change in PostgreSQL 11+ (no rewrite), so
  existing rows belong to the default organization immediately. The default
  stays: the previous application version does not know the column and must be
  able to write while a rolling deployment replaces it;
* business keys (registration, device id, licence, phone, shipment reference)
  become unique per organization instead of globally. Constraint names are kept;
* composite foreign keys ``(organization_id, x_id)`` so a row can only refer to
  a vehicle, driver or shipment of its own organization. They are added
  ``NOT VALID`` and validated in a second step;
* nullable ``organization_id`` on ``audit_events``. Existing events keep NULL
  (they are readable through the platform's ``/audit-events`` as before).

Lock note: the statements take ``ACCESS EXCLUSIVE`` locks and hold them until the
upgrade commits, so reads and writes of the fleet tables, ``alerts`` and
``audit_events`` wait while constraints are validated and indexes are built. With
large tables run it in a maintenance window. ``lock_timeout`` makes the migration
fail rather than queue behind a long transaction.

Downgrade refuses, without changing anything, while an organization other than
the default one exists: dropping the owner column would merge the tenants' data.
Otherwise it drops memberships, invitations and organization settings.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "e1a5c7d93f20"
down_revision: str | Sequence[str] | None = "d2e8b4f61a93"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

DEFAULT_ORGANIZATION_ID = "00000000-0000-4000-8000-000000000001"

SCOPED_TABLES = (
    "vehicles",
    "drivers",
    "shipments",
    "vehicle_assignments",
    "routes",
    "geofences",
    "alerts",
    "device_credentials",
)
#: (table, constraint, column) whose uniqueness becomes per organization.
BUSINESS_KEYS = (
    ("vehicles", "uq_vehicles_registration_number", "registration_number"),
    ("vehicles", "uq_vehicles_device_id", "device_id"),
    ("drivers", "uq_drivers_license_number", "license_number"),
    ("drivers", "uq_drivers_phone", "phone"),
    ("shipments", "uq_shipments_reference", "reference"),
)
#: (table, referenced table, referencing column, ON DELETE) of the tenant-safe references.
TENANT_REFERENCES = (
    ("vehicle_assignments", "vehicles", "vehicle_id", "RESTRICT"),
    ("vehicle_assignments", "drivers", "driver_id", "RESTRICT"),
    ("vehicle_assignments", "shipments", "shipment_id", "RESTRICT"),
    ("device_credentials", "vehicles", "vehicle_id", "CASCADE"),
    ("geofences", "vehicles", "vehicle_id", "CASCADE"),
    ("alerts", "vehicles", "vehicle_id", "RESTRICT"),
)
#: (table, time column) of the per-organization, newest-first lists.
LIST_INDEXES = (
    ("vehicles", "created_at"),
    ("drivers", "created_at"),
    ("shipments", "created_at"),
    ("vehicle_assignments", "assigned_at"),
    ("routes", "created_at"),
    ("geofences", "created_at"),
    ("alerts", "created_at"),
    ("audit_events", "occurred_at"),
)


def _reference_name(table: str, column: str) -> str:
    return f"fk_{table}_org_{column.removesuffix('_id')}"


def _enum(name: str, values: Sequence[str]) -> sa.Enum:
    return sa.Enum(*values, name=name, native_enum=False, create_constraint=True, length=16)


def _created_at() -> sa.Column:
    return sa.Column(
        "created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
    )


def _updated_at() -> sa.Column:
    return sa.Column(
        "updated_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
    )


ORGANIZATION_ROLES = ("owner", "admin", "fleet_manager", "dispatcher", "analyst")


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.create_table(
        "organizations",
        sa.Column("id", sa.UUID(), nullable=False),
        sa.Column("name", sa.String(length=200), nullable=False),
        sa.Column("slug", sa.String(length=63), nullable=False),
        sa.Column(
            "status",
            _enum("organization_status", ("active", "suspended", "closed")),
            server_default="active",
            nullable=False,
        ),
        sa.Column("contact_email", sa.String(length=320), nullable=True),
        sa.Column("contact_phone", sa.String(length=32), nullable=True),
        sa.Column("country", sa.String(length=2), nullable=True),
        sa.Column(
            "settings",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'{}'::jsonb"),
            nullable=False,
        ),
        sa.Column("status_reason", sa.String(length=300), nullable=True),
        sa.Column("status_changed_at", sa.DateTime(timezone=True), nullable=True),
        _created_at(),
        _updated_at(),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_organizations")),
        sa.UniqueConstraint("slug", name=op.f("uq_organizations_slug")),
    )
    op.create_index("ix_organizations_status_created_at", "organizations", ["status", "created_at"])
    op.execute(
        "INSERT INTO organizations (id, name, slug) "
        f"VALUES ('{DEFAULT_ORGANIZATION_ID}', 'Default organization', 'default')"
    )

    op.create_table(
        "organization_memberships",
        sa.Column("id", sa.UUID(), nullable=False),
        sa.Column("organization_id", sa.UUID(), nullable=False),
        sa.Column("user_id", sa.UUID(), nullable=False),
        sa.Column("role", _enum("organization_role", ORGANIZATION_ROLES), nullable=False),
        sa.Column(
            "status",
            _enum("membership_status", ("active", "deactivated")),
            server_default="active",
            nullable=False,
        ),
        sa.Column("deactivated_at", sa.DateTime(timezone=True), nullable=True),
        _created_at(),
        _updated_at(),
        sa.CheckConstraint(
            "(status = 'deactivated') = (deactivated_at IS NOT NULL)",
            name=op.f("ck_organization_memberships_deactivation_time"),
        ),
        sa.ForeignKeyConstraint(
            ["organization_id"],
            ["organizations.id"],
            name=op.f("fk_organization_memberships_organization_id_organizations"),
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["user_id"],
            ["users.id"],
            name=op.f("fk_organization_memberships_user_id_users"),
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_organization_memberships")),
    )
    op.create_index(
        "uq_organization_memberships_member",
        "organization_memberships",
        ["organization_id", "user_id"],
        unique=True,
    )
    op.create_index("ix_organization_memberships_user_id", "organization_memberships", ["user_id"])

    op.create_table(
        "organization_invitations",
        sa.Column("id", sa.UUID(), nullable=False),
        sa.Column("organization_id", sa.UUID(), nullable=False),
        sa.Column("email", sa.String(length=320), nullable=False),
        sa.Column("role", _enum("invitation_role", ORGANIZATION_ROLES), nullable=False),
        sa.Column("token_hash", sa.String(length=64), nullable=False),
        sa.Column(
            "status",
            _enum("invitation_status", ("pending", "accepted", "revoked", "expired")),
            server_default="pending",
            nullable=False,
        ),
        sa.Column("invited_by_user_id", sa.UUID(), nullable=True),
        sa.Column("accepted_by_user_id", sa.UUID(), nullable=True),
        _created_at(),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("closed_at", sa.DateTime(timezone=True), nullable=True),
        sa.CheckConstraint(
            "char_length(token_hash) = 64",
            name=op.f("ck_organization_invitations_token_hash_is_sha256"),
        ),
        sa.CheckConstraint(
            "expires_at > created_at",
            name=op.f("ck_organization_invitations_expiry_after_creation"),
        ),
        sa.ForeignKeyConstraint(
            ["organization_id"],
            ["organizations.id"],
            name=op.f("fk_organization_invitations_organization_id_organizations"),
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["invited_by_user_id"],
            ["users.id"],
            name=op.f("fk_organization_invitations_invited_by_user_id_users"),
            ondelete="SET NULL",
        ),
        sa.ForeignKeyConstraint(
            ["accepted_by_user_id"],
            ["users.id"],
            name=op.f("fk_organization_invitations_accepted_by_user_id_users"),
            ondelete="SET NULL",
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_organization_invitations")),
        sa.UniqueConstraint("token_hash", name=op.f("uq_organization_invitations_token_hash")),
    )
    op.create_index(
        "uq_organization_invitations_pending_email",
        "organization_invitations",
        ["organization_id", "email"],
        unique=True,
        postgresql_where=sa.text("status = 'pending'"),
    )
    op.create_index(
        "ix_organization_invitations_created_at",
        "organization_invitations",
        ["organization_id", "created_at"],
    )

    for table in SCOPED_TABLES:
        op.add_column(
            table,
            sa.Column(
                "organization_id",
                sa.UUID(),
                server_default=sa.text(f"'{DEFAULT_ORGANIZATION_ID}'::uuid"),
                nullable=False,
            ),
        )
    op.add_column("audit_events", sa.Column("organization_id", sa.UUID(), nullable=True))
    for table in (*SCOPED_TABLES, "audit_events"):
        name = f"fk_{table}_organization_id_organizations"
        op.execute(
            f"ALTER TABLE {table} ADD CONSTRAINT {name} FOREIGN KEY (organization_id) "
            "REFERENCES organizations (id) ON DELETE RESTRICT NOT VALID"
        )

    for table, name, column in BUSINESS_KEYS:
        op.drop_constraint(name, table, type_="unique")
        op.create_unique_constraint(name, table, ["organization_id", column])
    for table in ("vehicles", "drivers", "shipments"):
        op.create_unique_constraint(f"uq_{table}_org_id", table, ["organization_id", "id"])
    for table, target, column, on_delete in TENANT_REFERENCES:
        op.execute(
            f"ALTER TABLE {table} ADD CONSTRAINT {_reference_name(table, column)} "
            f"FOREIGN KEY (organization_id, {column}) "
            f"REFERENCES {target} (organization_id, id) ON DELETE {on_delete} NOT VALID"
        )

    for table in (*SCOPED_TABLES, "audit_events"):
        op.execute(
            f"ALTER TABLE {table} VALIDATE CONSTRAINT fk_{table}_organization_id_organizations"
        )
    for table, _target, column, _on_delete in TENANT_REFERENCES:
        op.execute(f"ALTER TABLE {table} VALIDATE CONSTRAINT {_reference_name(table, column)}")
    for table, column in LIST_INDEXES:
        op.create_index(f"ix_{table}_org_{column}", table, ["organization_id", column])


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    others = (
        op.get_bind()
        .execute(
            sa.text("SELECT count(*) FROM organizations WHERE id <> CAST(:id AS uuid)"),
            {"id": DEFAULT_ORGANIZATION_ID},
        )
        .scalar_one()
    )
    if others:
        raise RuntimeError(
            f"Cannot downgrade: {others} organization(s) besides the default one exist and "
            "removing tenant ownership would merge their data. Export and delete those "
            "organizations deliberately first."
        )

    for table, column in LIST_INDEXES:
        op.drop_index(f"ix_{table}_org_{column}", table_name=table)
    for table, _target, column, _on_delete in TENANT_REFERENCES:
        op.drop_constraint(_reference_name(table, column), table, type_="foreignkey")
    for table in ("vehicles", "drivers", "shipments"):
        op.drop_constraint(f"uq_{table}_org_id", table, type_="unique")
    for table, name, column in BUSINESS_KEYS:
        op.drop_constraint(name, table, type_="unique")
        op.create_unique_constraint(name, table, [column])
    for table in (*SCOPED_TABLES, "audit_events"):
        op.drop_constraint(f"fk_{table}_organization_id_organizations", table, type_="foreignkey")
        op.drop_column(table, "organization_id")
    op.drop_table("organization_invitations")
    op.drop_table("organization_memberships")
    op.drop_table("organizations")
