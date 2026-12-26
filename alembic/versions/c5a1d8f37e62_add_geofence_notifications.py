"""geofence notifications, index for the fleet's maintenance list

Revision ID: c5a1d8f37e62
Revises: b7e2f4a90c13
Create Date: 2026-12-26 09:00:00.000000

Additive only:

* ``geofences.notify_on_enter`` and ``notify_on_exit``: whether people are told
  about a crossing. ``false`` for every existing geofence, so the upgrade starts
  no new messages;
* an index on ``maintenance_records`` for the list of the whole fleet.

Lock note: the columns have constant defaults, so the table is not rewritten.
Building the index blocks writes to ``maintenance_records`` for as long as
reading it once takes. On a large table create it first, with ``CREATE INDEX
CONCURRENTLY`` under the same name: the upgrade then keeps it. ``lock_timeout``
makes a blocked upgrade fail instead of queueing.

Downgrade refuses, without changing anything, while a geofence asks for
notifications: the previous schema cannot hold that choice.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "c5a1d8f37e62"
down_revision: str | Sequence[str] | None = "b7e2f4a90c13"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

FLAGS = ("notify_on_enter", "notify_on_exit")
INDEX = "ix_maintenance_records_org_status_scheduled"


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    for name in FLAGS:
        op.add_column(
            "geofences",
            sa.Column(name, sa.Boolean(), server_default=sa.text("false"), nullable=False),
        )
    op.create_index(
        INDEX,
        "maintenance_records",
        ["organization_id", "status", "scheduled_for"],
        if_not_exists=True,
    )


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    chosen = (
        op.get_bind()
        .execute(sa.text(f"SELECT count(*) FROM geofences WHERE {' OR '.join(FLAGS)}"))
        .scalar_one()
    )
    if chosen:
        raise RuntimeError(
            f"Cannot downgrade: {chosen} geofence(s) ask for notifications and the previous "
            "schema cannot hold that. Switch them off deliberately first."
        )
    op.drop_index(INDEX, table_name="maintenance_records")
    for name in FLAGS:
        op.drop_column("geofences", name)
