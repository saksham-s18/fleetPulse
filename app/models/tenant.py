"""Tenant ownership for ORM models, enforced on every session.

A model that inherits :class:`TenantScoped` has a non-null ``organization_id``.
While a tenant is bound (:func:`app.security.tenancy.tenant_scope`, which every
authenticated request does) two session hooks isolate it without any
cooperation from the query's author:

- every ORM ``SELECT``, ``UPDATE`` and ``DELETE`` that touches a tenant-scoped
  entity gets ``organization_id = <tenant>`` added, including ``Session.get``,
  joins, relationship loads and ``count(*)`` queries. A row of another tenant
  is therefore indistinguishable from a row that does not exist;
- a flush that would insert, change or delete a row of another tenant raises
  :class:`TenantIsolationError` instead of writing it.

Not covered, and therefore checked explicitly where they are used: raw
``text()`` SQL, tables without the column (telemetry, trips, stops,
intelligence rows: always reached through a scoped vehicle or shipment) and
Redis. PostgreSQL adds a last line of defence with composite foreign keys: a
row can only reference a vehicle, driver or shipment of its own organization.
"""

from __future__ import annotations

import uuid
from typing import Any

from sqlalchemy import ForeignKey, event, text
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import (
    Mapped,
    ORMExecuteState,
    Session,
    UOWTransaction,
    mapped_column,
    with_loader_criteria,
)

from app.security.tenancy import (
    DEFAULT_ORGANIZATION_ID,
    current_organization_id,
    insert_organization_id,
)


class TenantIsolationError(RuntimeError):
    """A write targeted another tenant's row: always a programming error."""


class TenantScoped:
    """Mixin for tables whose rows belong to exactly one organization."""

    organization_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("organizations.id", ondelete="RESTRICT"),
        nullable=False,
        default=insert_organization_id,
        # Lets the previous application version keep writing while a rolling
        # deployment is in progress; its rows belong to the default organization.
        server_default=text(f"'{DEFAULT_ORGANIZATION_ID}'::uuid"),
    )


@event.listens_for(Session, "do_orm_execute")
def _filter_by_tenant(state: ORMExecuteState) -> None:
    organization_id = current_organization_id()
    if organization_id is None or state.is_column_load:
        # A column load refreshes an instance this session already loaded
        # through a filtered query.
        return
    if state.is_select or state.is_update or state.is_delete:
        state.statement = state.statement.options(
            with_loader_criteria(
                TenantScoped,
                lambda cls: cls.organization_id == organization_id,
                include_aliases=True,
            )
        )


@event.listens_for(Session, "before_flush")
def _refuse_foreign_writes(session: Session, _context: UOWTransaction, _instances: Any) -> None:
    organization_id = current_organization_id()
    if organization_id is None:
        return
    for instance in (*session.new, *session.dirty, *session.deleted):
        if not isinstance(instance, TenantScoped):
            continue
        if instance.organization_id is None:
            instance.organization_id = organization_id
        elif instance.organization_id != organization_id:
            raise TenantIsolationError(f"{type(instance).__name__} belongs to another organization")
