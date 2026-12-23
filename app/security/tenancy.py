"""The organization (tenant) the current request acts in.

Authentication binds the organization here for the duration of a request;
:mod:`app.models.tenant` reads it to filter every query on tenant-owned tables
and to stamp new rows. Code that runs without a request (workers, startup,
maintenance commands) sees ``None``: it processes every tenant and must derive
the owner of anything it writes from the row it is processing, never from this
context.
"""

from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from uuid import UUID

#: Owner of every row that existed before organizations did, and of rows written
#: by application versions that do not know about organizations yet (the column's
#: server default). Created by the migration; never deleted.
DEFAULT_ORGANIZATION_ID = UUID("00000000-0000-4000-8000-000000000001")

#: Bound for a signed-in user who is not acting in any organization. No row has
#: this owner, so tenant-owned tables look empty instead of unfiltered.
NO_ORGANIZATION_ID = UUID(int=0)

_organization_id: ContextVar[UUID | None] = ContextVar("organization_id", default=None)


def current_organization_id() -> UUID | None:
    return _organization_id.get()


def acting_organization_id() -> UUID | None:
    """The real organization the request acts in, for attribution (audit)."""
    current = _organization_id.get()
    return None if current == NO_ORGANIZATION_ID else current


def insert_organization_id() -> UUID:
    """Owner of a row created without an explicit organization."""
    return _organization_id.get() or DEFAULT_ORGANIZATION_ID


@contextmanager
def tenant_scope(organization_id: UUID | None) -> Iterator[None]:
    """Bind (or with ``None`` lift) the tenant for the duration of the block."""
    token = _organization_id.set(organization_id)
    try:
        yield
    finally:
        _organization_id.reset(token)
