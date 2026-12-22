"""Idempotency keys for create requests that have no natural unique key.

Usage (inside the request's database session, before the operation):

    outcome = await IdempotencyService(session, settings).begin(...)
    if isinstance(outcome, Replay): return the recorded resource
    else: create the resource with id ``outcome.resource_id`` and commit

Semantics

- ``begin`` inserts the key with a freshly chosen resource id in the caller's
  open transaction. The operation's own commit then makes the key and the
  resource durable together; if the operation fails, the transaction rolls
  back and the key disappears, so a retry executes the operation again.
- A concurrent request with the same key blocks on the primary key until the
  first transaction ends (PostgreSQL unique-index wait), then replays its
  outcome; it never creates a second resource. The wait is bounded by the
  API statement timeout.
- Same key, different request (method, path or body): rejected with
  ``422 idempotency_key_reused`` and nothing is executed.
- A key is kept for ``IDEMPOTENCY_KEY_TTL_HOURS``; after that it counts as
  unused (reclaimed under a row lock). Each new key also deletes up to
  ``CLEANUP_BATCH`` expired keys (``SKIP LOCKED``) so the table stays bounded
  without a separate job.
"""

import hashlib
import json
import string
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import delete, select, tuple_
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import Settings
from app.core.exceptions import BadRequestError, FleetPulseError
from app.models.idempotency import IdempotencyKey
from app.observability.metrics import IDEMPOTENCY_REQUESTS

HEADER = "Idempotency-Key"
MAX_KEY_LENGTH = 200
CLEANUP_BATCH = 100
_KEY_CHARACTERS = frozenset(string.ascii_letters + string.digits + string.punctuation)


class IdempotencyKeyReusedError(FleetPulseError):
    """The key was already used for a different request."""

    status_code = 422
    code = "idempotency_key_reused"


@dataclass(frozen=True, slots=True)
class Proceed:
    """Execute the operation, creating the resource with this id."""

    resource_id: UUID


@dataclass(frozen=True, slots=True)
class Replay:
    """The operation already succeeded; return its recorded resource."""

    resource_type: str
    resource_id: UUID
    status_code: int


def validate_key(value: str) -> str:
    """Accept 1-200 visible ASCII characters (UUIDs, ULIDs, opaque tokens)."""
    if not 0 < len(value) <= MAX_KEY_LENGTH or not set(value) <= _KEY_CHARACTERS:
        raise BadRequestError(
            f"{HEADER} must be 1-{MAX_KEY_LENGTH} visible ASCII characters without spaces."
        )
    return value


def request_fingerprint(method: str, path: str, body: Any) -> str:
    """Hash of what makes two requests "the same" (method, path, parsed body)."""
    canonical = json.dumps(
        {"method": method.upper(), "path": path, "body": body},
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


class IdempotencyService:
    def __init__(self, session: AsyncSession, settings: Settings) -> None:
        self._session = session
        self._ttl = timedelta(hours=settings.idempotency_key_ttl_hours)

    async def begin(
        self,
        *,
        scope: str,
        key: str,
        request_hash: str,
        resource_type: str,
        status_code: int,
        operation: str,
    ) -> Proceed | Replay:
        key = validate_key(key)
        scope = scope[:200]
        for _ in range(3):
            now = datetime.now(UTC)
            resource_id = uuid4()
            inserted = await self._session.scalar(
                insert(IdempotencyKey)
                .values(
                    scope=scope,
                    key=key,
                    request_hash=request_hash,
                    resource_type=resource_type,
                    resource_id=resource_id,
                    status_code=status_code,
                    created_at=now,
                    expires_at=now + self._ttl,
                )
                .on_conflict_do_nothing(index_elements=["scope", "key"])
                .returning(IdempotencyKey.resource_id)
            )
            if inserted is not None:
                await self._cleanup(now)
                IDEMPOTENCY_REQUESTS.labels(operation, "executed").inc()
                return Proceed(resource_id)

            existing = await self._session.scalar(
                select(IdempotencyKey)
                .where(IdempotencyKey.scope == scope, IdempotencyKey.key == key)
                .with_for_update()
                .execution_options(populate_existing=True)
            )
            if existing is None:
                continue  # expired and cleaned up in between: insert again
            if existing.expires_at <= now:
                # Expired: the key is free again. Reclaimed in place, under the lock.
                existing.request_hash = request_hash
                existing.resource_type = resource_type
                existing.resource_id = resource_id
                existing.status_code = status_code
                existing.created_at = now
                existing.expires_at = now + self._ttl
                IDEMPOTENCY_REQUESTS.labels(operation, "executed").inc()
                return Proceed(resource_id)
            if existing.request_hash != request_hash:
                IDEMPOTENCY_REQUESTS.labels(operation, "key_reused").inc()
                await self._session.rollback()
                raise IdempotencyKeyReusedError(
                    f"This {HEADER} was already used for a different request."
                )
            IDEMPOTENCY_REQUESTS.labels(operation, "replayed").inc()
            replay = Replay(existing.resource_type, existing.resource_id, existing.status_code)
            # Nothing to write: end the read transaction before the replay read.
            await self._session.rollback()
            return replay
        raise RuntimeError("idempotency key could not be recorded")  # pragma: no cover

    async def _cleanup(self, now: datetime) -> None:
        expired = (
            select(IdempotencyKey.scope, IdempotencyKey.key)
            .where(IdempotencyKey.expires_at <= now)
            .order_by(IdempotencyKey.expires_at)
            .limit(CLEANUP_BATCH)
            .with_for_update(skip_locked=True)
        )
        await self._session.execute(
            delete(IdempotencyKey)
            .where(tuple_(IdempotencyKey.scope, IdempotencyKey.key).in_(expired))
            .execution_options(synchronize_session=False)
        )
