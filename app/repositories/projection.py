"""Redis projection namespaces: shadow registration, activation and cleanup.

The live-location projection can be rebuilt into a *shadow namespace* while
the active one keeps serving traffic (see ``app.repositories.live_location``
for the key layout). This module owns the pointer operations and the checks
around them. Pointer changes are single Lua scripts, so registration and
activation are atomic with respect to every live write.

Nothing here ever deletes the active or the registered shadow namespace.
"""

import logging
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any, cast
from uuid import UUID

from redis.asyncio import Redis
from redis.exceptions import RedisError

from app.repositories.live_location import LiveLocationKeys, validate_namespace
from app.services.event_time import configured_policy

logger = logging.getLogger(__name__)

_SCAN_COUNT = 500
_DELETE_BATCH = 500
_VERIFY_BATCH = 200
_SAMPLE_LIMIT = 10
_FIELDS = ["recorded_at_ms", "event_id", "received_at_ms"]


class ProjectionError(Exception):
    """Redis could not complete a projection operation (message is log-safe)."""


class ProjectionStateError(ProjectionError):
    """The pointers are not in the state the operation requires."""


# KEYS[1] = shadow pointer. Registers ARGV[1] unless a different shadow exists.
_REGISTER_SCRIPT = """
local current = redis.call('GET', KEYS[1])
if current and current ~= ARGV[1] then
  return 0
end
redis.call('SET', KEYS[1], ARGV[1])
return 1
"""

# KEYS[1] = active pointer, KEYS[2] = shadow pointer, ARGV[1] = namespace.
# One script: no write can observe a half-switched state.
_ACTIVATE_SCRIPT = """
local active = redis.call('GET', KEYS[1]) or ''
if active == ARGV[1] then
  return {'already_active', ''}
end
local shadow = redis.call('GET', KEYS[2])
if shadow ~= ARGV[1] then
  return {'no_shadow', ''}
end
redis.call('SET', KEYS[1], ARGV[1])
redis.call('DEL', KEYS[2])
return {'activated', active}
"""

# KEYS[1] = shadow pointer. Unregisters only if it still names ARGV[1].
_UNREGISTER_SCRIPT = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0
"""


@dataclass(frozen=True, slots=True)
class ActivationResult:
    """Outcome of switching the active namespace."""

    previous: str | None
    already_active: bool


@dataclass(slots=True)
class VerificationResult:
    """Comparison of a shadow projection with the active one."""

    active_members: int = 0
    shadow_members: int = 0
    checked: int = 0
    missing: int = 0
    orphaned: int = 0
    regressed: int = 0
    #: Active entries that violate the event-time rule. They are not a
    #: reference a rebuilt projection must match, so they never fail it.
    poisoned: int = 0
    samples: list[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return self.missing == 0 and self.regressed == 0


class ProjectionRepository:
    """Pointer and namespace operations for one key prefix."""

    def __init__(
        self,
        client: Redis,
        *,
        prefix: str = "fleetpulse",
        max_future_skew_seconds: int | None = None,
    ) -> None:
        self._client = client
        self._keys = LiveLocationKeys(prefix)
        self._skew_ms = 1000 * (
            configured_policy().max_future_skew_seconds
            if max_future_skew_seconds is None
            else max_future_skew_seconds
        )

    @property
    def prefix(self) -> str:
        return self._keys.prefix

    def keys_for(self, namespace: str | None) -> LiveLocationKeys:
        return LiveLocationKeys(self._keys.prefix, namespace)

    async def active_namespace(self) -> str | None:
        """The active namespace id, or ``None`` for the legacy layout."""
        value = await self._call("read active pointer", self._client.get(self._keys.active_pointer))
        return cast("str | None", value) or None

    async def shadow_namespace(self) -> str | None:
        """The namespace currently being rebuilt, if any."""
        value = await self._call("read shadow pointer", self._client.get(self._keys.shadow_pointer))
        return cast("str | None", value) or None

    async def register_shadow(self, namespace: str) -> bool:
        """Start dual-writing live events into ``namespace``.

        Returns ``False`` when a *different* shadow is already registered.
        """
        validate_namespace(namespace)
        result = await self._call(
            "register shadow",
            cast(
                Awaitable[Any],
                self._client.eval(_REGISTER_SCRIPT, 1, self._keys.shadow_pointer, namespace),
            ),
        )
        return int(result) == 1

    async def activate(self, namespace: str) -> ActivationResult:
        """Atomically make ``namespace`` the active projection.

        Safe to repeat: when the namespace is already active the call reports
        ``already_active`` instead of failing, so a worker that crashed right
        after activation can resume.
        """
        validate_namespace(namespace)
        result = await self._call(
            "activate projection",
            cast(
                Awaitable[Any],
                self._client.eval(
                    _ACTIVATE_SCRIPT,
                    2,
                    self._keys.active_pointer,
                    self._keys.shadow_pointer,
                    namespace,
                ),
            ),
        )
        status, previous = str(result[0]), str(result[1])
        if status == "no_shadow":
            raise ProjectionStateError("the namespace is not the registered shadow projection")
        return ActivationResult(
            previous=previous or None, already_active=status == "already_active"
        )

    async def discard_shadow(self, namespace: str) -> None:
        """Unregister ``namespace`` (if still the shadow) and delete its keys.

        Unregistering comes first so no live write targets keys that are about
        to disappear. The active namespace is never touched.
        """
        validate_namespace(namespace)
        await self._call(
            "unregister shadow",
            cast(
                Awaitable[Any],
                self._client.eval(_UNREGISTER_SCRIPT, 1, self._keys.shadow_pointer, namespace),
            ),
        )
        if namespace != await self.active_namespace():
            await self._delete_keys(f"{self._keys.prefix}:ns:{namespace}:*")

    async def delete_namespace(self, namespace: str | None) -> int:
        """Delete a superseded namespace; refuses the active or shadow one.

        ``None`` is the legacy layout. Returns the number of keys removed.
        """
        if namespace == await self.active_namespace():
            raise ProjectionStateError("refusing to delete the active namespace")
        if namespace is not None and namespace == await self.shadow_namespace():
            raise ProjectionStateError("refusing to delete the registered shadow namespace")
        pattern = (
            f"{self._keys.prefix}:live:*"
            if namespace is None
            else f"{self._keys.prefix}:ns:{validate_namespace(namespace)}:*"
        )
        return await self._delete_keys(pattern)

    async def list_namespaces(self) -> list[str]:
        """Namespace ids that currently own keys (excluding the legacy layout)."""
        found: set[str] = set()
        marker = f"{self._keys.prefix}:ns:"
        try:
            async for key in self._client.scan_iter(match=f"{marker}*", count=_SCAN_COUNT):
                remainder = str(key)[len(marker) :]
                found.add(remainder.split(":", 1)[0])
        except (RedisError, OSError, TimeoutError) as exc:
            raise ProjectionError("namespace listing failed") from exc
        return sorted(found)

    async def legacy_exists(self) -> bool:
        return bool(await self._call("check legacy", self._client.exists(self.keys_for(None).geo)))

    async def member_count(self, namespace: str | None) -> int:
        """Number of vehicles indexed in ``namespace``."""
        return int(
            await self._call("count members", self._client.zcard(self.keys_for(namespace).geo))
        )

    async def verify(
        self,
        shadow: str,
        has_telemetry: Callable[[UUID], Awaitable[bool]] | None = None,
    ) -> VerificationResult:
        """Check that ``shadow`` is at least as new as the active projection.

        Every vehicle in the active namespace must exist in the shadow with an
        equal or newer ``(recorded_at, event_id)``. A vehicle that is absent
        from the shadow *and* has no durable telemetry (``has_telemetry`` says
        so) is an ``orphan``: Redis held state PostgreSQL cannot justify, which
        a rebuild is meant to drop, so it is reported but does not fail. The scan uses ``ZSCAN`` (it
        returns every member present for the whole iteration even while live
        writes continue) and holds at most one batch in memory.
        """
        active_keys = self.keys_for(await self.active_namespace())
        shadow_keys = self.keys_for(shadow)
        result = VerificationResult(
            active_members=await self.member_count(active_keys.namespace),
            shadow_members=await self.member_count(shadow),
        )

        cursor = 0
        while True:
            scan = await self._call(
                "verify scan",
                cast(
                    Awaitable[Any],
                    self._client.zscan(active_keys.geo, cursor=cursor, count=_VERIFY_BATCH),
                ),
            )
            cursor, entries = int(scan[0]), scan[1]
            members = [str(member) for member, _score in entries]
            if members:
                await self._compare_batch(active_keys, shadow_keys, members, result, has_telemetry)
            if cursor == 0:
                return result

    async def _compare_batch(
        self,
        active_keys: LiveLocationKeys,
        shadow_keys: LiveLocationKeys,
        members: list[str],
        result: VerificationResult,
        has_telemetry: Callable[[UUID], Awaitable[bool]] | None,
    ) -> None:
        try:
            async with self._client.pipeline(transaction=False) as pipeline:
                for member in members:
                    pipeline.hmget(active_keys.base + f":location:{member}", _FIELDS)
                    pipeline.hmget(shadow_keys.base + f":location:{member}", _FIELDS)
                rows = await cast(Awaitable[list[Any]], pipeline.execute())
        except (RedisError, OSError, TimeoutError) as exc:
            raise ProjectionError("verification read failed") from exc

        now_ms = int(time.time() * 1000)
        for index, member in enumerate(members):
            active_row, shadow_row = rows[2 * index], rows[2 * index + 1]
            if active_row[0] is None:
                continue  # the active hash vanished meanwhile; nothing to compare
            result.checked += 1
            if self._is_poisoned(active_row, now_ms):
                # A future-dated entry (legacy, written before event-time
                # validation) is exactly what a rebuild should replace.
                result.poisoned += 1
                continue
            if shadow_row[0] is None:
                if has_telemetry is not None and not await has_telemetry(UUID(member)):
                    result.orphaned += 1
                    continue
                result.missing += 1
                self._sample(result, f"missing:{member}")
            elif (int(shadow_row[0]), str(shadow_row[1])) < (
                int(active_row[0]),
                str(active_row[1]),
            ):
                result.regressed += 1
                self._sample(result, f"regressed:{member}")

    def _is_poisoned(self, row: list[Any], now_ms: int) -> bool:
        """Same rule as the live-location Lua guard (``UPDATE_SCRIPT``)."""
        try:
            recorded_ms = int(row[0])
        except (TypeError, ValueError):
            return False
        try:
            received_ms: int | None = int(row[2])
        except (TypeError, ValueError, IndexError):
            received_ms = None
        if received_ms is not None and recorded_ms > received_ms + self._skew_ms:
            return True
        return recorded_ms > now_ms + self._skew_ms

    @staticmethod
    def _sample(result: VerificationResult, entry: str) -> None:
        if len(result.samples) < _SAMPLE_LIMIT:
            result.samples.append(entry)

    async def _delete_keys(self, pattern: str) -> int:
        deleted = 0
        batch: list[str] = []
        try:
            async for key in self._client.scan_iter(match=pattern, count=_SCAN_COUNT):
                batch.append(str(key))
                if len(batch) >= _DELETE_BATCH:
                    deleted += int(await self._client.unlink(*batch))
                    batch = []
            if batch:
                deleted += int(await self._client.unlink(*batch))
        except (RedisError, OSError, TimeoutError) as exc:
            raise ProjectionError("namespace deletion failed") from exc
        return deleted

    @staticmethod
    async def _call(operation: str, awaitable: Awaitable[Any]) -> Any:
        try:
            return await awaitable
        except (RedisError, OSError, TimeoutError) as exc:
            logger.warning("Projection operation '%s' failed (%s)", operation, type(exc).__name__)
            raise ProjectionError(f"projection operation failed: {operation}") from exc
