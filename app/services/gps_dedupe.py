"""Redis-backed duplicate and replay guard for device GPS submissions.

Devices retry: a lost ``202`` makes them resend the same event. The guard
keeps one Redis key per (vehicle, event id) and moves it through two states
with atomic scripts, so concurrent submissions cannot race:

``pending``  claimed by the request that is publishing the event (stamped with
             that request's token, expires after
             ``GPS_INGEST_DEDUPE_CLAIM_SECONDS``);
``accepted`` Kafka acknowledged the event (kept for
             ``GPS_INGEST_DEDUPE_TTL_SECONDS``).

Outcomes for a submission:

- no key: it is claimed and the caller publishes (``NEW``). After the Kafka
  acknowledgement the claim becomes ``accepted``; if publishing fails the
  claim is released (only by its owner) so the device can retry at once;
- ``accepted`` with the same payload digest: a retry. It is acknowledged
  again (``duplicate: true``) without a second Kafka publish;
- ``pending`` with the same digest: the first submission is still being
  published. It is refused with ``409 event_in_flight`` and ``Retry-After``
  instead of being published twice or acknowledged before Kafka has it;
- either state with a different digest: a replayed or tampered submission,
  refused with ``409`` and audited.

Redis is not the source of truth. Delivery stays at-least-once: a claim that
outlives a crashed request expires; keys lost to a Redis restart or eviction
simply let a resend through; and while Redis is unavailable the guard steps
aside (``NEW`` without a claim) so ingestion continues. In every such case the
PostgreSQL unique ``event_id`` keeps exactly one telemetry row.
"""

import hashlib
import logging
import uuid
from collections.abc import Awaitable
from dataclasses import dataclass
from enum import StrEnum
from typing import Any, cast

from redis.asyncio import Redis
from redis.exceptions import RedisError

from app.observability.metrics import GPS_INGEST_DUPLICATES
from app.schemas.gps import GpsEvent

logger = logging.getLogger(__name__)

_PENDING = "p"
_ACCEPTED = "a"

# Returns "" after claiming an absent key, else the stored value.
_CLAIM = """
local current = redis.call('GET', KEYS[1])
if current then
  return current
end
redis.call('SET', KEYS[1], ARGV[1], 'EX', tonumber(ARGV[2]))
return ''
"""

# Promotes the caller's own claim (or a claim that already expired) to
# accepted; never overwrites another request's claim or an accepted digest.
_FINALIZE = """
local current = redis.call('GET', KEYS[1])
if current == ARGV[1] or not current then
  redis.call('SET', KEYS[1], ARGV[2], 'EX', tonumber(ARGV[3]))
  return 1
end
return 0
"""

# Deletes the claim only if the caller still owns it.
_RELEASE = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0
"""

_REDIS_ERRORS = (RedisError, OSError, TimeoutError)


class DuplicateCheck(StrEnum):
    NEW = "new"
    DUPLICATE = "duplicate"
    IN_FLIGHT = "in_flight"
    CONFLICT = "conflict"


def payload_digest(event: GpsEvent) -> str:
    return hashlib.sha256(event.model_dump_json().encode("utf-8")).hexdigest()


@dataclass(frozen=True, slots=True)
class Claim:
    """The outcome of :meth:`GpsDuplicateGuard.claim`.

    ``marker`` is the pending value this request wrote; ``None`` when nothing
    was claimed (not ``NEW``, or the guard is off or unavailable).
    """

    check: DuplicateCheck
    key: str
    digest: str
    marker: str | None = None


class GpsDuplicateGuard:
    def __init__(
        self,
        redis: Redis | None,
        *,
        key_prefix: str,
        ttl_seconds: int,
        claim_seconds: int = 60,
    ) -> None:
        self._redis = redis if ttl_seconds > 0 else None
        self._prefix = f"{key_prefix}:ingest:event"
        self._ttl = ttl_seconds
        self._claim_ttl = max(1, min(claim_seconds, ttl_seconds or claim_seconds))

    def _key(self, event: GpsEvent) -> str:
        return f"{self._prefix}:{event.vehicle_id}:{event.event_id}"

    async def claim(self, event: GpsEvent) -> Claim:
        key = self._key(event)
        digest = payload_digest(event)
        if self._redis is None:
            return Claim(DuplicateCheck.NEW, key, digest)
        marker = f"{_PENDING}:{digest}:{uuid.uuid4().hex}"
        try:
            stored = await _eval(self._redis, _CLAIM, key, marker, str(self._claim_ttl))
        except _REDIS_ERRORS as exc:
            self._unavailable("claim", exc)
            return Claim(DuplicateCheck.NEW, key, digest)
        if stored == "":
            return Claim(DuplicateCheck.NEW, key, digest, marker)
        state, _, rest = stored.partition(":")
        stored_digest = rest.split(":", 1)[0]
        if stored_digest != digest:
            result = DuplicateCheck.CONFLICT
        elif state == _ACCEPTED:
            result = DuplicateCheck.DUPLICATE
        else:
            result = DuplicateCheck.IN_FLIGHT
        GPS_INGEST_DUPLICATES.labels(result.value).inc()
        return Claim(result, key, digest)

    async def accept(self, claim: Claim) -> None:
        """Record the event as accepted once Kafka acknowledged it."""
        if self._redis is None or claim.marker is None:
            return
        try:
            await _eval(
                self._redis,
                _FINALIZE,
                claim.key,
                claim.marker,
                f"{_ACCEPTED}:{claim.digest}",
                str(self._ttl),
            )
        except _REDIS_ERRORS as exc:
            # The pending claim expires on its own; a resend in the meantime
            # gets 409 event_in_flight, after it the event is accepted again.
            self._unavailable("accept", exc)

    async def release(self, claim: Claim) -> None:
        """Give up this request's claim (publishing failed), if it still owns it."""
        if self._redis is None or claim.marker is None:
            return
        try:
            await _eval(self._redis, _RELEASE, claim.key, claim.marker)
        except _REDIS_ERRORS as exc:
            self._unavailable("release", exc)

    @staticmethod
    def _unavailable(operation: str, exc: BaseException) -> None:
        logger.warning("GPS duplicate guard %s failed (%s)", operation, type(exc).__name__)
        GPS_INGEST_DUPLICATES.labels("guard_unavailable").inc()


async def _eval(client: Redis, script: str, key: str, *args: str) -> str:
    result: Any = await cast(Awaitable[Any], client.eval(script, 1, key, *args))
    if isinstance(result, bytes):
        return result.decode("utf-8")
    return str(result)
