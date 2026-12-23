"""Redis persistence for the live vehicle-location projection.

Key design (all keys share the configured prefix, default ``fleetpulse``):

- ``{prefix}:live:location:{vehicle_id}`` — hash with the latest observation.
- ``{prefix}:live:geo`` — GEO sorted set of every currently indexed vehicle.

Those two keys are the *legacy* namespace and stay valid forever. A projection
rebuild writes a replacement under ``{prefix}:ns:{id}:live:...`` and then
switches two pointer keys:

- ``{prefix}:projection:active`` — id of the namespace readers and writers use
  (absent means the legacy namespace).
- ``{prefix}:projection:shadow`` — id of a namespace being rebuilt. While it is
  set every live write is applied to both namespaces inside one Lua script.

Writers and readers always resolve the pointer first, and the write script
resolves it *inside* Redis, so a write can never land in a namespace that was
deactivated between the resolve and the write.

The hash and the GEO entry are updated by one Lua script so an accepted event
can never leave the two structures out of sync. The script compares
``recorded_at`` (epoch milliseconds) first and the canonical ``event_id``
string second: an older observation is rejected, an identical observation is
a duplicate, and only a strictly newer observation is written. Redis key TTLs
are deliberately not used for freshness — a stale vehicle keeps its last known
position.
"""

import logging
import re
import time
from collections.abc import AsyncIterator, Awaitable, Collection, Iterator, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any, cast
from uuid import UUID

from redis.asyncio import Redis
from redis.exceptions import RedisError

from app.observability.metrics import EVENT_TIME_REJECTIONS, REDIS_DURATION, REDIS_OPERATIONS
from app.schemas.live_location import (
    LiveLocationRecord,
    LiveLocationWrite,
    LocationUpdateOutcome,
    NearbyLocationRecord,
    NearbyVehicle,
)
from app.services.event_time import EventTimePolicy, EventTimeViolation, configured_policy
from app.services.geometry import haversine_meters

logger = logging.getLogger(__name__)

GEO_KEY_SUFFIX = "live:geo"
LOCATION_KEY_SUFFIX = "live:location"

# One pipelined HGETALL batch per scan step. The value is deliberately small:
# a stale-filtered page streams the whole GEO index in these batches instead
# of loading every hash into application memory at once.
SCAN_BATCH_SIZE = 100


class LiveLocationStoreError(Exception):
    """Raised when Redis cannot read or write live-location state.

    The message never contains the Redis URL, credentials or raw command
    output; the original exception is retained only as a cause for logs.
    """


class LiveLocationRejectedError(LiveLocationStoreError):
    """Raised for an observation Redis can never store, regardless of outages.

    Retrying cannot succeed, so callers may skip the event instead of failing
    the whole run. The durable PostgreSQL row is unaffected.
    """


#: Redis GEO indexes only accept latitudes inside the Web Mercator range.
#: Wider values are valid GPS data but cannot be stored in the GEO index.
GEO_MAX_LATITUDE = 85.05112878


_NAMESPACE_PATTERN = re.compile(r"^[A-Za-z0-9_-]{1,64}$")


def validate_namespace(namespace: str) -> str:
    """Return ``namespace`` when it is a safe, key-friendly token."""
    if not _NAMESPACE_PATTERN.match(namespace):
        raise ValueError("namespace must be 1-64 characters of letters, digits, '-' or '_'")
    return namespace


@dataclass(frozen=True, slots=True)
class LiveLocationKeys:
    """Deterministic key names for one projection namespace.

    ``namespace=None`` is the legacy layout; any other value selects a
    versioned namespace created by a projection rebuild.
    """

    prefix: str = "fleetpulse"
    namespace: str | None = None

    def __post_init__(self) -> None:
        if (
            not self.prefix
            or self.prefix != self.prefix.strip()
            or any(character.isspace() for character in self.prefix)
        ):
            raise ValueError("prefix must be a non-empty string without whitespace")
        if self.namespace is not None:
            validate_namespace(self.namespace)

    @property
    def base(self) -> str:
        """Common key prefix of this namespace."""
        if self.namespace is None:
            return f"{self.prefix}:live"
        return f"{self.prefix}:ns:{self.namespace}:live"

    @property
    def geo(self) -> str:
        """Key of the GEO sorted set indexing every vehicle position."""
        return f"{self.base}:geo"

    def location(self, vehicle_id: UUID) -> str:
        """Key of the latest-location hash for ``vehicle_id``."""
        return f"{self.base}:location:{vehicle_id}"

    @property
    def active_pointer(self) -> str:
        """Key holding the id of the active namespace (absent = legacy)."""
        return f"{self.prefix}:projection:active"

    @property
    def shadow_pointer(self) -> str:
        """Key holding the id of the namespace currently being rebuilt."""
        return f"{self.prefix}:projection:shadow"


# Atomic compare-and-set. Returns 1 when applied, 0 for an exact duplicate,
# -1 for an observation older than (or losing the tie-break to) the stored one
# and -2 for an observation rejected by the event-time guard.
#
# KEYS[1] = active-namespace pointer, KEYS[2] = shadow-namespace pointer.
# ARGV: vehicle_id, event_id, recorded_at_ms, latitude, longitude, speed_kmh,
#       heading, recorded_at, received_at, received_at_ms, shipment_id,
#       mode ("route" | "pinned"), prefix, namespace (pinned mode only),
#       max_future_skew_ms.
#
# "route" resolves the active namespace inside this script and, while a shadow
# rebuild is registered, applies the same write to the shadow as well; the
# result reported to the caller is the active namespace's. "pinned" writes to
# exactly one namespace and is used by the rebuild worker itself.
#
# Event-time guard (ARGV[15]; see app.services.event_time):
# - an incoming observation with recorded_at_ms > received_at_ms + skew is
#   never stored (-2), in any namespace;
# - a *stored* entry is poisoned when its recorded_at_ms exceeds its own
#   received_at_ms + skew (it was invalid when written) or the Redis clock +
#   skew (it is in the future right now). A poisoned entry never wins the
#   comparison, so the next valid observation recovers the vehicle. Both tests
#   are independent of the caller's received_at, which a replay sets to the
#   historical PostgreSQL ingestion time.
#
# Keys are built from the prefix because the target namespace is only known
# after reading the pointers. That is valid on a single Redis node (the
# deployment this project targets) but not on Redis Cluster.
UPDATE_SCRIPT = """
local skew_ms = tonumber(ARGV[15] or '')

local function base(prefix, ns)
  if ns == '' then return prefix .. ':live' end
  return prefix .. ':ns:' .. ns .. ':live'
end

local function now_ms()
  local t = redis.call('TIME')
  return tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
end

local function poisoned(recorded_ms, received_ms)
  if not skew_ms then return false end
  if received_ms and recorded_ms > received_ms + skew_ms then return true end
  return recorded_ms > now_ms() + skew_ms
end

local function compare_and_set(hash_key, geo_key)
  local existing = redis.call('HMGET', hash_key, 'recorded_at_ms', 'event_id', 'received_at_ms')
  local existing_number = tonumber(existing[1] or '')
  if existing_number and not poisoned(existing_number, tonumber(existing[3] or '')) then
    local existing_event = existing[2] or ''
    local incoming_number = tonumber(ARGV[3])
    if existing_number > incoming_number then
      return -1
    end
    if existing_number == incoming_number then
      if existing_event > ARGV[2] then
        return -1
      end
      if existing_event == ARGV[2] then
        return 0
      end
    end
  end

  redis.call('GEOADD', geo_key, ARGV[5], ARGV[4], ARGV[1])
  redis.call('HSET', hash_key,
    'vehicle_id', ARGV[1],
    'event_id', ARGV[2],
    'latitude', ARGV[4],
    'longitude', ARGV[5],
    'speed_kmh', ARGV[6],
    'heading', ARGV[7],
    'recorded_at', ARGV[8],
    'recorded_at_ms', ARGV[3],
    'received_at', ARGV[9],
    'received_at_ms', ARGV[10],
    'shipment_id', ARGV[11])
  return 1
end

if skew_ms and tonumber(ARGV[3]) > tonumber(ARGV[10]) + skew_ms then
  return -2
end

local prefix = ARGV[13]

if ARGV[12] == 'pinned' then
  local b = base(prefix, ARGV[14])
  return compare_and_set(b .. ':location:' .. ARGV[1], b .. ':geo')
end

local active = redis.call('GET', KEYS[1]) or ''
local shadow = redis.call('GET', KEYS[2])
local ab = base(prefix, active)
local result = compare_and_set(ab .. ':location:' .. ARGV[1], ab .. ':geo')
if shadow and shadow ~= active then
  local sb = base(prefix, shadow)
  compare_and_set(sb .. ':location:' .. ARGV[1], sb .. ':geo')
end
return result
"""

_REJECTED_EVENT_TIME = -2

_OUTCOME_BY_CODE = {
    1: LocationUpdateOutcome.APPLIED,
    0: LocationUpdateOutcome.DUPLICATE,
    -1: LocationUpdateOutcome.STALE,
}


def _normalise_utc(value: datetime) -> datetime:
    """Reject naive timestamps and normalise aware values to UTC."""
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("live-location timestamps must include a timezone offset")
    return value.astimezone(UTC)


def _to_epoch_milliseconds(value: datetime) -> int:
    """Convert an aware timestamp to integer epoch milliseconds."""
    return round(_normalise_utc(value).timestamp() * 1000)


def serialize_location(location: LiveLocationWrite) -> dict[str, str]:
    """Serialise a write model into Redis hash fields (all strings).

    ``heading`` and ``shipment_id`` use an empty string for ``None`` because
    Redis hashes cannot store null values.
    """
    recorded_at = _normalise_utc(location.recorded_at)
    received_at = _normalise_utc(location.received_at)
    return {
        "vehicle_id": str(location.vehicle_id),
        "event_id": str(location.event_id),
        "latitude": repr(float(location.latitude)),
        "longitude": repr(float(location.longitude)),
        "speed_kmh": repr(float(location.speed_kmh)),
        "heading": "" if location.heading is None else repr(float(location.heading)),
        "recorded_at": recorded_at.isoformat(),
        "recorded_at_ms": str(_to_epoch_milliseconds(recorded_at)),
        "received_at": received_at.isoformat(),
        "received_at_ms": str(_to_epoch_milliseconds(received_at)),
        "shipment_id": "" if location.shipment_id is None else str(location.shipment_id),
    }


def deserialize_location(fields: dict[str, Any]) -> LiveLocationRecord | None:
    """Deserialise Redis hash fields into a validated record.

    Returns ``None`` for an empty hash. A partially written or corrupt hash
    raises :class:`ValueError`/``pydantic.ValidationError`` rather than
    returning a half-valid location.
    """
    if not fields:
        return None

    def optional_text(name: str) -> str | None:
        value = fields.get(name)
        if value is None or value == "":
            return None
        return str(value)

    heading = optional_text("heading")
    shipment_id = optional_text("shipment_id")
    return LiveLocationRecord.model_validate(
        {
            "vehicle_id": fields["vehicle_id"],
            "event_id": fields["event_id"],
            "latitude": float(fields["latitude"]),
            "longitude": float(fields["longitude"]),
            "speed_kmh": float(fields["speed_kmh"]),
            "heading": None if heading is None else float(heading),
            "recorded_at": fields["recorded_at"],
            "received_at": fields["received_at"],
            "shipment_id": shipment_id,
        }
    )


def _chunks(members: list[str]) -> Iterator[list[str]]:
    for start in range(0, len(members), SCAN_BATCH_SIZE):
        yield members[start : start + SCAN_BATCH_SIZE]


class LiveLocationRepository:
    """Atomic Redis reads and writes for live vehicle state.

    Without ``namespace`` the repository *follows the active projection*:
    reads resolve the active pointer first and writes go through the routing
    script (dual-writing to a shadow while a rebuild is registered). With
    ``namespace`` it is pinned to exactly that namespace, which is how the
    rebuild worker fills a shadow projection.
    """

    def __init__(
        self,
        client: Redis,
        *,
        prefix: str = "fleetpulse",
        namespace: str | None = None,
        max_future_skew_seconds: int | None = None,
    ) -> None:
        self._client = client
        self._pinned = namespace is not None
        self._keys = LiveLocationKeys(prefix, namespace)
        self._policy = (
            configured_policy()
            if max_future_skew_seconds is None
            else EventTimePolicy(max_future_skew_seconds=max_future_skew_seconds)
        )

    @property
    def keys(self) -> LiveLocationKeys:
        """Pinned keys, or the legacy keys for a repository that follows active.

        For a following repository the legacy layout is only the *default*;
        after a rebuild activates a namespace use :meth:`resolve_keys`.
        """
        return self._keys

    @property
    def namespace(self) -> str | None:
        """The pinned namespace, or ``None`` when following the active one."""
        return self._keys.namespace if self._pinned else None

    async def resolve_keys(self) -> LiveLocationKeys:
        """Return the keys of the namespace this repository currently reads."""
        if self._pinned:
            return self._keys
        try:
            active = await cast(Awaitable[str | None], self._client.get(self._keys.active_pointer))
        except (RedisError, OSError, TimeoutError) as exc:
            logger.warning("Active projection lookup failed (%s)", type(exc).__name__)
            raise LiveLocationStoreError("active projection lookup failed") from exc
        return LiveLocationKeys(self._keys.prefix, active or None)

    async def apply(self, location: LiveLocationWrite) -> LocationUpdateOutcome:
        """Atomically write a newer observation and refresh the GEO index.

        Repeated delivery of the same event returns
        :attr:`LocationUpdateOutcome.DUPLICATE`; an older observation (or an
        equal timestamp whose ``event_id`` loses the deterministic tie-break)
        returns :attr:`LocationUpdateOutcome.STALE`. Neither mutates Redis.
        """
        started = time.perf_counter()
        try:
            outcome = await self._apply(location)
        except LiveLocationRejectedError:
            REDIS_OPERATIONS.labels("apply", "rejected").inc()
            raise
        except LiveLocationStoreError:
            REDIS_OPERATIONS.labels("apply", "error").inc()
            raise
        REDIS_OPERATIONS.labels("apply", outcome.value).inc()
        REDIS_DURATION.labels("apply").observe(time.perf_counter() - started)
        return outcome

    async def _apply(self, location: LiveLocationWrite) -> LocationUpdateOutcome:
        if abs(location.latitude) > GEO_MAX_LATITUDE:
            raise LiveLocationRejectedError(
                f"latitude is outside the Redis GEO range of +/-{GEO_MAX_LATITUDE}"
            )
        fields = serialize_location(location)
        arguments = [
            fields["vehicle_id"],
            fields["event_id"],
            fields["recorded_at_ms"],
            fields["latitude"],
            fields["longitude"],
            fields["speed_kmh"],
            fields["heading"],
            fields["recorded_at"],
            fields["received_at"],
            fields["received_at_ms"],
            fields["shipment_id"],
            "pinned" if self._pinned else "route",
            self._keys.prefix,
            self._keys.namespace or "",
            str(self._policy.max_future_skew_ms),
        ]
        try:
            result = await cast(
                Awaitable[Any],
                self._client.eval(
                    UPDATE_SCRIPT,
                    2,
                    self._keys.active_pointer,
                    self._keys.shadow_pointer,
                    *arguments,
                ),
            )
        except (RedisError, OSError, TimeoutError) as exc:
            logger.warning(
                "Live-location update failed for vehicle %s (%s)",
                location.vehicle_id,
                type(exc).__name__,
            )
            raise LiveLocationStoreError("live-location update failed") from exc

        if result is not None and int(result) == _REJECTED_EVENT_TIME:
            EVENT_TIME_REJECTIONS.labels("redis", EventTimeViolation.FUTURE_TIMESTAMP.value).inc()
            raise LiveLocationRejectedError(
                "recorded_at is more than "
                f"{self._policy.max_future_skew_seconds} s after received_at"
            )
        try:
            outcome = _OUTCOME_BY_CODE[int(result)]
        except (KeyError, TypeError, ValueError) as exc:
            raise LiveLocationStoreError("live-location update returned an unknown result") from exc
        return outcome

    async def latest(self, vehicle_id: UUID) -> LiveLocationRecord | None:
        """Return the stored latest location or ``None`` when never seen.

        A hash that exists but cannot be deserialised is reported as a store
        error rather than a ``None`` result, because silently treating corrupt
        data as "vehicle unknown" would be misleading for a single lookup.
        """
        keys = await self.resolve_keys()
        try:
            fields = await cast(
                Awaitable[dict[str, Any]],
                self._client.hgetall(keys.location(vehicle_id)),
            )
        except (RedisError, OSError, TimeoutError) as exc:
            logger.warning(
                "Live-location read failed for vehicle %s (%s)",
                vehicle_id,
                type(exc).__name__,
            )
            raise LiveLocationStoreError("live-location read failed") from exc
        try:
            return deserialize_location(fields)
        except (ValueError, KeyError, TypeError) as exc:
            logger.warning(
                "Malformed live-location hash for vehicle %s (%s)",
                vehicle_id,
                type(exc).__name__,
            )
            raise LiveLocationStoreError("live-location record is malformed") from exc

    async def count_indexed(self) -> int:
        """Return the number of members in the GEO index.

        This is the instantaneous index cardinality, not a snapshot that stays
        valid across a paginated request sequence.
        """
        keys = await self.resolve_keys()
        try:
            total = await cast(Awaitable[int], self._client.zcard(keys.geo))
        except (RedisError, OSError, TimeoutError) as exc:
            logger.warning("Live-location index count failed (%s)", type(exc).__name__)
            raise LiveLocationStoreError("live-location index count failed") from exc
        return int(total)

    async def page_indexed(self, *, offset: int, limit: int) -> list[LiveLocationRecord]:
        """Return one rank-ordered page of the GEO index.

        ``ZRANGE`` over the existing GEO sorted set is deterministic for a
        fixed dataset: members are ordered by their geohash score and then
        lexicographically. No key scan is performed and only ``limit`` hashes
        are fetched, in one pipeline. A member whose hash disappeared between
        the range read and the pipeline is skipped.
        """
        if offset < 0:
            raise ValueError("offset must not be negative")
        if limit < 1:
            raise ValueError("limit must be at least 1")
        keys = await self.resolve_keys()
        members = await self._index_members(keys, offset, offset + limit - 1)
        return await self._fetch_records(keys, members)

    async def scan_indexed(
        self,
        *,
        batch_size: int = SCAN_BATCH_SIZE,
    ) -> AsyncIterator[list[LiveLocationRecord]]:
        """Stream the GEO index in bounded, rank-ordered batches.

        Used only when freshness filtering needs every hash. The whole index is
        visited with ``ZRANGE`` rank windows (never ``KEYS``); each window is
        fetched with one pipeline and the caller can stop early. This is
        ``O(N)`` in the number of indexed vehicles, unlike unfiltered paging.
        """
        if batch_size < 1:
            raise ValueError("batch_size must be at least 1")
        # One namespace for the whole scan, even if a rebuild activates a new
        # one meanwhile: the superseded namespace outlives the cleanup grace.
        keys = await self.resolve_keys()
        start = 0
        while True:
            members = await self._index_members(keys, start, start + batch_size - 1)
            if not members:
                return
            records = await self._fetch_records(keys, members)
            if records:
                yield records
            start += len(members)

    def among(self, vehicle_ids: Collection[UUID]) -> "FleetLocationIndex":
        """The same reads restricted to ``vehicle_ids`` (one tenant's fleet)."""
        return FleetLocationIndex(self, vehicle_ids)

    async def ordered_members(
        self, keys: LiveLocationKeys, vehicle_ids: Collection[UUID]
    ) -> list[str]:
        """The indexed ones of ``vehicle_ids``, in the index's own order."""
        candidates = [str(vehicle_id) for vehicle_id in vehicle_ids]
        scored: list[tuple[float, str]] = []
        try:
            for chunk in _chunks(candidates):
                scores = await self._client.zmscore(keys.geo, chunk)
                scored.extend(
                    (float(score), member)
                    for member, score in zip(chunk, scores, strict=True)
                    if score is not None
                )
        except (RedisError, OSError, TimeoutError) as exc:
            logger.warning("Live-location index read failed (%s)", type(exc).__name__)
            raise LiveLocationStoreError("live-location index read failed") from exc
        return [member for _, member in sorted(scored)]

    async def positions(
        self, keys: LiveLocationKeys, vehicle_ids: Collection[UUID]
    ) -> list[tuple[str, float, float]]:
        """``(member, latitude, longitude)`` of the indexed ones of ``vehicle_ids``."""
        candidates = [str(vehicle_id) for vehicle_id in vehicle_ids]
        found: list[tuple[str, float, float]] = []
        try:
            for chunk in _chunks(candidates):
                positions = await self._client.geopos(keys.geo, *chunk)
                found.extend(
                    (member, float(position[1]), float(position[0]))
                    for member, position in zip(chunk, positions, strict=True)
                    if position is not None
                )
        except (RedisError, OSError, TimeoutError) as exc:
            logger.warning("Geo coordinate read failed (%s)", type(exc).__name__)
            raise LiveLocationStoreError("geo coordinate read failed") from exc
        return found

    async def fetch(
        self, keys: LiveLocationKeys, members: Sequence[str]
    ) -> list[LiveLocationRecord]:
        return await self._fetch_records(keys, members)

    async def _index_members(self, keys: LiveLocationKeys, start: int, stop: int) -> list[str]:
        try:
            raw = await cast(
                Awaitable[list[str]],
                self._client.zrange(keys.geo, start, stop),
            )
        except (RedisError, OSError, TimeoutError) as exc:
            logger.warning("Live-location index read failed (%s)", type(exc).__name__)
            raise LiveLocationStoreError("live-location index read failed") from exc
        return [str(member) for member in raw]

    async def _fetch_records(
        self,
        keys: LiveLocationKeys,
        members: Sequence[str],
    ) -> list[LiveLocationRecord]:
        """Fetch hashes for ``members``, preserving their order."""
        records = await self._fetch_records_by_member(keys, members)
        return [records[member] for member in members if member in records]

    async def _fetch_records_by_member(
        self,
        namespace_keys: LiveLocationKeys,
        members: Sequence[str],
    ) -> dict[str, LiveLocationRecord]:
        """Fetch many hashes with one pipeline and skip malformed entries."""
        if not members:
            return {}

        keys: list[tuple[str, str]] = []
        for member in members:
            try:
                vehicle_id = UUID(member)
            except (ValueError, TypeError):
                logger.warning("Skipping malformed live-location GEO member")
                continue
            keys.append((member, namespace_keys.location(vehicle_id)))
        if not keys:
            return {}

        try:
            async with self._client.pipeline(transaction=False) as pipeline:
                for _, key in keys:
                    pipeline.hgetall(key)
                results = await cast(Awaitable[list[Any]], pipeline.execute())
        except (RedisError, OSError, TimeoutError) as exc:
            logger.warning("Live-location batch read failed (%s)", type(exc).__name__)
            raise LiveLocationStoreError("live-location batch read failed") from exc

        records: dict[str, LiveLocationRecord] = {}
        for (member, _), fields in zip(keys, results, strict=False):
            try:
                record = deserialize_location(fields)
            except (ValueError, KeyError, TypeError) as exc:
                logger.warning(
                    "Skipping malformed live-location hash for member %s (%s)",
                    member,
                    type(exc).__name__,
                )
                continue
            if record is not None:
                records[member] = record
        return records

    async def coordinates(self, vehicle_id: UUID) -> tuple[float, float] | None:
        """Return ``(latitude, longitude)`` from the GEO index, if present."""
        keys = await self.resolve_keys()
        try:
            positions = await self._client.geopos(keys.geo, str(vehicle_id))
        except (RedisError, OSError, TimeoutError) as exc:
            logger.warning(
                "Geo coordinate read failed for vehicle %s (%s)",
                vehicle_id,
                type(exc).__name__,
            )
            raise LiveLocationStoreError("geo coordinate read failed") from exc
        if not positions or positions[0] is None:
            return None
        longitude, latitude = positions[0]
        return float(latitude), float(longitude)

    async def nearby(
        self,
        latitude: float,
        longitude: float,
        radius_km: float,
        *,
        limit: int = 50,
    ) -> list[NearbyVehicle]:
        """Return vehicles within ``radius_km``, nearest first."""
        if radius_km <= 0:
            raise ValueError("radius_km must be positive")
        if limit < 1:
            raise ValueError("limit must be at least 1")
        keys = await self.resolve_keys()
        try:
            results = await self._client.geosearch(
                keys.geo,
                longitude=longitude,
                latitude=latitude,
                radius=radius_km,
                unit="km",
                sort="ASC",
                count=limit,
                withdist=True,
                withcoord=True,
            )
        except (RedisError, OSError, TimeoutError) as exc:
            logger.warning("Geo radius query failed (%s)", type(exc).__name__)
            raise LiveLocationStoreError("geo radius query failed") from exc

        vehicles: list[NearbyVehicle] = []
        for entry in results:
            member, distance, position = entry
            entry_longitude, entry_latitude = position
            vehicles.append(
                NearbyVehicle(
                    vehicle_id=UUID(str(member)),
                    latitude=float(entry_latitude),
                    longitude=float(entry_longitude),
                    distance_km=float(distance),
                )
            )
        return vehicles

    async def nearby_records(
        self,
        latitude: float,
        longitude: float,
        radius_km: float,
        *,
        limit: int = 50,
    ) -> list[NearbyLocationRecord]:
        """Return nearby vehicles with their full stored location hash.

        ``GEOSEARCH`` supplies the distance ordering; all matching hashes are
        then fetched with one pipeline instead of one round trip per vehicle.
        GEO members without a readable hash are skipped so the response never
        mixes indexed coordinates with missing freshness data.
        """
        if radius_km <= 0:
            raise ValueError("radius_km must be positive")
        if limit < 1:
            raise ValueError("limit must be at least 1")
        keys = await self.resolve_keys()
        try:
            results = await self._client.geosearch(
                keys.geo,
                longitude=longitude,
                latitude=latitude,
                radius=radius_km,
                unit="km",
                sort="ASC",
                count=limit,
                withdist=True,
                withcoord=True,
            )
        except (RedisError, OSError, TimeoutError) as exc:
            logger.warning("Geo radius query failed (%s)", type(exc).__name__)
            raise LiveLocationStoreError("geo radius query failed") from exc

        members = [str(entry[0]) for entry in results]
        records = await self._fetch_records_by_member(keys, members)
        nearby: list[NearbyLocationRecord] = []
        for entry in results:
            member, distance, _position = entry
            record = records.get(str(member))
            if record is None:
                continue
            nearby.append(
                NearbyLocationRecord(
                    location=record,
                    distance_km=float(distance),
                )
            )
        return nearby

    async def delete(self, vehicle_id: UUID) -> None:
        """Remove one vehicle from both the hash and the GEO index."""
        keys = await self.resolve_keys()
        try:
            async with self._client.pipeline(transaction=True) as pipeline:
                pipeline.delete(keys.location(vehicle_id))
                pipeline.zrem(keys.geo, str(vehicle_id))
                await pipeline.execute()
        except (RedisError, OSError, TimeoutError) as exc:
            raise LiveLocationStoreError("live-location delete failed") from exc


# Remediation of one poisoned entry in one namespace. Re-checks, atomically,
# that the stored entry is *still* poisoned (same rule as UPDATE_SCRIPT), so a
# valid observation written concurrently is never overwritten or deleted.
#
# KEYS[1] = location hash, KEYS[2] = GEO index.
# ARGV[1] = max_future_skew_ms, ARGV[2] = vehicle_id (GEO member),
# ARGV[3] = "replace" | "delete", ARGV[4..14] = replacement fields in the
# order of _REPAIR_FIELDS (only for "replace").
# Returns 1 = replaced, 2 = removed, 0 = skipped (absent or no longer poisoned).
REPAIR_SCRIPT = """
local skew_ms = tonumber(ARGV[1])
local stored = redis.call('HMGET', KEYS[1], 'recorded_at_ms', 'received_at_ms')
local recorded_ms = tonumber(stored[1] or '')
if not recorded_ms then return 0 end
local received_ms = tonumber(stored[2] or '')
local t = redis.call('TIME')
local now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local poisoned = (received_ms and recorded_ms > received_ms + skew_ms)
  or recorded_ms > now_ms + skew_ms
if not poisoned then return 0 end
if ARGV[3] == 'delete' then
  redis.call('DEL', KEYS[1])
  redis.call('ZREM', KEYS[2], ARGV[2])
  return 2
end
redis.call('DEL', KEYS[1])
redis.call('HSET', KEYS[1],
  'vehicle_id', ARGV[4], 'event_id', ARGV[5], 'latitude', ARGV[6],
  'longitude', ARGV[7], 'speed_kmh', ARGV[8], 'heading', ARGV[9],
  'recorded_at', ARGV[10], 'recorded_at_ms', ARGV[11], 'received_at', ARGV[12],
  'received_at_ms', ARGV[13], 'shipment_id', ARGV[14])
redis.call('GEOADD', KEYS[2], ARGV[7], ARGV[6], ARGV[2])
return 1
"""

_REPAIR_FIELDS = (
    "vehicle_id",
    "event_id",
    "latitude",
    "longitude",
    "speed_kmh",
    "heading",
    "recorded_at",
    "recorded_at_ms",
    "received_at",
    "received_at_ms",
    "shipment_id",
)


class FleetLocationIndex:
    """Index reads for one tenant's vehicles.

    The projection is one GEO index for the whole deployment, so a search of
    it cannot be filtered afterwards: another fleet could fill the result
    window. These reads start from the tenant's vehicle ids (PostgreSQL knows
    who owns what) and are O(fleet size), whatever the size of the deployment.
    """

    def __init__(self, repository: LiveLocationRepository, vehicle_ids: Collection[UUID]) -> None:
        self._repository = repository
        self._vehicle_ids = vehicle_ids
        self._resolved: tuple[LiveLocationKeys, list[str]] | None = None

    async def _members(self) -> tuple[LiveLocationKeys, list[str]]:
        # Once per request: the count and the page come from the same state.
        if self._resolved is None:
            keys = await self._repository.resolve_keys()
            self._resolved = (
                keys,
                await self._repository.ordered_members(keys, self._vehicle_ids),
            )
        return self._resolved

    async def count_indexed(self) -> int:
        return len((await self._members())[1])

    async def page_indexed(self, *, offset: int, limit: int) -> list[LiveLocationRecord]:
        keys, members = await self._members()
        return await self._repository.fetch(keys, members[offset : offset + limit])

    async def scan_indexed(
        self, *, batch_size: int = SCAN_BATCH_SIZE
    ) -> AsyncIterator[list[LiveLocationRecord]]:
        keys, members = await self._members()
        for start in range(0, len(members), batch_size):
            records = await self._repository.fetch(keys, members[start : start + batch_size])
            if records:
                yield records

    async def nearby_records(
        self, latitude: float, longitude: float, radius_km: float, *, limit: int = 50
    ) -> list[NearbyLocationRecord]:
        keys = await self._repository.resolve_keys()
        within = sorted(
            (distance_km, member)
            for member, lat, lon in await self._repository.positions(keys, self._vehicle_ids)
            if (distance_km := haversine_meters((latitude, longitude), (lat, lon)) / 1000)
            <= radius_km
        )[:limit]
        distances = {member: distance for distance, member in within}
        records = await self._repository.fetch(keys, [member for _, member in within])
        return [
            NearbyLocationRecord(location=record, distance_km=distances[str(record.vehicle_id)])
            for record in records
        ]


class RepairOutcome(StrEnum):
    REPLACED = "replaced"
    REMOVED = "removed"
    SKIPPED = "skipped"


_REPAIR_OUTCOMES = {1: RepairOutcome.REPLACED, 2: RepairOutcome.REMOVED, 0: RepairOutcome.SKIPPED}


class PoisonedLocationRepair:
    """Find and repair future-dated live-location entries, one namespace at a time.

    Used only by event-time remediation. Detection here is a cheap pre-filter;
    :data:`REPAIR_SCRIPT` re-checks atomically before changing anything.
    """

    def __init__(self, client: Redis, *, prefix: str, max_future_skew_seconds: int) -> None:
        self._client = client
        self._prefix = prefix
        self._skew_ms = max_future_skew_seconds * 1000

    def keys(self, namespace: str | None) -> LiveLocationKeys:
        return LiveLocationKeys(self._prefix, namespace)

    def is_poisoned(self, recorded_ms: int, received_ms: int | None, now_ms: int) -> bool:
        if received_ms is not None and recorded_ms > received_ms + self._skew_ms:
            return True
        return recorded_ms > now_ms + self._skew_ms

    async def scan_poisoned(
        self, namespace: str | None, *, batch_size: int = SCAN_BATCH_SIZE
    ) -> AsyncIterator[list[UUID]]:
        """Yield batches of vehicle ids whose entry in ``namespace`` looks poisoned.

        ``ZSCAN`` returns every member present for the whole iteration, even
        while live writes continue; at most one batch is held in memory.
        """
        keys = self.keys(namespace)
        cursor = 0
        try:
            while True:
                cursor, entries = await cast(
                    Awaitable[tuple[int, list[tuple[Any, float]]]],
                    self._client.zscan(keys.geo, cursor=cursor, count=batch_size),
                )
                members = [str(member) for member, _score in entries]
                if members:
                    async with self._client.pipeline(transaction=False) as pipeline:
                        for member in members:
                            pipeline.hmget(
                                f"{keys.base}:location:{member}",
                                ["recorded_at_ms", "received_at_ms"],
                            )
                        rows = await cast(Awaitable[list[Any]], pipeline.execute())
                    now_ms = int(time.time() * 1000)
                    found: list[UUID] = []
                    for member, row in zip(members, rows, strict=True):
                        recorded = _int_or_none(row[0])
                        if recorded is None:
                            continue
                        if self.is_poisoned(recorded, _int_or_none(row[1]), now_ms):
                            try:
                                found.append(UUID(member))
                            except ValueError:
                                continue
                    if found:
                        yield found
                if int(cursor) == 0:
                    return
        except (RedisError, OSError, TimeoutError) as exc:
            logger.warning("Poisoned-entry scan failed (%s)", type(exc).__name__)
            raise LiveLocationStoreError("poisoned-entry scan failed") from exc

    async def repair(
        self,
        vehicle_id: UUID,
        namespace: str | None,
        replacement: LiveLocationWrite | None,
    ) -> RepairOutcome:
        """Replace (or, without valid telemetry, remove) a still-poisoned entry."""
        keys = self.keys(namespace)
        arguments: list[str] = [str(self._skew_ms), str(vehicle_id)]
        if replacement is None:
            arguments.append("delete")
        else:
            if abs(replacement.latitude) > GEO_MAX_LATITUDE:
                # Redis cannot index it; removing the poisoned entry is the
                # only safe repair (same rule as LiveLocationRejectedError).
                arguments.append("delete")
            else:
                fields = serialize_location(replacement)
                arguments.append("replace")
                arguments.extend(fields[name] for name in _REPAIR_FIELDS)
        try:
            result = await cast(
                Awaitable[Any],
                self._client.eval(
                    REPAIR_SCRIPT, 2, keys.location(vehicle_id), keys.geo, *arguments
                ),
            )
        except (RedisError, OSError, TimeoutError) as exc:
            logger.warning(
                "Poisoned-entry repair failed for vehicle %s (%s)",
                vehicle_id,
                type(exc).__name__,
            )
            raise LiveLocationStoreError("poisoned-entry repair failed") from exc
        try:
            return _REPAIR_OUTCOMES[int(result)]
        except (KeyError, TypeError, ValueError) as exc:
            raise LiveLocationStoreError("unknown poisoned-entry repair result") from exc


def _int_or_none(value: object) -> int | None:
    if value is None:
        return None
    try:
        return int(cast(Any, value))
    except (TypeError, ValueError):
        return None
