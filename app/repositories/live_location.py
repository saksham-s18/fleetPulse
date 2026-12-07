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
from collections.abc import AsyncIterator, Awaitable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, cast
from uuid import UUID

from redis.asyncio import Redis
from redis.exceptions import RedisError

from app.observability.metrics import REDIS_DURATION, REDIS_OPERATIONS
from app.schemas.live_location import (
    LiveLocationRecord,
    LiveLocationWrite,
    LocationUpdateOutcome,
    NearbyLocationRecord,
    NearbyVehicle,
)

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


# Atomic compare-and-set. Returns 1 when applied, 0 for an exact duplicate and
# -1 for an observation older than (or losing the tie-break to) the stored one.
#
# KEYS[1] = active-namespace pointer, KEYS[2] = shadow-namespace pointer.
# ARGV: vehicle_id, event_id, recorded_at_ms, latitude, longitude, speed_kmh,
#       heading, recorded_at, received_at, received_at_ms, shipment_id,
#       mode ("route" | "pinned"), prefix, namespace (pinned mode only).
#
# "route" resolves the active namespace inside this script and, while a shadow
# rebuild is registered, applies the same write to the shadow as well; the
# result reported to the caller is the active namespace's. "pinned" writes to
# exactly one namespace and is used by the rebuild worker itself.
#
# Keys are built from the prefix because the target namespace is only known
# after reading the pointers. That is valid on a single Redis node (the
# deployment this project targets) but not on Redis Cluster.
UPDATE_SCRIPT = """
local function base(prefix, ns)
  if ns == '' then return prefix .. ':live' end
  return prefix .. ':ns:' .. ns .. ':live'
end

local function compare_and_set(hash_key, geo_key)
  local existing_ms = redis.call('HGET', hash_key, 'recorded_at_ms')
  if existing_ms then
    local existing_event = redis.call('HGET', hash_key, 'event_id') or ''
    local existing_number = tonumber(existing_ms)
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
    ) -> None:
        self._client = client
        self._pinned = namespace is not None
        self._keys = LiveLocationKeys(prefix, namespace)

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
