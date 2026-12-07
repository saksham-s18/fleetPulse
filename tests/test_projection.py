"""Unit tests for projection namespaces and the shadow-rebuild primitives.

``fakeredis`` evaluates the real Lua scripts, so the routing, dual-write and
atomic-activation contracts are exercised against the production code paths
without a Redis server. End-to-end rebuilds against real services live in
``tests/integration/test_projection_rebuild.py``.
"""

from collections.abc import AsyncIterator, Awaitable
from datetime import UTC, datetime, timedelta
from typing import cast
from uuid import UUID, uuid4

import fakeredis.aioredis
import pytest
import pytest_asyncio
from redis.asyncio import Redis
from redis.exceptions import ConnectionError as RedisConnectionError

from app.repositories.live_location import (
    LiveLocationKeys,
    LiveLocationRepository,
    LiveLocationStoreError,
    validate_namespace,
)
from app.repositories.projection import (
    ProjectionError,
    ProjectionRepository,
    ProjectionStateError,
)
from app.schemas.live_location import LiveLocationWrite, LocationUpdateOutcome

PREFIX = "fleetpulse-test"
BASE = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)


def write(
    vehicle_id: UUID, *, seconds: int, event_id: UUID | None = None, latitude: float = 48.0
) -> LiveLocationWrite:
    moment = BASE + timedelta(seconds=seconds)
    return LiveLocationWrite(
        vehicle_id=vehicle_id,
        event_id=event_id or uuid4(),
        latitude=latitude,
        longitude=11.0,
        speed_kmh=12.0,
        heading=None,
        recorded_at=moment,
        received_at=moment,
    )


async def seed_namespace(
    client: fakeredis.aioredis.FakeRedis,
    namespace: str | None,
    vehicle_id: UUID,
    *,
    seconds: int,
    event_id: UUID | None = None,
) -> None:
    """Create the state ``verify`` reads (index member + hash) without GEO commands.

    fakeredis emulates GEO sets with geohash strings as scores, which ``ZSCAN``
    cannot return; real Redis (covered by the integration suite) can. Verification
    only needs the member list and the ordering fields, so a plain sorted set is
    an exact stand-in here.

    Without an explicit ``event_id`` the observation id is the vehicle id, so the same
    vehicle seeded in two namespaces at one instant holds the *same* observation.
    """
    keys = LiveLocationKeys(PREFIX, namespace)
    moment = BASE + timedelta(seconds=seconds)
    await client.zadd(keys.geo, {str(vehicle_id): 1.0})
    await cast(
        Awaitable[int],
        client.hset(
            keys.location(vehicle_id),
            mapping={
                "recorded_at_ms": str(int(moment.timestamp() * 1000)),
                "event_id": str(event_id or vehicle_id),
            },
        ),
    )


@pytest_asyncio.fixture
async def client() -> AsyncIterator[fakeredis.aioredis.FakeRedis]:
    redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
    try:
        yield redis
    finally:
        await redis.aclose()


@pytest.fixture
def projection(client: fakeredis.aioredis.FakeRedis) -> ProjectionRepository:
    return ProjectionRepository(cast(Redis, client), prefix=PREFIX)


@pytest.fixture
def live(client: fakeredis.aioredis.FakeRedis) -> LiveLocationRepository:
    return LiveLocationRepository(cast(Redis, client), prefix=PREFIX)


def pinned(client: fakeredis.aioredis.FakeRedis, namespace: str) -> LiveLocationRepository:
    return LiveLocationRepository(cast(Redis, client), prefix=PREFIX, namespace=namespace)


async def stored_event(
    client: fakeredis.aioredis.FakeRedis, namespace: str | None, vehicle_id: UUID
) -> str | None:
    return await cast(
        Awaitable[str | None],
        client.hget(LiveLocationKeys(PREFIX, namespace).location(vehicle_id), "event_id"),
    )


def test_namespaced_key_layout_is_disjoint_from_the_legacy_layout() -> None:
    vehicle_id = UUID("0b6f2c9a-1d2e-4f3a-8b7c-9d0e1f2a3b4c")
    legacy = LiveLocationKeys(PREFIX)
    versioned = LiveLocationKeys(PREFIX, "abc123")

    assert legacy.geo == f"{PREFIX}:live:geo"
    assert versioned.geo == f"{PREFIX}:ns:abc123:live:geo"
    assert versioned.location(vehicle_id) == f"{PREFIX}:ns:abc123:live:location:{vehicle_id}"
    assert legacy.active_pointer == versioned.active_pointer == f"{PREFIX}:projection:active"
    assert legacy.shadow_pointer == f"{PREFIX}:projection:shadow"
    # Deleting the legacy pattern can never match a namespaced key and vice versa.
    assert not versioned.geo.startswith(f"{PREFIX}:live:")
    assert not legacy.geo.startswith(f"{PREFIX}:ns:")


@pytest.mark.parametrize("namespace", ["", "has space", "a:b", "a*", "x" * 65, "ünï", "../x"])
def test_unsafe_namespaces_are_rejected(namespace: str) -> None:
    with pytest.raises(ValueError):
        validate_namespace(namespace)
    with pytest.raises(ValueError):
        LiveLocationKeys(PREFIX, namespace)


@pytest.mark.asyncio
async def test_without_pointers_writes_and_reads_use_the_legacy_layout(
    client: fakeredis.aioredis.FakeRedis, live: LiveLocationRepository
) -> None:
    vehicle_id, event_id = uuid4(), uuid4()

    assert await live.apply(write(vehicle_id, seconds=0, event_id=event_id)) is (
        LocationUpdateOutcome.APPLIED
    )

    assert await stored_event(client, None, vehicle_id) == str(event_id)
    record = await live.latest(vehicle_id)
    assert record is not None and record.event_id == event_id
    assert await client.keys(f"{PREFIX}:ns:*") == []


@pytest.mark.asyncio
async def test_registered_shadow_receives_every_live_write(
    client: fakeredis.aioredis.FakeRedis,
    live: LiveLocationRepository,
    projection: ProjectionRepository,
) -> None:
    assert await projection.register_shadow("shadow1")
    vehicle_id, event_id = uuid4(), uuid4()

    await live.apply(write(vehicle_id, seconds=0, event_id=event_id))

    assert await stored_event(client, None, vehicle_id) == str(event_id)  # active still served
    assert await stored_event(client, "shadow1", vehicle_id) == str(event_id)  # and mirrored
    assert await client.zcard(LiveLocationKeys(PREFIX, "shadow1").geo) == 1


@pytest.mark.asyncio
async def test_dual_write_keeps_per_namespace_compare_and_set(
    client: fakeredis.aioredis.FakeRedis,
    live: LiveLocationRepository,
    projection: ProjectionRepository,
) -> None:
    """A shadow that already holds a newer observation is not regressed by live traffic."""
    vehicle_id = uuid4()
    newer_event, older_event = uuid4(), uuid4()
    assert await projection.register_shadow("shadow1")
    # The rebuild already replayed a newer row into the shadow...
    assert (
        await pinned(client, "shadow1").apply(write(vehicle_id, seconds=60, event_id=newer_event))
        is LocationUpdateOutcome.APPLIED
    )

    # ...then a delayed, older live event arrives: active takes it, shadow refuses it.
    outcome = await live.apply(write(vehicle_id, seconds=10, event_id=older_event))

    assert outcome is LocationUpdateOutcome.APPLIED  # the active namespace had nothing newer
    assert await stored_event(client, None, vehicle_id) == str(older_event)
    assert await stored_event(client, "shadow1", vehicle_id) == str(newer_event)


@pytest.mark.asyncio
async def test_pinned_writes_touch_only_their_namespace(
    client: fakeredis.aioredis.FakeRedis,
    projection: ProjectionRepository,
) -> None:
    assert await projection.register_shadow("shadow1")
    vehicle_id, event_id = uuid4(), uuid4()

    await pinned(client, "shadow1").apply(write(vehicle_id, seconds=0, event_id=event_id))

    assert await stored_event(client, "shadow1", vehicle_id) == str(event_id)
    assert await stored_event(client, None, vehicle_id) is None


@pytest.mark.asyncio
async def test_activation_switches_readers_and_writers_atomically(
    client: fakeredis.aioredis.FakeRedis,
    live: LiveLocationRepository,
    projection: ProjectionRepository,
) -> None:
    vehicle_id, old_event, rebuilt_event, after_event = uuid4(), uuid4(), uuid4(), uuid4()
    await live.apply(write(vehicle_id, seconds=0, event_id=old_event))
    assert await projection.register_shadow("shadow1")
    await pinned(client, "shadow1").apply(write(vehicle_id, seconds=5, event_id=rebuilt_event))
    assert await projection.active_namespace() is None

    result = await projection.activate("shadow1")

    assert result.previous is None and not result.already_active
    assert await projection.active_namespace() == "shadow1"
    assert await projection.shadow_namespace() is None  # registration is dropped atomically
    record = await live.latest(vehicle_id)
    assert record is not None and record.event_id == rebuilt_event  # readers follow the pointer
    # Writers follow it too and no longer touch the superseded layout.
    await live.apply(write(vehicle_id, seconds=20, event_id=after_event))
    assert await stored_event(client, "shadow1", vehicle_id) == str(after_event)
    assert await stored_event(client, None, vehicle_id) == str(old_event)


@pytest.mark.asyncio
async def test_activation_is_idempotent_and_reports_the_previous_namespace(
    projection: ProjectionRepository,
) -> None:
    assert await projection.register_shadow("first")
    await projection.activate("first")
    assert await projection.register_shadow("second")

    result = await projection.activate("second")
    assert result.previous == "first" and not result.already_active

    again = await projection.activate("second")
    assert again.already_active
    assert await projection.active_namespace() == "second"


@pytest.mark.asyncio
async def test_activation_requires_the_registered_shadow(
    projection: ProjectionRepository,
) -> None:
    with pytest.raises(ProjectionStateError):
        await projection.activate("never-registered")
    assert await projection.register_shadow("one")
    with pytest.raises(ProjectionStateError):
        await projection.activate("two")  # a different namespace is the shadow
    assert await projection.active_namespace() is None


@pytest.mark.asyncio
async def test_only_one_shadow_can_be_registered_at_a_time(
    projection: ProjectionRepository,
) -> None:
    assert await projection.register_shadow("one")
    assert await projection.register_shadow("one")  # same owner re-registering is fine
    assert not await projection.register_shadow("two")
    assert await projection.shadow_namespace() == "one"


@pytest.mark.asyncio
async def test_discarding_a_shadow_removes_only_its_keys(
    client: fakeredis.aioredis.FakeRedis,
    live: LiveLocationRepository,
    projection: ProjectionRepository,
) -> None:
    vehicle_id, event_id = uuid4(), uuid4()
    await live.apply(write(vehicle_id, seconds=0, event_id=event_id))
    assert await projection.register_shadow("shadow1")
    await pinned(client, "shadow1").apply(write(vehicle_id, seconds=1))
    assert await projection.list_namespaces() == ["shadow1"]

    await projection.discard_shadow("shadow1")

    assert await projection.shadow_namespace() is None
    assert await projection.list_namespaces() == []
    assert await stored_event(client, None, vehicle_id) == str(event_id)  # active untouched
    # Live writes after the discard no longer mirror anywhere.
    await live.apply(write(vehicle_id, seconds=30))
    assert await projection.list_namespaces() == []


@pytest.mark.asyncio
async def test_discard_never_deletes_the_active_namespace(
    client: fakeredis.aioredis.FakeRedis, projection: ProjectionRepository
) -> None:
    assert await projection.register_shadow("shadow1")
    vehicle_id = uuid4()
    await pinned(client, "shadow1").apply(write(vehicle_id, seconds=0))
    await projection.activate("shadow1")

    # A confused/late cleanup naming the now-active namespace must be a no-op.
    await projection.discard_shadow("shadow1")

    assert await projection.active_namespace() == "shadow1"
    assert await stored_event(client, "shadow1", vehicle_id) is not None


@pytest.mark.asyncio
async def test_delete_namespace_refuses_active_and_shadow_but_removes_legacy(
    client: fakeredis.aioredis.FakeRedis,
    live: LiveLocationRepository,
    projection: ProjectionRepository,
) -> None:
    vehicle_id = uuid4()
    await live.apply(write(vehicle_id, seconds=0))  # legacy keys
    assert await projection.register_shadow("shadow1")
    await pinned(client, "shadow1").apply(write(vehicle_id, seconds=1))

    with pytest.raises(ProjectionStateError, match="shadow"):
        await projection.delete_namespace("shadow1")
    with pytest.raises(ProjectionStateError, match="active"):
        await projection.delete_namespace(None)  # legacy is still the active layout

    await projection.activate("shadow1")
    with pytest.raises(ProjectionStateError, match="active"):
        await projection.delete_namespace("shadow1")

    assert await projection.legacy_exists()
    removed = await projection.delete_namespace(None)
    assert removed >= 2  # geo index + location hash
    assert not await projection.legacy_exists()
    assert await stored_event(client, "shadow1", vehicle_id) is not None


@pytest.mark.asyncio
async def test_member_count_and_namespace_listing(
    client: fakeredis.aioredis.FakeRedis, projection: ProjectionRepository
) -> None:
    for namespace in ("bbb", "aaa"):
        await pinned(client, namespace).apply(write(uuid4(), seconds=0))
        await pinned(client, namespace).apply(write(uuid4(), seconds=0))

    assert await projection.list_namespaces() == ["aaa", "bbb"]
    assert await projection.member_count("aaa") == 2
    assert await projection.member_count(None) == 0


@pytest.mark.asyncio
async def test_verification_accepts_a_shadow_that_is_current(
    client: fakeredis.aioredis.FakeRedis, projection: ProjectionRepository
) -> None:
    vehicles = [uuid4() for _ in range(3)]
    for index, vehicle_id in enumerate(vehicles):
        await seed_namespace(client, None, vehicle_id, seconds=index)
        # A shadow that is at the same instant or newer is acceptable.
        await seed_namespace(client, "shadow1", vehicle_id, seconds=index + 5)

    result = await projection.verify("shadow1")

    assert result.ok
    assert (result.active_members, result.shadow_members, result.checked) == (3, 3, 3)
    assert result.missing == result.regressed == result.orphaned == 0


@pytest.mark.asyncio
async def test_verification_detects_missing_and_regressed_vehicles(
    client: fakeredis.aioredis.FakeRedis, projection: ProjectionRepository
) -> None:
    missing_vehicle, regressed_vehicle, healthy_vehicle = uuid4(), uuid4(), uuid4()
    for vehicle_id in (missing_vehicle, regressed_vehicle, healthy_vehicle):
        await seed_namespace(client, None, vehicle_id, seconds=100)
    await seed_namespace(client, "shadow1", regressed_vehicle, seconds=50)  # older than active
    await seed_namespace(client, "shadow1", healthy_vehicle, seconds=100)

    result = await projection.verify("shadow1")

    assert not result.ok
    assert result.missing == 1 and result.regressed == 1
    assert sorted(sample.split(":")[0] for sample in result.samples) == ["missing", "regressed"]


@pytest.mark.asyncio
async def test_verification_breaks_timestamp_ties_by_event_id(
    client: fakeredis.aioredis.FakeRedis, projection: ProjectionRepository
) -> None:
    vehicle_id = uuid4()
    low, high = UUID(int=1), UUID(int=2)
    await seed_namespace(client, None, vehicle_id, seconds=7, event_id=high)
    await seed_namespace(client, "shadow1", vehicle_id, seconds=7, event_id=low)

    result = await projection.verify("shadow1")

    assert result.regressed == 1  # same instant, losing tie-break = older


@pytest.mark.asyncio
async def test_verification_treats_vehicles_without_telemetry_as_orphans(
    client: fakeredis.aioredis.FakeRedis, projection: ProjectionRepository
) -> None:
    ghost, real = uuid4(), uuid4()
    await seed_namespace(client, None, ghost, seconds=0)
    await seed_namespace(client, None, real, seconds=0)
    await seed_namespace(client, "shadow1", real, seconds=1)

    async def has_telemetry(vehicle_id: UUID) -> bool:
        return vehicle_id == real

    result = await projection.verify("shadow1", has_telemetry)

    assert result.ok
    assert result.orphaned == 1 and result.missing == 0

    # Without the PostgreSQL oracle the same gap counts as a defect.
    assert (await projection.verify("shadow1")).missing == 1


@pytest.mark.asyncio
async def test_verification_scans_more_vehicles_than_one_batch(
    client: fakeredis.aioredis.FakeRedis, projection: ProjectionRepository
) -> None:
    vehicles = [uuid4() for _ in range(450)]  # larger than the internal ZSCAN batch
    for vehicle_id in vehicles:
        event_id = uuid4()  # a correct rebuild holds the very same observation
        await seed_namespace(client, None, vehicle_id, seconds=0, event_id=event_id)
        await seed_namespace(client, "shadow1", vehicle_id, seconds=0, event_id=event_id)

    result = await projection.verify("shadow1")

    assert result.ok and result.checked == 450


@pytest.mark.asyncio
async def test_verification_compares_against_the_active_namespace_not_the_legacy_one(
    client: fakeredis.aioredis.FakeRedis, projection: ProjectionRepository
) -> None:
    vehicle_id = uuid4()
    await seed_namespace(client, None, vehicle_id, seconds=500)  # old legacy data
    event_id = uuid4()
    await seed_namespace(client, "current", vehicle_id, seconds=10, event_id=event_id)
    await seed_namespace(client, "shadow1", vehicle_id, seconds=10, event_id=event_id)
    assert await projection.register_shadow("current")
    await projection.activate("current")

    result = await projection.verify("shadow1")

    assert result.ok and result.checked == 1


class _FailingRedis:
    """Every command fails like an unreachable server."""

    def __getattr__(self, name: str) -> object:
        async def fail(*_args: object, **_kwargs: object) -> None:
            raise RedisConnectionError("redis://user:secret@host:6379 refused")

        return fail


@pytest.mark.asyncio
async def test_redis_failures_surface_as_log_safe_projection_errors() -> None:
    projection = ProjectionRepository(cast(Redis, _FailingRedis()), prefix=PREFIX)

    with pytest.raises(ProjectionError) as caught:
        await projection.active_namespace()
    assert "secret" not in str(caught.value)
    with pytest.raises(ProjectionError):
        await projection.register_shadow("shadow1")
    with pytest.raises(ProjectionError):
        await projection.activate("shadow1")


@pytest.mark.asyncio
async def test_a_failed_active_pointer_lookup_fails_reads_closed() -> None:
    """If the pointer cannot be read the repository must not guess the legacy layout."""
    live = LiveLocationRepository(cast(Redis, _FailingRedis()), prefix=PREFIX)

    with pytest.raises(LiveLocationStoreError, match="active projection lookup failed"):
        await live.latest(uuid4())
