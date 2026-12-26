"""Reuse of analytics answers: only the same question of the same organization."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

import pytest
import pytest_asyncio
from redis.asyncio import Redis
from sqlalchemy import update

from app.core.config import get_settings
from app.core.exceptions import ServiceUnavailableError
from app.models import Vehicle
from app.observability.metrics import ANALYTICS_CACHE, ANALYTICS_SECONDS
from app.security.permissions import OrganizationRole
from app.services.analytics.service import AnalyticsGate
from tests.integration.analytics_support import World, build_world
from tests.integration.tenancy_support import Actor, TenancyHarness

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

WEEK = "from=2026-03-02&to=2026-03-08"


@pytest_asyncio.fixture
async def redis(tenants: TenancyHarness) -> AsyncIterator[Redis]:
    """The application uses Redis; every key of this test has the harness's prefix."""
    client = Redis.from_url(get_settings().redis_url.get_secret_value(), socket_timeout=2)
    tenants.app.state.settings = tenants.settings.model_copy(
        update={"redis_key_prefix": tenants.prefix}
    )
    tenants.app.state.shared_redis = lambda: client
    yield client
    keys = [key async for key in client.scan_iter(f"{tenants.prefix}:analytics:*")]
    if keys:
        await client.delete(*keys)
    await client.aclose()


async def tenant(tenants: TenancyHarness) -> tuple[World, Actor]:
    organization_id = await tenants.organization()
    world = await build_world(organization_id).save(tenants.factory)
    return world, await tenants.member(organization_id, OrganizationRole.OWNER)


async def ask(actor: Actor, path: str = f"fleet?{WEEK}") -> dict[str, Any]:
    response = await actor.get(f"/analytics/{path}")
    assert response.status_code == 200, response.text
    body: dict[str, Any] = response.json()
    return body


def count(outcome: str) -> float:
    return float(ANALYTICS_CACHE.labels(outcome)._value.get())


async def test_the_same_question_is_computed_once(tenants: TenancyHarness, redis: Redis) -> None:
    _, owner = await tenant(tenants)
    hits, misses = count("hit"), count("miss")
    first, second = await ask(owner), await ask(owner)
    assert (first["cached"], second["cached"]) == (False, True)
    assert {**second, "cached": False} == first
    assert (count("hit") - hits, count("miss") - misses) == (1, 1)
    (key,) = [key async for key in redis.scan_iter(f"{tenants.prefix}:*")]
    assert 0 < await redis.ttl(key) <= tenants.settings.analytics_cache_ttl_seconds


async def test_every_part_of_the_question_counts(tenants: TenancyHarness, redis: Redis) -> None:
    world, owner = await tenant(tenants)
    questions = [
        f"fleet?{WEEK}",
        "fleet?from=2026-03-02&to=2026-03-07",
        f"fleet?{WEEK}&timezone=Asia/Tokyo",
        f"fleet?{WEEK}&compare=true",
        f"fleet?{WEEK}&vehicle_type=van",
        f"fleet?{WEEK}&vehicle_id={world['V1']}",
        f"fleet?{WEEK}&vehicle_id={world['V2']}",
        f"fleet?{WEEK}&sort=-distance",
        f"fleet?{WEEK}&page_size=1",
        f"fleet?{WEEK}&page_size=1&page=2",
        f"fleet?{WEEK}&utilization_below=0.5",
        f"drivers?{WEEK}",
        f"trends?{WEEK}",
        f"trends?{WEEK}&interval=week",
    ]
    assert [(await ask(owner, question))["cached"] for question in questions] == [False] * 14


async def test_another_organization_never_gets_the_answer(
    tenants: TenancyHarness, redis: Redis
) -> None:
    (_, mine), (_, theirs) = await tenant(tenants), await tenant(tenants)
    first = await ask(mine)
    answer = await ask(theirs)
    assert answer["cached"] is False
    ids = {row["vehicle"]["id"] for row in first["vehicles"]["items"]}
    assert ids.isdisjoint(row["vehicle"]["id"] for row in answer["vehicles"]["items"])
    # A member of both gets each organization's own.
    assert theirs.organization_id is not None
    await tenants.join(mine, theirs.organization_id, OrganizationRole.ANALYST)
    both = await ask(mine.at(theirs.organization_id))
    assert both["cached"] and both["vehicles"] == answer["vehicles"]


async def test_a_changed_setting_applies_at_once(tenants: TenancyHarness, redis: Redis) -> None:
    _, owner = await tenant(tenants)
    await ask(owner)
    changed = await owner.patch(
        f"/organizations/{owner.organization_id}/settings", {"timezone": "Europe/Berlin"}
    )
    assert changed.status_code == 200
    answer = await ask(owner)
    assert (answer["cached"], answer["period"]["timezone"]) == (False, "Europe/Berlin")


async def test_an_answer_is_not_older_than_the_ttl(tenants: TenancyHarness, redis: Redis) -> None:
    world, owner = await tenant(tenants)
    tenants.app.state.settings = tenants.app.state.settings.model_copy(
        update={"analytics_cache_ttl_seconds": 1}
    )
    await ask(owner)
    async with tenants.factory() as session:
        await session.execute(
            update(Vehicle).where(Vehicle.id == world["V1"]).values(registration_number="NEW")
        )
        await session.commit()
    await asyncio.sleep(1.1)
    names = [
        row["vehicle"]["registration_number"] for row in (await ask(owner))["vehicles"]["items"]
    ]
    assert "NEW" in names and "V1" not in names


async def test_without_redis_every_answer_is_computed(tenants: TenancyHarness) -> None:
    _, owner = await tenant(tenants)
    dead = Redis.from_url("redis://127.0.0.1:1", socket_connect_timeout=0.2)
    tenants.app.state.shared_redis = lambda: dead
    errors = count("error")
    assert [(await ask(owner))["cached"] for _ in range(2)] == [False, False]
    assert count("error") - errors == 4  # two lookups and two writes
    await dead.aclose()


async def test_a_damaged_entry_is_computed_again(tenants: TenancyHarness, redis: Redis) -> None:
    _, owner = await tenant(tenants)
    first = await ask(owner)
    (key,) = [key async for key in redis.scan_iter(f"{tenants.prefix}:*")]
    await redis.set(key, b'{"period": "broken"}')
    answer = await ask(owner)
    assert answer["cached"] is False and answer["current"] == first["current"]


async def test_too_many_reports_at_once_wait_then_are_refused(tenants: TenancyHarness) -> None:
    _, owner = await tenant(tenants)
    gate = AnalyticsGate(1, wait_seconds=0.1)
    tenants.app.state.analytics_gate = gate
    async with gate.slot():
        refused = await owner.get(f"/analytics/fleet?{WEEK}")
    assert refused.status_code == 503 and refused.headers["retry-after"] == "5"
    assert refused.json()["error"]["code"] == "service_unavailable"
    busy = ANALYTICS_SECONDS.labels("fleet", "busy")._sum.get()
    assert busy >= 0.09
    # The slot is free again, also after a question that failed.
    assert (
        await owner.get("/analytics/vehicles/00000000-0000-0000-0000-000000000001")
    ).status_code == 404
    assert (await ask(owner))["cached"] is False


async def test_a_waiting_question_holds_no_database_connection(tenants: TenancyHarness) -> None:
    """Otherwise a few slow reports would take the whole pool from the fleet."""
    from app.services.analytics.service import AnalyticsQuery, AnalyticsService

    world, _ = await tenant(tenants)
    held_a_connection: list[bool] = []

    class WatchedGate(AnalyticsGate):
        @asynccontextmanager
        async def slot(self) -> AsyncIterator[None]:
            held_a_connection.append(session.in_transaction())
            async with super().slot():
                yield

    gate = WatchedGate(1, wait_seconds=0.05)
    async with tenants.factory() as session, gate.slot():
        service = AnalyticsService(session, tenants.settings, world.organization_id, gate=gate)
        with pytest.raises(ServiceUnavailableError):
            await service.overview(AnalyticsQuery())
    # The slot taken here, and the one the question waited for in vain.
    assert held_a_connection == [False, False]
