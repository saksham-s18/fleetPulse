"""Helpers shared by the event-time integration tests."""

from __future__ import annotations

from collections.abc import Awaitable
from datetime import datetime
from typing import Any, cast
from uuid import UUID, uuid4

from redis.asyncio import Redis

from app.repositories.live_location import UPDATE_SCRIPT, LiveLocationKeys, serialize_location
from app.schemas.live_location import LiveLocationWrite


def write(
    vehicle_id: UUID,
    *,
    recorded_at: datetime,
    received_at: datetime,
    event_id: UUID | None = None,
    latitude: float = 48.1,
) -> LiveLocationWrite:
    return LiveLocationWrite(
        vehicle_id=vehicle_id,
        event_id=event_id or uuid4(),
        latitude=latitude,
        longitude=11.5,
        speed_kmh=30.0,
        heading=None,
        recorded_at=recorded_at,
        received_at=received_at,
    )


async def legacy_write(client: Redis, prefix: str, location: LiveLocationWrite) -> int:
    """Write through the routing script the way a pre-Milestone-1 worker did.

    Old workers send 14 arguments; without the 15th (the skew) the script has
    no event-time guard, which is byte-for-byte the old behaviour.
    """
    keys = LiveLocationKeys(prefix)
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
        "route",
        prefix,
        "",
    ]
    result = await cast(
        Awaitable[Any],
        client.eval(UPDATE_SCRIPT, 2, keys.active_pointer, keys.shadow_pointer, *arguments),
    )
    return int(result)
