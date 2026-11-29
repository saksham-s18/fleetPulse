"""Unit tests for the PostgreSQL-then-Redis composite GPS handler."""

from datetime import UTC, datetime
from typing import cast
from uuid import uuid4

import pytest

from app.schemas.gps import GpsEvent, GpsTelemetryOutcome
from app.services.durable_gps_handler import DurableGpsEventHandler
from app.services.gps_consumer import (
    GpsHandlerError,
    GpsHandlerOutcome,
    GpsHandlerResult,
)
from app.services.gps_telemetry import GpsTelemetryService, GpsTelemetryUnavailableError


def make_event(**overrides: object) -> GpsEvent:
    payload: dict[str, object] = {
        "event_id": uuid4(),
        "vehicle_id": uuid4(),
        "latitude": 52.52,
        "longitude": 13.405,
        "speed_kmph": 31.5,
        "heading": 87.5,
        "recorded_at": datetime(2026, 1, 1, 12, 0, tzinfo=UTC),
    }
    payload.update(overrides)
    return GpsEvent.model_validate(payload)


class FakeTelemetryService:
    """Return a configured outcome or raise a configured failure."""

    def __init__(
        self,
        *,
        outcome: GpsTelemetryOutcome = GpsTelemetryOutcome.INSERTED,
        error: BaseException | None = None,
        order: list[str] | None = None,
    ) -> None:
        self.outcome = outcome
        self.error = error
        self.order = order if order is not None else []
        self.events: list[GpsEvent] = []

    async def persist(self, event: GpsEvent) -> GpsTelemetryOutcome:
        self.order.append("persist")
        self.events.append(event)
        if self.error is not None:
            raise self.error
        return self.outcome


class FakeLiveLocationHandler:
    """Record projection calls and optionally fail or return no result."""

    def __init__(
        self,
        *,
        outcome: GpsHandlerOutcome = GpsHandlerOutcome.APPLIED,
        error: BaseException | None = None,
        result: GpsHandlerResult | object | None = ...,
        order: list[str] | None = None,
    ) -> None:
        self.outcome = outcome
        self.error = error
        self.result = result
        self.order = order if order is not None else []
        self.events: list[GpsEvent] = []

    async def handle(self, event: GpsEvent) -> GpsHandlerResult | None:
        self.order.append("project")
        self.events.append(event)
        if self.error is not None:
            raise self.error
        if self.result is ...:
            return GpsHandlerResult(outcome=self.outcome)
        return cast(GpsHandlerResult | None, self.result)


def build_handler(
    telemetry: FakeTelemetryService,
    live_location: FakeLiveLocationHandler,
) -> DurableGpsEventHandler:
    return DurableGpsEventHandler(
        cast(GpsTelemetryService, telemetry),
        live_location,
    )


@pytest.mark.asyncio
async def test_persists_before_projecting_and_returns_both_outcomes() -> None:
    order: list[str] = []
    telemetry = FakeTelemetryService(order=order)
    live_location = FakeLiveLocationHandler(
        outcome=GpsHandlerOutcome.APPLIED,
        order=order,
    )
    handler = build_handler(telemetry, live_location)
    event = make_event()

    result = await handler.handle(event)

    assert order == ["persist", "project"]
    assert telemetry.events == [event]
    assert live_location.events == [event]
    assert result.outcome is GpsHandlerOutcome.APPLIED
    assert result.telemetry_outcome is GpsTelemetryOutcome.INSERTED


@pytest.mark.asyncio
async def test_durable_duplicate_still_repairs_the_projection() -> None:
    telemetry = FakeTelemetryService(outcome=GpsTelemetryOutcome.DUPLICATE)
    live_location = FakeLiveLocationHandler(outcome=GpsHandlerOutcome.APPLIED)
    handler = build_handler(telemetry, live_location)
    event = make_event()

    result = await handler.handle(event)

    assert live_location.events == [event]
    assert result.telemetry_outcome is GpsTelemetryOutcome.DUPLICATE
    assert result.outcome is GpsHandlerOutcome.APPLIED


@pytest.mark.asyncio
async def test_postgres_failure_prevents_the_projection() -> None:
    telemetry = FakeTelemetryService(
        error=GpsTelemetryUnavailableError("telemetry persistence is unavailable")
    )
    live_location = FakeLiveLocationHandler()
    handler = build_handler(telemetry, live_location)

    with pytest.raises(GpsHandlerError) as exc_info:
        await handler.handle(make_event())

    assert exc_info.value.failure_kind == "postgres"
    assert exc_info.value.telemetry_outcome is None
    assert live_location.events == []


@pytest.mark.asyncio
async def test_redis_failure_carries_the_durable_outcome() -> None:
    telemetry = FakeTelemetryService(outcome=GpsTelemetryOutcome.INSERTED)
    live_location = FakeLiveLocationHandler(
        error=GpsHandlerError("redis is unavailable", failure_kind="redis")
    )
    handler = build_handler(telemetry, live_location)

    with pytest.raises(GpsHandlerError) as exc_info:
        await handler.handle(make_event())

    assert exc_info.value.failure_kind == "redis"
    assert exc_info.value.telemetry_outcome is GpsTelemetryOutcome.INSERTED
    assert str(exc_info.value) == "redis is unavailable"


@pytest.mark.asyncio
async def test_unexpected_projection_error_is_wrapped_with_the_outcome() -> None:
    telemetry = FakeTelemetryService(outcome=GpsTelemetryOutcome.DUPLICATE)
    live_location = FakeLiveLocationHandler(error=RuntimeError("projection bug"))
    handler = build_handler(telemetry, live_location)

    with pytest.raises(GpsHandlerError) as exc_info:
        await handler.handle(make_event())

    assert exc_info.value.failure_kind == "handler"
    assert exc_info.value.telemetry_outcome is GpsTelemetryOutcome.DUPLICATE
    assert str(exc_info.value) == "RuntimeError"


@pytest.mark.asyncio
async def test_missing_projection_result_is_a_retryable_error() -> None:
    telemetry = FakeTelemetryService()
    live_location = FakeLiveLocationHandler(result=None)
    handler = build_handler(telemetry, live_location)

    with pytest.raises(GpsHandlerError) as exc_info:
        await handler.handle(make_event())

    assert exc_info.value.failure_kind == "handler"
    assert exc_info.value.telemetry_outcome is GpsTelemetryOutcome.INSERTED
    assert "no result" in str(exc_info.value)
