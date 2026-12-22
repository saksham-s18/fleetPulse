"""Unit tests for event-time integrity (no broker, database or Redis).

Real-infrastructure coverage lives in ``tests/integration/test_event_time_*.py``.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta, timezone
from uuid import uuid4

import pytest

from app.core.exceptions import InvalidEventError
from app.models.enums import ZoneState
from app.observability.metrics import REGISTRY
from app.services.event_time import (
    INGESTED_AT_HEADER,
    EventTimePolicy,
    EventTimeViolation,
    format_ingested_at,
    parse_ingested_at,
    trusted_received_at,
)
from app.services.geofence_state import (
    EPOCH,
    NIL_EVENT_ID,
    ZoneSnapshot,
    advance,
    heal_future_snapshot,
)
from app.services.gps_consumer import GpsConsumeOutcome, GpsConsumerService, GpsMessage
from app.workers import telemetry_remediation as remediation_cli
from tests.test_gps_consumer_service import (
    RecordingDeadLetterPublisher,
    RecordingHandler,
    make_event,
)
from tests.test_gps_publish_service import active_vehicle, build_service

NOW = datetime(2026, 12, 13, 12, 0, tzinfo=UTC)
POLICY = EventTimePolicy(max_future_skew_seconds=300, max_speed_kmh=400.0)
MS = timedelta(milliseconds=1)


def rejections(source: str, reason: str) -> float:
    value = REGISTRY.get_sample_value(
        "fleetpulse_gps_event_time_rejections_total", {"source": source, "reason": reason}
    )
    return value or 0.0


# ---------------------------------------------------------------------------
# policy
# ---------------------------------------------------------------------------
def test_exact_skew_boundary_is_valid_and_one_millisecond_more_is_not() -> None:
    limit = NOW + timedelta(seconds=300)
    assert POLICY.check(recorded_at=limit, speed_kmph=10, received_at=NOW) is None
    issue = POLICY.check(recorded_at=limit + MS, speed_kmph=10, received_at=NOW)
    assert issue is not None
    assert issue.violation is EventTimeViolation.FUTURE_TIMESTAMP
    assert issue.violation.value == "invalid_event_time"
    assert "300 s" in issue.message


def test_past_and_present_timestamps_are_valid() -> None:
    for recorded in (NOW, NOW - timedelta(days=400), datetime(2001, 1, 1, tzinfo=UTC)):
        assert POLICY.check(recorded_at=recorded, speed_kmph=0, received_at=NOW) is None


def test_speed_boundary_is_inclusive() -> None:
    assert POLICY.check(recorded_at=NOW, speed_kmph=400.0, received_at=NOW) is None
    for speed in (400.000001, 401.0, 10_000.0, float("inf"), float("nan")):
        issue = POLICY.check(recorded_at=NOW, speed_kmph=speed, received_at=NOW)
        assert issue is not None, speed
        assert issue.violation is EventTimeViolation.SPEED


def test_future_timestamp_is_reported_before_speed() -> None:
    issue = POLICY.check(recorded_at=NOW + timedelta(days=1), speed_kmph=999, received_at=NOW)
    assert issue is not None and issue.violation is EventTimeViolation.FUTURE_TIMESTAMP


def test_timezone_offsets_are_compared_in_utc() -> None:
    # 17:05 +05:00 == 12:05 UTC: exactly at the boundary, then 1 ms beyond.
    plus_five = datetime(2026, 12, 13, 17, 5, tzinfo=timezone(timedelta(hours=5)))
    assert POLICY.check(recorded_at=plus_five, speed_kmph=1, received_at=NOW) is None
    assert POLICY.check(recorded_at=plus_five + MS, speed_kmph=1, received_at=NOW) is not None


def test_naive_timestamps_are_refused() -> None:
    with pytest.raises(ValueError, match="timezone"):
        POLICY.check(recorded_at=datetime(2026, 1, 1), speed_kmph=1, received_at=NOW)
    with pytest.raises(ValueError, match="timezone"):
        POLICY.check(recorded_at=NOW, speed_kmph=1, received_at=datetime(2026, 1, 1))


@pytest.mark.parametrize("skew", [-1, 3601])
def test_skew_is_bounded_by_the_database_ceiling(skew: int) -> None:
    with pytest.raises(ValueError):
        EventTimePolicy(max_future_skew_seconds=skew)


def test_zero_skew_and_ceiling_are_allowed() -> None:
    EventTimePolicy(max_future_skew_seconds=0)
    EventTimePolicy(max_future_skew_seconds=3600)
    with pytest.raises(ValueError):
        EventTimePolicy(max_speed_kmh=0)


def test_settings_reject_a_skew_above_the_ceiling(monkeypatch: pytest.MonkeyPatch) -> None:
    from pydantic import ValidationError

    from app.core.config import Settings

    with pytest.raises(ValidationError):
        Settings(gps_max_future_skew_seconds=3601)
    assert Settings().gps_max_future_skew_seconds == 300
    assert Settings().gps_max_speed_kmh == 400.0


# ---------------------------------------------------------------------------
# trusted receive time
# ---------------------------------------------------------------------------
def test_header_can_only_tighten_the_receive_time() -> None:
    earlier = NOW - timedelta(minutes=10)
    assert trusted_received_at(earlier, NOW) == earlier
    # A forged future header is capped by the consumer clock.
    assert trusted_received_at(NOW + timedelta(days=365), NOW) == NOW
    assert trusted_received_at(None, NOW) == NOW


def test_header_round_trip_and_garbage() -> None:
    raw = format_ingested_at(NOW)
    assert parse_ingested_at(raw) == NOW
    assert parse_ingested_at(raw.decode()) == NOW
    for garbage in (None, b"", b"not-a-date", b"2026-12-13T12:00:00", b"\xff\xfe", b"9" * 200):
        assert parse_ingested_at(garbage) is None


# ---------------------------------------------------------------------------
# consumer: permanent DLQ, handler never sees the event
# ---------------------------------------------------------------------------
def consumer(
    handler: RecordingHandler, dlq: RecordingDeadLetterPublisher, *, name: str = "gps"
) -> GpsConsumerService:
    return GpsConsumerService(
        handler=handler,
        dead_letter_publisher=dlq,
        retry_delay_seconds=0,
        consumer_name=name,
        event_time_policy=POLICY,
        clock=lambda: NOW,
    )


def message(
    recorded_at: datetime, *, speed: float = 30.0, header: bytes | None = None
) -> GpsMessage:
    event = make_event(recorded_at=recorded_at, speed_kmph=speed)
    headers = ((INGESTED_AT_HEADER, header),) if header is not None else ()
    return GpsMessage(
        topic="gps.events",
        partition=0,
        offset=7,
        timestamp_ms=None,
        key=b"k",
        value=json.dumps(event.model_dump(mode="json")).encode(),
        headers=headers,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("name", ["gps", "evaluation"])
async def test_both_consumers_dead_letter_a_future_event_once_without_handling(name: str) -> None:
    handler, dlq = RecordingHandler(), RecordingDeadLetterPublisher()
    before = rejections(name, "invalid_event_time")

    result = await consumer(handler, dlq, name=name).process(
        message(NOW + timedelta(seconds=300) + MS)
    )

    assert result.outcome is GpsConsumeOutcome.QUARANTINED
    assert handler.calls == 0
    [record] = dlq.records
    assert record.error_type == "invalid_event_time"
    assert record.attempts == 1  # permanent: never retried
    assert record.event_id == result.event_id
    assert record.ingested_at == NOW
    assert "300 s" in record.error_message
    assert rejections(name, "invalid_event_time") == before + 1


@pytest.mark.asyncio
async def test_consumer_accepts_the_exact_boundary() -> None:
    handler, dlq = RecordingHandler(), RecordingDeadLetterPublisher()
    result = await consumer(handler, dlq).process(message(NOW + timedelta(seconds=300)))
    assert result.outcome is GpsConsumeOutcome.PROCESSED
    assert dlq.records == []


@pytest.mark.asyncio
async def test_consumer_rejects_implausible_speed() -> None:
    handler, dlq = RecordingHandler(), RecordingDeadLetterPublisher()
    result = await consumer(handler, dlq).process(message(NOW, speed=400.5))
    assert result.outcome is GpsConsumeOutcome.QUARANTINED
    assert dlq.records[0].error_type == "invalid_speed"
    assert handler.calls == 0


@pytest.mark.asyncio
async def test_ingestion_header_tightens_consumer_validation() -> None:
    """Consumed late, the event is validated against the API's receive time."""
    handler, dlq = RecordingHandler(), RecordingDeadLetterPublisher()
    ingested = NOW - timedelta(hours=2)
    # Valid against the consumer clock, but 2 h ahead of the trusted ingestion.
    result = await consumer(handler, dlq).process(message(NOW, header=format_ingested_at(ingested)))
    assert result.outcome is GpsConsumeOutcome.QUARANTINED
    assert dlq.records[0].ingested_at == ingested


@pytest.mark.asyncio
async def test_forged_future_header_cannot_loosen_validation() -> None:
    handler, dlq = RecordingHandler(), RecordingDeadLetterPublisher()
    forged = format_ingested_at(NOW + timedelta(days=30))
    result = await consumer(handler, dlq).process(message(NOW + timedelta(days=29), header=forged))
    assert result.outcome is GpsConsumeOutcome.QUARANTINED
    assert handler.calls == 0


@pytest.mark.asyncio
async def test_handler_failures_preserve_the_trusted_receive_time_for_replay() -> None:
    handler, dlq = RecordingHandler(fail_times=10), RecordingDeadLetterPublisher()
    result = await consumer(handler, dlq).process(message(NOW - timedelta(minutes=1)))
    assert result.outcome is GpsConsumeOutcome.QUARANTINED
    assert dlq.records[0].error_type == "handler_error"
    assert dlq.records[0].ingested_at == NOW


# ---------------------------------------------------------------------------
# API ingest service (HTTP 422 is covered with the real app in integration)
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_ingest_rejects_future_event_before_any_lookup_or_publication() -> None:
    trace: list[str] = []
    service, publisher = build_service(trace, vehicle=active_vehicle())
    service._clock = lambda: NOW
    service._policy = POLICY
    before = rejections("api", "invalid_event_time")

    with pytest.raises(InvalidEventError) as caught:
        await service.ingest(make_event(recorded_at=NOW + timedelta(seconds=301)))

    assert caught.value.status_code == 422
    assert caught.value.details[0]["location"] == ["body", "recorded_at"]
    assert caught.value.details[0]["type"] == "invalid_event_time"
    assert trace == []  # no database lookup, no publication
    assert publisher.events == []
    assert rejections("api", "invalid_event_time") == before + 1


@pytest.mark.asyncio
async def test_ingest_accepts_the_boundary_and_rejects_speed() -> None:
    trace: list[str] = []
    service, publisher = build_service(trace, vehicle=active_vehicle())
    service._clock = lambda: NOW
    service._policy = POLICY

    await service.ingest(make_event(recorded_at=NOW + timedelta(seconds=300)))
    assert len(publisher.events) == 1

    with pytest.raises(InvalidEventError) as caught:
        await service.ingest(make_event(recorded_at=NOW, speed_kmph=400.01))
    assert caught.value.details[0]["location"] == ["body", "speed_kmph"]


# ---------------------------------------------------------------------------
# geofence recovery
# ---------------------------------------------------------------------------
SKEW = timedelta(seconds=300)


def snapshot(**overrides: object) -> ZoneSnapshot:
    values: dict[str, object] = {
        "zone_state": ZoneState.INSIDE,
        "pending_state": None,
        "pending_since": None,
        "last_recorded_at": NOW - timedelta(minutes=5),
        "last_event_id": uuid4(),
        "state_changed_at": NOW - timedelta(hours=1),
    }
    values.update(overrides)
    return ZoneSnapshot(**values)  # type: ignore[arg-type]


def test_valid_snapshot_is_not_touched() -> None:
    assert heal_future_snapshot(snapshot(), now=NOW, max_future_skew=SKEW) is None
    boundary = snapshot(last_recorded_at=NOW + SKEW)
    assert heal_future_snapshot(boundary, now=NOW, max_future_skew=SKEW) is None


def test_poisoned_progress_is_reset_but_zone_and_valid_dwell_are_kept() -> None:
    pending_since = NOW - timedelta(seconds=40)
    poisoned = snapshot(
        zone_state=ZoneState.INSIDE,
        pending_state=ZoneState.OUTSIDE,
        pending_since=pending_since,
        last_recorded_at=datetime(2099, 1, 1, tzinfo=UTC),
    )
    healed = heal_future_snapshot(poisoned, now=NOW, max_future_skew=SKEW)
    assert healed is not None
    assert healed.zone_state is ZoneState.INSIDE
    assert (healed.last_recorded_at, healed.last_event_id) == (EPOCH, NIL_EVENT_ID)
    # The pending exit started at a plausible time: its dwell history survives.
    assert (healed.pending_state, healed.pending_since) == (ZoneState.OUTSIDE, pending_since)

    # The next valid observation is applied (not skipped as out of order) and
    # confirms the exit after the 60 s dwell measured from the original start.
    step = advance(
        healed,
        inside=False,
        recorded_at=NOW + timedelta(seconds=20),
        event_id=uuid4(),
        dwell_seconds=60,
    )
    assert step.skipped is None
    assert step.transition is not None and step.transition.first_seen_at == pending_since


def test_future_pending_is_dropped_and_future_change_time_clamped() -> None:
    poisoned = snapshot(
        pending_state=ZoneState.OUTSIDE,
        pending_since=datetime(2099, 1, 1, tzinfo=UTC),
        last_recorded_at=datetime(2099, 1, 1, tzinfo=UTC),
        state_changed_at=datetime(2099, 1, 1, tzinfo=UTC),
    )
    healed = heal_future_snapshot(poisoned, now=NOW, max_future_skew=SKEW)
    assert healed is not None
    assert healed.pending_state is None and healed.pending_since is None
    assert healed.state_changed_at == NOW
    assert healed.zone_state is poisoned.zone_state


def test_healing_does_not_reannounce_the_current_zone() -> None:
    healed = heal_future_snapshot(
        snapshot(zone_state=ZoneState.INSIDE, last_recorded_at=datetime(2099, 1, 1, tzinfo=UTC)),
        now=NOW,
        max_future_skew=SKEW,
    )
    assert healed is not None
    step = advance(healed, inside=True, recorded_at=NOW, event_id=uuid4(), dwell_seconds=0)
    assert step.transition is None  # still inside: no duplicate enter alert


# ---------------------------------------------------------------------------
# remediation CLI guard rails (execution itself is integration-tested)
# ---------------------------------------------------------------------------
@pytest.mark.parametrize(
    "argv",
    [
        ["--execute"],
        ["--validate-constraint"],
        ["--confirm"],
        ["--execute", "--validate-constraint", "--confirm"],
    ],
)
def test_mutating_actions_require_explicit_confirmation(argv: list[str]) -> None:
    assert remediation_cli.main(argv) == remediation_cli.EXIT_USAGE


def test_batch_size_is_bounded() -> None:
    with pytest.raises(SystemExit):
        remediation_cli.build_parser().parse_args(["--batch-size", "10001"])
    with pytest.raises(SystemExit):
        remediation_cli.build_parser().parse_args(["--batch-size", "0"])
