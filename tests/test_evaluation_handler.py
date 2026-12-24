"""Unit tests for the evaluation worker's handler and wiring (no broker, no database)."""

from datetime import UTC, datetime
from uuid import uuid4

import pytest
from sqlalchemy.exc import OperationalError

from app.core.config import get_settings
from app.schemas.gps import GpsEvent
from app.services.evaluation_handler import EvaluationGpsEventHandler
from app.services.geofence_evaluation import EvaluationResult
from app.services.gps_consumer import GpsHandlerError, GpsHandlerOutcome
from app.services.intelligence.engine import (
    IntelligenceEngine,
    IntelligenceOutcome,
    IntelligenceResult,
)
from app.services.route_deviation import DeviationOutcome, DeviationResult
from app.workers import evaluation_worker


def make_event() -> GpsEvent:
    return GpsEvent(
        event_id=uuid4(),
        vehicle_id=uuid4(),
        latitude=10.0,
        longitude=20.0,
        speed_kmph=10.0,
        recorded_at=datetime(2026, 1, 1, tzinfo=UTC),
    )


class FakeGeofences:
    def __init__(self, result: EvaluationResult | BaseException) -> None:
        self.result = result
        self.events: list[GpsEvent] = []

    async def evaluate(self, event: GpsEvent) -> EvaluationResult:
        self.events.append(event)
        if isinstance(self.result, BaseException):
            raise self.result
        return self.result


class FakeDeviations:
    def __init__(self, error: BaseException | None = None) -> None:
        self.error = error
        self.events: list[GpsEvent] = []

    async def evaluate(self, event: GpsEvent) -> DeviationResult:
        self.events.append(event)
        if self.error is not None:
            raise self.error
        return DeviationResult(DeviationOutcome.SKIPPED)


def database_error() -> OperationalError:
    return OperationalError("SELECT 1", {}, Exception("password authentication failed for secret"))


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("result", "expected"),
    [
        (EvaluationResult(evaluated=2, transitions=1), GpsHandlerOutcome.APPLIED),
        (EvaluationResult(), GpsHandlerOutcome.APPLIED),  # nothing applies to this vehicle
        (EvaluationResult(unknown_vehicle=True), GpsHandlerOutcome.APPLIED),
        (EvaluationResult(duplicates=2), GpsHandlerOutcome.DUPLICATE),
        (EvaluationResult(out_of_order=1), GpsHandlerOutcome.STALE),
        (EvaluationResult(out_of_order=1, duplicates=1), GpsHandlerOutcome.STALE),
        (EvaluationResult(evaluated=1, duplicates=1), GpsHandlerOutcome.APPLIED),
    ],
)
async def test_the_handler_maps_the_evaluation_to_a_consumer_outcome(
    result: EvaluationResult, expected: GpsHandlerOutcome
) -> None:
    handler = EvaluationGpsEventHandler(FakeGeofences(result))

    outcome = await handler.handle(make_event())

    assert outcome.outcome is expected
    assert outcome.telemetry_outcome is None  # this group never persists telemetry


@pytest.mark.asyncio
async def test_both_evaluators_see_the_same_event_in_order() -> None:
    geofences, deviations = FakeGeofences(EvaluationResult()), FakeDeviations()
    event = make_event()

    await EvaluationGpsEventHandler(geofences, deviations).handle(event)

    assert geofences.events == [event] and deviations.events == [event]


@pytest.mark.asyncio
async def test_route_deviation_is_optional() -> None:
    geofences = FakeGeofences(EvaluationResult())

    await EvaluationGpsEventHandler(geofences, None).handle(make_event())

    assert len(geofences.events) == 1


class FakeAssociations:
    def __init__(self, error: BaseException) -> None:
        self.error = error

    async def check(self, event: GpsEvent) -> None:
        raise self.error


@pytest.mark.asyncio
async def test_a_database_failure_while_checking_the_shipment_is_retryable() -> None:
    geofences = FakeGeofences(EvaluationResult())
    handler = EvaluationGpsEventHandler(geofences, associations=FakeAssociations(database_error()))

    with pytest.raises(GpsHandlerError) as caught:
        await handler.handle(make_event())

    assert caught.value.failure_kind == "postgres"
    assert geofences.events == []


@pytest.mark.asyncio
@pytest.mark.parametrize("failing", ["geofences", "deviations"])
@pytest.mark.parametrize(
    "error", [database_error(), OSError("connection reset"), TimeoutError()], ids=type
)
async def test_database_failures_are_retryable_and_log_safe(
    failing: str, error: BaseException
) -> None:
    geofences = FakeGeofences(error if failing == "geofences" else EvaluationResult())
    deviations = FakeDeviations(error if failing == "deviations" else None)
    handler = EvaluationGpsEventHandler(geofences, deviations)

    with pytest.raises(GpsHandlerError) as caught:
        await handler.handle(make_event())

    assert caught.value.failure_kind == "postgres"
    assert "secret" not in str(caught.value) and "password" not in str(caught.value)
    assert type(error).__name__ in str(caught.value)
    assert caught.value.__cause__ is error
    # A geofence failure must not run the deviation evaluator on a half-applied event.
    assert (deviations.events == []) is (failing == "geofences")


@pytest.mark.asyncio
async def test_programming_errors_are_not_disguised_as_database_failures() -> None:
    handler = EvaluationGpsEventHandler(FakeGeofences(ValueError("bug")))

    with pytest.raises(ValueError, match="bug"):
        await handler.handle(make_event())


@pytest.mark.asyncio
async def test_the_worker_uses_its_own_group_topic_and_client_identity() -> None:
    settings = get_settings()

    resources = evaluation_worker.build_worker(settings)

    consumer = resources.consumer
    assert consumer.group_id == settings.kafka_evaluation_consumer_group_id
    assert consumer.group_id != settings.kafka_consumer_group_id
    assert consumer.topic == settings.kafka_gps_topic
    assert resources.dead_letters.topic == settings.kafka_evaluation_dlq_topic
    assert resources.dead_letters.topic != settings.kafka_gps_dlq_topic
    await resources.engine.dispose()


def test_parser_defaults_and_options() -> None:
    parser = evaluation_worker.build_parser()

    defaults = parser.parse_args([])
    assert defaults.duration_seconds == 0 and defaults.metrics_port is None
    options = parser.parse_args(["--duration-seconds", "5", "--metrics-port", "9101"])
    assert options.duration_seconds == 5 and options.metrics_port == 9101
    with pytest.raises(SystemExit):
        parser.parse_args(["--log-level", "LOUD"])


def test_the_worker_refuses_to_start_without_kafka(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        evaluation_worker,
        "get_settings",
        lambda: get_settings().model_copy(update={"kafka_enabled": False}),
    )

    assert evaluation_worker.main([]) == evaluation_worker.EXIT_FAILED


class FakeIntelligence:
    def __init__(self, error: BaseException | None = None) -> None:
        self.error = error
        self.events: list[GpsEvent] = []

    async def evaluate(self, event: GpsEvent) -> IntelligenceResult:
        self.events.append(event)
        if self.error is not None:
            raise self.error
        return IntelligenceResult(IntelligenceOutcome.APPLIED)


@pytest.mark.asyncio
async def test_intelligence_runs_after_geofences_and_deviation() -> None:
    geofences = FakeGeofences(EvaluationResult(evaluated=1))
    deviations, intelligence = FakeDeviations(), FakeIntelligence()
    event = make_event()

    result = await EvaluationGpsEventHandler(geofences, deviations, intelligence).handle(event)

    assert result.outcome is GpsHandlerOutcome.APPLIED
    assert geofences.events == deviations.events == intelligence.events == [event]


@pytest.mark.asyncio
async def test_an_intelligence_database_failure_is_retryable_and_log_safe() -> None:
    handler = EvaluationGpsEventHandler(
        FakeGeofences(EvaluationResult(evaluated=1)),
        FakeDeviations(),
        FakeIntelligence(database_error()),
    )

    with pytest.raises(GpsHandlerError) as raised:
        await handler.handle(make_event())

    assert raised.value.failure_kind == "postgres"
    assert "secret" not in str(raised.value)


@pytest.mark.asyncio
async def test_an_intelligence_programming_error_is_not_retried_as_a_database_failure() -> None:
    handler = EvaluationGpsEventHandler(
        FakeGeofences(EvaluationResult(evaluated=1)),
        None,
        FakeIntelligence(KeyError("bug")),
    )

    with pytest.raises(KeyError):
        await handler.handle(make_event())


@pytest.mark.asyncio
async def test_the_worker_wires_the_intelligence_engine() -> None:
    resources = evaluation_worker.build_worker(get_settings())
    handler = resources.service._handler  # wiring check only
    assert isinstance(handler, EvaluationGpsEventHandler)
    assert isinstance(handler._intelligence, IntelligenceEngine)
    await resources.engine.dispose()
