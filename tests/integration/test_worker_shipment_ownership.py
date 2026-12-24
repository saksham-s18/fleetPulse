"""Workers decide for themselves which shipment a GPS event may belong to.

A direct Kafka producer bypasses the API's checks, so every test here hands the
event to a consumer (or publishes it to Kafka) without going through HTTP.
"""

import json
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import pytest
import pytest_asyncio
from redis.asyncio import Redis
from sqlalchemy import select, update

from app.core.config import get_settings
from app.infrastructure.kafka_dlq import KafkaDlqReplayPublisher, decode_dlq_payload
from app.models import Alert, IntelligenceEvent, ShipmentIntelligence, VehicleAssignment
from app.models.enums import AlertType
from app.repositories.live_location import LiveLocationRepository
from app.schemas.gps import GpsEvent, GpsTelemetryOutcome
from app.services.evaluation_handler import EvaluationGpsEventHandler
from app.services.gps_consumer import INVALID_SHIPMENT, GpsEventRejectedError
from app.services.gps_telemetry import GpsTelemetryService
from app.services.notifications.dispatcher import NotificationDispatcher
from app.services.shipment_association import ShipmentAssociationGuard
from tests.integration.db_helpers import telemetry_count
from tests.integration.kafka_support import (
    committed_offsets,
    delete_topics,
    evaluation_settings,
    run_evaluation_until,
    run_persistence_until,
    unique,
)
from tests.integration.tenancy_support import TenancyHarness, created, shipment_body
from tests.integration.test_event_time_kafka import consume_all, inject, persistence_settings
from tests.integration.test_tenant_isolation import Fleet, build_fleet

NOW = datetime.now(UTC).replace(microsecond=0)


@pytest_asyncio.fixture
async def rivals(tenants: TenancyHarness) -> AsyncIterator[tuple[Fleet, Fleet]]:
    yield await build_fleet(tenants, "Alpha"), await build_fleet(tenants, "Beta")


def fix(fleet: Fleet, shipment_id: str | None, *, minutes_ago: float = 1) -> GpsEvent:
    return GpsEvent(
        event_id=uuid4(),
        vehicle_id=UUID(fleet.vehicle["id"]),
        shipment_id=None if shipment_id is None else UUID(shipment_id),
        latitude=52.52,
        longitude=13.405,
        speed_kmph=30.0,
        recorded_at=NOW - timedelta(minutes=minutes_ago),
    )


async def forged_shipment(kind: str, alpha: Fleet, beta: Fleet) -> str:
    """A shipment id that Alpha's vehicle must not be able to claim."""
    if kind == "another organization's":
        return str(beta.shipment["id"])
    if kind == "same organization, not assigned":
        return str((await created(await alpha.owner.post("/shipments", shipment_body())))["id"])
    return str(uuid4())


FORGERIES = pytest.mark.parametrize(
    "kind",
    ["another organization's", "same organization, not assigned", "nonexistent"],
)


async def history(fleet: Fleet) -> list[str]:
    """The event ids in the shipment's history, as its own organization sees it."""
    response = await fleet.owner.get(
        f"/shipments/{fleet.shipment['id']}/locations/history",
        params={
            "from": (NOW - timedelta(days=1)).isoformat(),
            "to": (NOW + timedelta(hours=1)).isoformat(),
        },
    )
    assert response.status_code == 200, response.text
    return [item["event_id"] for item in response.json()["items"]]


async def end_assignment(tenants: TenancyHarness, fleet: Fleet, ended_at: datetime) -> None:
    async with tenants.factory() as session:
        await session.execute(
            update(VehicleAssignment)
            .where(VehicleAssignment.id == UUID(fleet.assignment["id"]))
            .values(assigned_at=ended_at - timedelta(hours=1), ended_at=ended_at)
        )
        await session.commit()


# -- the persistence boundary ----------------------------------------------------


@pytest.mark.integration
@pytest.mark.asyncio
@FORGERIES
async def test_telemetry_with_a_forged_shipment_is_never_stored(
    tenants: TenancyHarness, rivals: tuple[Fleet, Fleet], kind: str
) -> None:
    alpha, beta = rivals
    event = fix(alpha, await forged_shipment(kind, alpha, beta))

    with pytest.raises(GpsEventRejectedError) as refused:
        await GpsTelemetryService(tenants.factory).persist(event)

    assert refused.value.error_type == INVALID_SHIPMENT
    # The same words whether the shipment is foreign, unassigned or missing.
    assert str(refused.value) == "the shipment is not assigned to the vehicle"
    assert await telemetry_count(tenants.factory, event.event_id) == 0
    assert await history(beta) == []


@pytest.mark.integration
@pytest.mark.asyncio
async def test_legitimate_telemetry_is_stored_once(
    tenants: TenancyHarness, rivals: tuple[Fleet, Fleet]
) -> None:
    alpha, beta = rivals
    service = GpsTelemetryService(tenants.factory)
    carried = fix(alpha, alpha.shipment["id"])

    assert await service.persist(carried) is GpsTelemetryOutcome.INSERTED
    assert await service.persist(carried) is GpsTelemetryOutcome.DUPLICATE  # redelivery
    assert await service.persist(fix(alpha, None)) is GpsTelemetryOutcome.INSERTED
    assert await history(alpha) == [str(carried.event_id)]
    assert await history(beta) == []


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("recorded_after_end", "accepted"),
    [
        (timedelta(minutes=-10), True),  # accepted by the API, consumed after the delivery
        (timedelta(minutes=5), True),  # the device clock may run ahead by the allowed skew
        (timedelta(minutes=5, seconds=1), False),  # recorded after the vehicle was released
    ],
)
async def test_an_ended_assignment_covers_only_what_was_recorded_during_it(
    tenants: TenancyHarness,
    rivals: tuple[Fleet, Fleet],
    recorded_after_end: timedelta,
    accepted: bool,
) -> None:
    """Consumer lag, retries and replays must not lose a position the API accepted."""
    alpha, _ = rivals
    event = fix(alpha, alpha.shipment["id"])
    await end_assignment(tenants, alpha, event.recorded_at - recorded_after_end)
    service = GpsTelemetryService(tenants.factory)

    if accepted:
        assert await service.persist(event) is GpsTelemetryOutcome.INSERTED
    else:
        with pytest.raises(GpsEventRejectedError):
            await service.persist(event)
    assert await telemetry_count(tenants.factory, event.event_id) == int(accepted)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_reused_event_id_cannot_overwrite_another_tenants_position(
    tenants: TenancyHarness, rivals: tuple[Fleet, Fleet]
) -> None:
    alpha, beta = rivals
    service = GpsTelemetryService(tenants.factory)
    original = fix(beta, beta.shipment["id"])
    await service.persist(original)

    reused = fix(alpha, alpha.shipment["id"]).model_copy(update={"event_id": original.event_id})
    assert await service.persist(reused) is GpsTelemetryOutcome.DUPLICATE

    assert await history(beta) == [str(original.event_id)]
    assert await history(alpha) == []


# -- the evaluation boundary -------------------------------------------------------


class _MustNotRun:
    async def evaluate(self, event: GpsEvent) -> None:
        raise AssertionError(f"event {event.event_id} reached an evaluator")


@pytest.mark.integration
@pytest.mark.asyncio
@FORGERIES
async def test_a_forged_shipment_reaches_no_evaluator(
    tenants: TenancyHarness, rivals: tuple[Fleet, Fleet], kind: str
) -> None:
    alpha, beta = rivals
    handler = EvaluationGpsEventHandler(
        _MustNotRun(),  # type: ignore[arg-type]
        associations=ShipmentAssociationGuard(tenants.factory),
    )
    with pytest.raises(GpsEventRejectedError):
        await handler.handle(fix(alpha, await forged_shipment(kind, alpha, beta)))


# -- both real workers, fed directly through Kafka ------------------------------------


@pytest.mark.kafka_postgres_redis
@pytest.mark.asyncio
async def test_direct_kafka_events_cannot_claim_another_tenants_shipment(
    tenants: TenancyHarness,
    rivals: tuple[Fleet, Fleet],
    namespace: str,
    redis_client: Redis,
) -> None:
    alpha, beta = rivals
    topic = unique("gps.events.owner-test")
    gps_dlq, eval_dlq = unique("gps.events.dlq-owner"), unique("gps.events.eval-dlq-owner")
    gps_group, eval_group = unique("fp-gps-owner"), unique("fp-eval-owner")
    persistence = persistence_settings(
        topic=topic, dlq_topic=gps_dlq, group_id=gps_group, prefix=namespace
    )
    evaluation = evaluation_settings(topic=topic, dlq_topic=eval_dlq, group_id=eval_group)
    for fleet in rivals:  # deviation and intelligence only look at moving shipments
        response = await fleet.owner.patch(
            f"/shipments/{fleet.shipment['id']}/status", {"status": "in_transit"}
        )
        assert response.status_code == 200, response.text
        # Overdue: the first position that counts for a shipment makes it late,
        # which is worth a notification.
        overdue = {"latest_delivery_at": (NOW - timedelta(minutes=30)).isoformat()}
        response = await fleet.owner.patch(f"/shipments/{fleet.shipment['id']}", overdue)
        assert response.status_code == 200, response.text

    foreign = fix(alpha, beta.shipment["id"], minutes_ago=5)
    unassigned = fix(
        alpha,
        await forged_shipment("same organization, not assigned", alpha, beta),
        minutes_ago=4,
    )
    carried = fix(alpha, alpha.shipment["id"], minutes_ago=3)
    no_shipment = fix(alpha, None, minutes_ago=2)
    forged, legitimate = (foreign, unassigned), (carried, no_shipment)
    replayer = KafkaDlqReplayPublisher(
        bootstrap_servers=get_settings().kafka_bootstrap_servers, delivery_timeout_seconds=15
    )
    try:
        for event in (*forged, *legitimate):
            await inject(topic, event)

        stats = (
            await run_persistence_until(persistence, lambda service: service.stats.received >= 4)
        ).service.stats
        # Refused at once, without retries, and without blocking what follows.
        assert (stats.quarantined, stats.invalid, stats.processed, stats.retries) == (2, 2, 2, 0)
        assert await committed_offsets(gps_group, topic) == {0: 4}
        envelopes = [json.loads(record.value) for record in await consume_all(gps_dlq, 2)]
        assert {item["event_id"] for item in envelopes} == {str(e.event_id) for e in forged}
        assert {item["error"]["type"] for item in envelopes} == {INVALID_SHIPMENT}
        assert {item["attempts"] for item in envelopes} == {1}

        stats = (
            await run_evaluation_until(evaluation, lambda service: service.stats.received >= 4)
        ).service.stats
        assert (stats.quarantined, stats.processed, stats.retries) == (2, 2, 0)
        assert await committed_offsets(eval_group, topic) == {0: 4}
        await consume_all(eval_dlq, 2)

        # Recovery: an operator replays the forged record, and Kafka redelivers a
        # legitimate one after its shipment has been delivered.
        await end_assignment(tenants, alpha, NOW - timedelta(minutes=1))
        payload = next(
            decode_dlq_payload(json.dumps(item).encode())
            for item in envelopes
            if item["event_id"] == str(foreign.event_id)
        )
        await replayer.start()
        await replayer.publish(
            topic=topic, key=str(foreign.vehicle_id).encode(), payload=payload, correlation_id=None
        )
        await inject(topic, carried)
        stats = (
            await run_persistence_until(persistence, lambda service: service.stats.received >= 2)
        ).service.stats
        assert (stats.quarantined, stats.processed, stats.telemetry_duplicates) == (1, 1, 1)
        stats = (
            await run_evaluation_until(evaluation, lambda service: service.stats.received >= 2)
        ).service.stats
        assert (stats.quarantined, stats.processed) == (1, 1)

        # Beta sees nothing of Alpha's vehicle; Alpha's own events are intact.
        assert await history(beta) == []
        assert await history(alpha) == [str(carried.event_id)]
        for event in forged:
            assert await telemetry_count(tenants.factory, event.event_id) == 0
        for event in legitimate:
            assert await telemetry_count(tenants.factory, event.event_id) == 1
        latest = await LiveLocationRepository(redis_client, prefix=namespace).latest(
            carried.vehicle_id
        )
        assert latest is not None and latest.event_id == no_shipment.event_id
        async with tenants.factory() as session:
            assert foreign.shipment_id is not None
            assert await session.get(ShipmentIntelligence, foreign.shipment_id) is None
            for table in (IntelligenceEvent, Alert):
                rows = await session.scalars(
                    select(table).where(
                        table.shipment_id.in_([foreign.shipment_id, unassigned.shipment_id])
                    )
                )
                assert list(rows) == []
            entered = await session.scalars(
                select(Alert.event_id).where(
                    Alert.vehicle_id == carried.vehicle_id,
                    Alert.type == AlertType.GEOFENCE_ENTER,
                )
            )
            assert list(entered) == [carried.event_id]  # the first legitimate event

        dispatcher = NotificationDispatcher(tenants.factory, tenants.settings)
        while (await dispatcher.run_batch()).events:
            pass
        told = {}
        for fleet in rivals:
            inbox = (await fleet.owner.get("/notifications")).json()["items"]
            told[fleet.shipment["id"]] = {item["event_type"] for item in inbox}
        # Alpha's own late shipment was reported, Beta's forged one was not.
        assert told == {alpha.shipment["id"]: {"shipment.delayed"}, beta.shipment["id"]: set()}
    finally:
        await replayer.close()
        await delete_topics(topic, gps_dlq, eval_dlq)
