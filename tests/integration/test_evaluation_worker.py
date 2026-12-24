"""The evaluation worker against a real Kafka broker and PostgreSQL.

Needs the Compose services and a migrated database::

    docker compose up -d kafka postgres
    alembic upgrade head
    pytest -m kafka tests/integration/test_evaluation_worker.py

The tests prove the delivery semantics that mocks cannot: an alert is raised
once per confirmed transition even when Kafka redelivers, the offset only moves
after PostgreSQL holds the result (or the DLQ acknowledged the message), and
the evaluation group has its own DLQ.
"""

import json
from datetime import timedelta
from uuid import uuid4

import pytest
from pydantic import SecretStr

from app.models.enums import AlertType, ZoneState
from tests.integration.db_helpers import create_assignment_record
from tests.integration.geo_support import BASE, GeoTracker, make_event, offset
from tests.integration.kafka_support import (
    committed_offsets,
    consume_one,
    delete_topics,
    evaluation_settings,
    publish_events,
    publish_raw,
    run_evaluation_until,
    unique,
)

pytestmark = pytest.mark.kafka


@pytest.fixture
def topics() -> tuple[str, str, str]:
    return (
        unique("gps.events.eval-test"),
        unique("gps.events.eval-dlq-test"),
        unique("fp-eval-test"),
    )


@pytest.mark.asyncio
async def test_an_event_inside_a_geofence_raises_one_alert_then_commits(
    geo: GeoTracker, topics: tuple[str, str, str]
) -> None:
    topic, dlq_topic, group_id = topics
    vehicle_id = await geo.vehicle()
    zone = await geo.circle()
    event = make_event(vehicle_id, offset(geo.anchor, 0, 20), seconds=0)

    try:
        await publish_events(topic, [event])
        resources = await run_evaluation_until(
            evaluation_settings(topic=topic, dlq_topic=dlq_topic, group_id=group_id),
            lambda service: service.stats.processed >= 1,
        )

        alerts = await geo.alerts(vehicle_id, geofence_id=zone.id)
        assert [(a.type, a.event_id) for a in alerts] == [
            (AlertType.GEOFENCE_ENTER, event.event_id)
        ]
        state = await geo.state(zone.id, vehicle_id)
        assert state is not None and state.zone_state is ZoneState.INSIDE
        assert resources.service.stats.applied == 1
        assert resources.service.stats.telemetry_inserted == 0  # this group never persists
        assert await committed_offsets(group_id, topic) == {0: 1}
    finally:
        await delete_topics(topic, dlq_topic)


@pytest.mark.asyncio
async def test_a_redelivered_event_does_not_raise_a_second_alert(
    geo: GeoTracker, topics: tuple[str, str, str]
) -> None:
    topic, dlq_topic, group_id = topics
    vehicle_id = await geo.vehicle()
    zone = await geo.circle()
    event = make_event(vehicle_id, geo.anchor, seconds=0)
    settings = evaluation_settings(topic=topic, dlq_topic=dlq_topic, group_id=group_id)

    try:
        await publish_events(topic, [event])
        await run_evaluation_until(settings, lambda service: service.stats.processed >= 1)
        # Kafka delivers the same event again (a producer retry, or the group's
        # offsets were reset): the worker processes it and must change nothing.
        await publish_events(topic, [event])
        second = await run_evaluation_until(settings, lambda service: service.stats.processed >= 1)

        assert len(await geo.alerts(vehicle_id, geofence_id=zone.id)) == 1
        assert second.service.stats.location_duplicates == 1
        assert await committed_offsets(group_id, topic) == {0: 2}
    finally:
        await delete_topics(topic, dlq_topic)


@pytest.mark.asyncio
async def test_a_group_replayed_from_the_start_reaches_the_same_state(
    geo: GeoTracker, topics: tuple[str, str, str]
) -> None:
    """A new group (offsets reset) re-reads history and creates no duplicate alerts."""
    topic, dlq_topic, group_id = topics
    vehicle_id = await geo.vehicle()
    zone = await geo.circle()
    events = [
        make_event(vehicle_id, offset(geo.anchor, 0, 10), seconds=0),
        make_event(vehicle_id, offset(geo.anchor, 0, 5000), seconds=60),
    ]

    try:
        await publish_events(topic, events)
        await run_evaluation_until(
            evaluation_settings(topic=topic, dlq_topic=dlq_topic, group_id=group_id),
            lambda service: service.stats.processed >= 2,
        )
        before = [(a.type, a.event_id) for a in await geo.alerts(vehicle_id)]
        assert before == [
            (AlertType.GEOFENCE_ENTER, events[0].event_id),
            (AlertType.GEOFENCE_EXIT, events[1].event_id),
        ]

        replay = await run_evaluation_until(
            evaluation_settings(
                topic=topic, dlq_topic=dlq_topic, group_id=unique("fp-eval-replay")
            ),
            lambda service: service.stats.processed >= 2,
        )

        assert [(a.type, a.event_id) for a in await geo.alerts(vehicle_id)] == before
        # The newest event is a duplicate; the older one is behind the stored state.
        assert replay.service.stats.location_duplicates == 1
        assert replay.service.stats.stale == 1
        state = await geo.state(zone.id, vehicle_id)
        assert state is not None and state.zone_state is ZoneState.OUTSIDE
    finally:
        await delete_topics(topic, dlq_topic)


@pytest.mark.asyncio
async def test_out_of_order_events_never_rewind_the_state(
    geo: GeoTracker, topics: tuple[str, str, str]
) -> None:
    topic, dlq_topic, group_id = topics
    vehicle_id = await geo.vehicle()
    zone = await geo.circle()
    inside, outside = offset(geo.anchor, 0, 10), offset(geo.anchor, 0, 5000)
    events = [
        make_event(vehicle_id, inside, seconds=0),
        make_event(vehicle_id, outside, seconds=60),
        make_event(vehicle_id, inside, seconds=30),  # delivered late
    ]

    try:
        await publish_events(topic, events)
        resources = await run_evaluation_until(
            evaluation_settings(topic=topic, dlq_topic=dlq_topic, group_id=group_id),
            lambda service: service.stats.processed >= 3,
        )

        alerts = await geo.alerts(vehicle_id, geofence_id=zone.id)
        assert [alert.type for alert in alerts] == [
            AlertType.GEOFENCE_ENTER,
            AlertType.GEOFENCE_EXIT,
        ]
        assert resources.service.stats.stale == 1
        state = await geo.state(zone.id, vehicle_id)
        assert state is not None and state.zone_state is ZoneState.OUTSIDE
        assert state.last_recorded_at == BASE + timedelta(seconds=60)
    finally:
        await delete_topics(topic, dlq_topic)


@pytest.mark.asyncio
async def test_a_route_deviation_event_raises_an_alert(
    geo: GeoTracker, topics: tuple[str, str, str]
) -> None:
    topic, dlq_topic, group_id = topics
    vehicle_id = await geo.vehicle()
    origin, destination = offset(geo.anchor, 0, 0), offset(geo.anchor, 0, 20_000)
    shipment_id = await geo.shipment(origin, destination)
    await create_assignment_record(geo.session_factory, vehicle_id, shipment_id, around=BASE)
    on_route = make_event(
        vehicle_id, offset(geo.anchor, 0, 10_000), seconds=0, shipment_id=shipment_id
    )
    off_route = make_event(
        vehicle_id, offset(geo.anchor, 9_000, 10_000), seconds=60, shipment_id=shipment_id
    )

    try:
        await publish_events(topic, [on_route, off_route])
        await run_evaluation_until(
            evaluation_settings(topic=topic, dlq_topic=dlq_topic, group_id=group_id),
            lambda service: service.stats.processed >= 2,
        )

        alerts = await geo.alerts(vehicle_id)
        assert [(a.type, a.shipment_id, a.event_id) for a in alerts] == [
            (AlertType.ROUTE_DEVIATION, shipment_id, off_route.event_id)
        ]
        assert 8_500 < alerts[0].details["deviation_meters"] < 9_500
    finally:
        await delete_topics(topic, dlq_topic)


@pytest.mark.asyncio
async def test_a_database_outage_dead_letters_to_the_evaluation_dlq(
    geo: GeoTracker, topics: tuple[str, str, str]
) -> None:
    topic, dlq_topic, group_id = topics
    vehicle_id = await geo.vehicle()
    event = make_event(vehicle_id, geo.anchor, seconds=0)
    settings = evaluation_settings(
        topic=topic, dlq_topic=dlq_topic, group_id=group_id, max_attempts=2
    ).model_copy(
        update={
            "database_url": SecretStr("postgresql+asyncpg://fleetpulse@127.0.0.1:1/fleetpulse"),
            "db_connect_timeout_seconds": 0.2,
        }
    )

    try:
        await publish_events(topic, [event])
        resources = await run_evaluation_until(
            settings, lambda service: service.stats.quarantined >= 1
        )

        assert resources.service.stats.telemetry_failures == 2  # both attempts failed
        assert resources.service.stats.processed == 0
        # The offset moved only after the DLQ acknowledged the message.
        assert await committed_offsets(group_id, topic) == {0: 1}
        record = await consume_one(dlq_topic)
        envelope = json.loads(record.value)
        assert envelope["event_id"] == str(event.event_id)
        assert envelope["original_topic"] == topic
        assert envelope["error"]["type"] == "postgres_error"
        assert "127.0.0.1" not in json.dumps(envelope["error"])  # no connection details
        assert await geo.alerts(vehicle_id) == []
    finally:
        await delete_topics(topic, dlq_topic)


@pytest.mark.asyncio
async def test_a_poison_message_is_quarantined_and_does_not_block_the_group(
    geo: GeoTracker, topics: tuple[str, str, str]
) -> None:
    topic, dlq_topic, group_id = topics
    vehicle_id = await geo.vehicle()
    zone = await geo.circle()
    good = make_event(vehicle_id, geo.anchor, seconds=0)

    try:
        await publish_raw(topic, b"{definitely not json", key=uuid4().bytes)
        await publish_events(topic, [good])
        resources = await run_evaluation_until(
            evaluation_settings(topic=topic, dlq_topic=dlq_topic, group_id=group_id),
            lambda service: service.stats.received >= 2,
        )

        assert resources.service.stats.quarantined == 1 and resources.service.stats.invalid == 1
        assert resources.service.stats.processed == 1
        assert len(await geo.alerts(vehicle_id, geofence_id=zone.id)) == 1
        assert await committed_offsets(group_id, topic) == {0: 2}
        record = await consume_one(dlq_topic)
        assert json.loads(record.value)["error"]["type"] == "invalid_json"
    finally:
        await delete_topics(topic, dlq_topic)
