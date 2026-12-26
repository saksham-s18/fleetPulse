"""The demo's vehicles go on driving: on their routes, from where they are, until told to stop."""

from __future__ import annotations

import asyncio
import io
from datetime import UTC, datetime, timedelta
from email.message import Message
from pathlib import Path
from urllib.error import HTTPError
from uuid import UUID, uuid4

import pytest

from app.schemas.gps import GpsEvent
from app.services.intelligence.route_geometry import RouteGeometry
from simulator.demo import fleet
from simulator.demo.store import DemoState, DemoStore, DemoTracker
from simulator.demo.traffic import NoDemoError, Traffic, TrafficPublisher, drive
from simulator.transport import TransportError

NOW = datetime(2026, 12, 26, 12, 0, tzinfo=UTC)
TICK = 5.0


@pytest.fixture
def store(tmp_path: Path) -> DemoStore:
    return DemoStore(tmp_path)


def tracker(route: str | None = None, distance: float = 0.0, **more: str) -> DemoTracker:
    return DemoTracker(str(uuid4()), f"token-{uuid4()}", route, distance, **more)


def demo(store: DemoStore, *trackers: DemoTracker, ready: bool = True) -> DemoState:
    vehicles = {f"v{index:02}": item for index, item in enumerate(trackers, 1)}
    state = DemoState(str(uuid4()), uuid4().hex[:8], ready, vehicles)
    store.save(state)
    return state


def ticks(traffic: Traffic, count: int, elapsed: float = TICK) -> list[GpsEvent]:
    events: list[GpsEvent] = []
    for index in range(count):
        events += traffic.generate(NOW + timedelta(seconds=index * elapsed), elapsed)
    return events


def geometry(route: str) -> RouteGeometry:
    return RouteGeometry.from_points(fleet.route(route).path)


@pytest.mark.parametrize("route", [item.key for item in fleet.ROUTES])
def test_a_vehicle_follows_its_route_there_and_back(store: DemoStore, route: str) -> None:
    length = fleet.route(route).length_km
    demo(store, tracker(route, length - 0.5))
    # Far enough to arrive, turn round and be on the way home.
    events = ticks(Traffic(store), 60)

    line = geometry(route)
    placed = [line.project((event.latitude, event.longitude)) for event in events]
    assert max(item.distance_m for item in placed) < 30
    along = [item.along_m / 1000 for item in placed]
    turned = along.index(max(along))
    assert 0 < turned < len(along) - 1
    assert along[-1] < along[turned]
    assert all(event.speed_kmph and event.speed_kmph > 15 for event in events)


def test_it_starts_where_the_seed_or_the_last_traffic_left_it(store: DemoStore) -> None:
    demo(store, tracker("leipzig", 50.0))
    first = ticks(Traffic(store), 1, 0)[0]
    line = geometry("leipzig")
    assert line.project((first.latitude, first.longitude)).along_m == pytest.approx(50_000, 200)

    last = ticks(Traffic(store), 100)[-1]
    again = ticks(Traffic(store), 1, 0)[0]
    assert (again.latitude, again.longitude) == (last.latitude, last.longitude)
    assert line.project((again.latitude, again.longitude)).along_m > 55_000


def test_a_computer_that_slept_does_not_make_vehicles_jump(store: DemoStore) -> None:
    demo(store, tracker("hamburg", 10.0))
    traffic = Traffic(store)
    ticks(traffic, 1, 0)
    event = traffic.generate(NOW, 8 * 3600)[0]
    assert geometry("hamburg").project((event.latitude, event.longitude)).along_m < 12_000


def test_a_vehicle_without_a_route_is_parked_at_the_depot(store: DemoStore) -> None:
    demo(store, tracker())
    events = ticks(Traffic(store), 20)
    assert {event.speed_kmph for event in events} == {0}
    assert len({(event.latitude, event.longitude) for event in events}) == 1
    assert (events[0].latitude, events[0].longitude) == pytest.approx(fleet.DEPOT, abs=0.001)


def test_the_same_demo_always_moves_the_same_way(store: DemoStore, tmp_path: Path) -> None:
    state = demo(store, tracker("city", 1.0), tracker("oder", 2.0))
    copy = DemoStore(tmp_path / "copy")
    copy.save(state)

    def places(events: list[GpsEvent]) -> list[tuple[UUID, float, float]]:
        return [(event.vehicle_id, event.latitude, event.longitude) for event in events]

    assert places(ticks(Traffic(store), 30)) == places(ticks(Traffic(copy), 30))


def test_a_position_names_the_shipment_on_board(store: DemoStore) -> None:
    shipment = str(uuid4())
    demo(store, tracker("city", shipment_id=shipment), tracker())
    assert [event.shipment_id for event in ticks(Traffic(store), 1)] == [UUID(shipment), None]


def test_there_must_be_a_finished_demo(store: DemoStore) -> None:
    with pytest.raises(NoDemoError):
        Traffic(store)
    demo(store, tracker("city"), ready=False)
    with pytest.raises(NoDemoError):
        Traffic(store)


def test_a_removed_demo_stops_and_stays_removed(store: DemoStore, tmp_path: Path) -> None:
    mine, theirs = demo(store, tracker("city")), demo(store, tracker("oder"))
    traffic = Traffic(store)
    assert len(ticks(traffic, 1)) == 2

    store.forget(UUID(mine.organization_id))
    [left] = ticks(traffic, 1)
    assert str(left.vehicle_id) == theirs.vehicles["v01"].vehicle_id
    assert not traffic.finished.is_set()
    assert not list(tmp_path.glob(f"{mine.organization_id}*"))

    store.forget(UUID(theirs.organization_id))
    assert ticks(traffic, 1) == []
    assert traffic.finished.is_set()
    assert not list(tmp_path.iterdir())


def test_a_demo_that_is_seeded_meanwhile_joins(store: DemoStore) -> None:
    demo(store, tracker("city"))
    traffic = Traffic(store)
    demo(store, tracker("oder"), tracker())
    assert len(ticks(traffic, 1)) == 3


def test_tokens_are_not_written_by_the_traffic(store: DemoStore) -> None:
    state = demo(store, tracker("city"))
    ticks(Traffic(store), 3)
    assert store.load(UUID(state.organization_id)) == state


# -- sending ------------------------------------------------------------
class Api:
    """Answers with the given status codes, then with 202."""

    def __init__(self, *answers: int) -> None:
        self.answers = list(answers)
        self.events: list[GpsEvent] = []
        self.tokens: dict[UUID, str] = {}

    def __call__(self, tokens: dict[UUID, str]) -> Api:
        self.tokens = tokens
        return self

    async def publish(self, event: GpsEvent) -> None:
        self.events.append(event)
        status = self.answers.pop(0) if self.answers else 202
        if status != 202:
            cause = HTTPError("http://api", status, "", Message(), io.BytesIO())
            raise TransportError("refused") from cause

    async def close(self) -> None:
        return None


def send(traffic: Traffic, api: Api, count: int = 1) -> None:
    async def run() -> None:
        publisher = TrafficPublisher(traffic, api)
        for _ in range(count):
            for event in ticks(traffic, 1):
                await publisher.publish(event)

    asyncio.run(run())


def test_each_vehicle_reports_with_its_own_token(store: DemoStore) -> None:
    state = demo(store, tracker("city"), tracker("oder"))
    api = Api()
    send(Traffic(store), api)
    assert api.tokens == {UUID(v.vehicle_id): v.token for v in state.vehicles.values()}


def test_a_shipment_that_was_delivered_is_no_longer_named(store: DemoStore) -> None:
    demo(store, tracker("city", shipment_id=str(uuid4())))
    api = Api(409)
    send(Traffic(store), api, 2)
    assert [event.shipment_id is None for event in api.events] == [False, True, True]


def test_a_vehicle_that_may_not_report_keeps_its_shipment(store: DemoStore) -> None:
    """In the workshop: refused with and without the shipment, so it was not the shipment."""
    demo(store, tracker("city", shipment_id=str(uuid4())))
    traffic, api = Traffic(store), Api(409, 409)
    with pytest.raises(TransportError):
        send(traffic, api)
    send(traffic, api)
    assert api.events[-1].shipment_id is not None


def test_other_failures_are_not_repeated(store: DemoStore) -> None:
    demo(store, tracker("city", shipment_id=str(uuid4())))
    api = Api(503)
    with pytest.raises(TransportError):
        send(Traffic(store), api)
    assert len(api.events) == 1


def test_driving_ends_when_the_demo_is_removed(store: DemoStore) -> None:
    state = demo(store, tracker("city"))
    api = Api()

    async def run() -> int:
        async def remove() -> None:
            while len(api.events) < 3:
                await asyncio.sleep(0.005)
            store.forget(UUID(state.organization_id))

        removal = asyncio.create_task(remove())
        stats = await asyncio.wait_for(drive(store, api, interval_seconds=0.01), 10)
        await removal
        return stats.events_sent

    assert asyncio.run(run()) >= 3
