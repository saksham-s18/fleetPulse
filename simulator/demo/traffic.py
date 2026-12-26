"""The demo's vehicles drive on, for as long as this runs.

They go back and forth on the routes of their shipments and report through
``POST /api/v1/locations`` with their own device tokens, like any tracker. It needs no
password: the seed left the tokens in the :class:`DemoStore`. When the demo is reset, its
vehicles stop.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from datetime import datetime
from random import Random
from urllib.error import HTTPError
from uuid import UUID

from app.schemas.gps import GpsEvent
from simulator.demo import fleet
from simulator.demo.store import DemoState, DemoStore
from simulator.generator import GpsEventGenerator
from simulator.routes import Route
from simulator.runner import SimulationRunner, SimulationStats
from simulator.transport import EventPublisher, TransportError

logger = logging.getLogger(__name__)

INTERVAL_SECONDS = 5.0
#: After a longer pause (a laptop that slept) vehicles go on from where they were.
_LONGEST_STEP_SECONDS = 30.0
_CONFLICT = 409


class NoDemoError(RuntimeError):
    """There is nothing to drive."""


def _there_and_back(planned: fleet.PlannedRoute) -> Route:
    town = planned.key == "city"
    way = tuple(planned.path)
    return Route(planned.name, way + way[-2::-1], 20 if town else 65, 40 if town else 85)


_ROUTES = {planned.key: _there_and_back(planned) for planned in fleet.ROUTES}
_PARKED = Route(
    "Berlin South depot", (fleet.DEPOT, (fleet.DEPOT[0], fleet.DEPOT[1] + 1e-4), fleet.DEPOT), 0, 0
)


class _Fleet(GpsEventGenerator):
    """The vehicles of one organization, each on its own route."""

    def __init__(self, state: DemoState, places: dict[str, float]) -> None:
        self.run = state.run
        self.tokens = {UUID(item.vehicle_id): item.token for item in state.vehicles.values()}
        self.shipments = {
            UUID(item.vehicle_id): UUID(item.shipment_id)
            for item in state.vehicles.values()
            if item.shipment_id is not None
        }
        super().__init__(list(self.tokens), rng=Random(state.run))
        for item in state.vehicles.values():
            route = _PARKED if item.route is None else _ROUTES[item.route]
            distance = places.get(item.vehicle_id, item.distance_km)
            self.place(UUID(item.vehicle_id), route, distance)

    def generate(self, recorded_at: datetime, elapsed_seconds: float) -> list[GpsEvent]:
        return [
            event.model_copy(update={"shipment_id": self.shipments.get(event.vehicle_id)})
            for event in super().generate(recorded_at, elapsed_seconds)
        ]


class Traffic:
    """All demos of this installation. Follows the store: new ones join, removed ones stop."""

    def __init__(self, store: DemoStore) -> None:
        self._store = store
        self._fleets: dict[str, _Fleet] = {}
        #: Of all vehicles that drive now; always the same dictionary.
        self.tokens: dict[UUID, str] = {}
        #: Set when no demo is left.
        self.finished = asyncio.Event()
        if not self._follow():
            raise NoDemoError(
                "There is no demo data to drive with. Create it first (docs/local.md, Demo data)."
            )

    def generate(self, recorded_at: datetime, elapsed_seconds: float) -> list[GpsEvent]:
        events: list[GpsEvent] = []
        for state in self._follow():
            vehicles = self._fleets[state.organization_id]
            events += vehicles.generate(recorded_at, min(elapsed_seconds, _LONGEST_STEP_SECONDS))
            self._store.save_places(state, vehicles.places)
        return events

    def forget_shipment(self, vehicle_id: UUID) -> None:
        for vehicles in self._fleets.values():
            vehicles.shipments.pop(vehicle_id, None)

    def _follow(self) -> list[DemoState]:
        states = [state for state in self._store.all() if state.ready and state.vehicles]
        known, self._fleets = self._fleets, {}
        for state in states:
            vehicles = known.get(state.organization_id)
            if vehicles is None or vehicles.run != state.run:
                vehicles = _Fleet(state, self._store.places(state))
                logger.info("%d vehicles of demo %s drive", len(state.vehicles), state.run)
            self._fleets[state.organization_id] = vehicles
        self.tokens.clear()
        for vehicles in self._fleets.values():
            self.tokens.update(vehicles.tokens)
        if not states:
            self.finished.set()
        return states


class TrafficPublisher:
    """Sends a position again without its shipment if that is no longer on board."""

    def __init__(
        self, traffic: Traffic, connect: Callable[[dict[UUID, str]], EventPublisher]
    ) -> None:
        self._traffic = traffic
        self._publisher = connect(traffic.tokens)

    async def publish(self, event: GpsEvent) -> None:
        try:
            await self._publisher.publish(event)
        except TransportError as exc:
            cause = exc.__cause__
            refused = isinstance(cause, HTTPError) and cause.code == _CONFLICT
            if not refused or event.shipment_id is None:
                raise
            await self._publisher.publish(event.model_copy(update={"shipment_id": None}))
            self._traffic.forget_shipment(event.vehicle_id)
            logger.info("Vehicle %s no longer carries its shipment", event.vehicle_id)

    async def close(self) -> None:
        await self._publisher.close()


async def drive(
    store: DemoStore,
    connect: Callable[[dict[UUID, str]], EventPublisher],
    *,
    interval_seconds: float = INTERVAL_SECONDS,
    stop_event: asyncio.Event | None = None,
) -> SimulationStats:
    """Until ``stop_event`` is set or the last demo is removed."""
    traffic = Traffic(store)
    if stop_event is not None:
        traffic.finished = stop_event
    runner = SimulationRunner(
        traffic,
        TrafficPublisher(traffic, connect),
        interval_seconds=interval_seconds,
        stop_event=traffic.finished,
    )
    return await runner.run()
