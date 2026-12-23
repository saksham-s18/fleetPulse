"""Run, verify and clean up intelligence demo scenarios through the real API.

Everything goes through the public REST API and the real GPS ingestion
endpoint (``POST /api/v1/locations`` -> Kafka -> workers): the runner never
writes to PostgreSQL or Redis. Every object it creates is marked as demo data
(``DEMO-<run>`` registration numbers, shipment references and licence numbers,
``DEMO <run>`` route names) and recorded in a JSON *manifest*, which
``cleanup`` uses to retire exactly those objects - cancel open shipments, end
assignments, deactivate routes, vehicles and drivers - again through the API.
History (trips, events, alerts) is kept, as it would be for real data.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import NAMESPACE_URL, UUID, uuid5

from app.schemas.gps import GpsEvent
from simulator.api import ApiClient, ApiError
from simulator.scenarios import Journey, Scenario, build
from simulator.transport import EventPublisher

logger = logging.getLogger(__name__)

DEMO_PREFIX = "DEMO"
MANIFEST_VERSION = 1


@dataclass
class JourneyRecord:
    scenario: str
    index: int
    vehicle_id: str
    driver_id: str
    route_id: str
    shipment_id: str
    assignment_id: str
    started_at: str
    last_fix_at: str
    fixes: int
    expectation: dict[str, Any]
    delivered: bool = False


@dataclass
class Manifest:
    run_id: str
    seed: int
    created_at: str
    api_url: str
    journeys: list[JourneyRecord] = field(default_factory=list)
    version: int = MANIFEST_VERSION

    def save(self, path: Path) -> None:
        path.write_text(json.dumps(asdict(self), indent=2), encoding="utf-8")

    @classmethod
    def load(cls, path: Path) -> Manifest:
        data = json.loads(path.read_text(encoding="utf-8"))
        if data.get("version") != MANIFEST_VERSION:
            raise ValueError(f"unsupported manifest version {data.get('version')!r}")
        journeys = [JourneyRecord(**item) for item in data.pop("journeys")]
        return cls(**data, journeys=journeys)


def run_id_for(seed: int, now: datetime) -> str:
    """Short, unique-enough id: the seed plus the minute the run started."""
    return f"{seed % 1000:03d}{now.strftime('%d%H%M')}"


class ScenarioRunner:
    def __init__(
        self,
        api: ApiClient,
        publisher: EventPublisher,
        *,
        api_url: str,
        seed: int,
        now: datetime | None = None,
        clock: Any = time.monotonic,
    ) -> None:
        self._api = api
        self._publisher = publisher
        self._seed = seed
        self._now = now or datetime.now(UTC)
        self._clock = clock
        self.manifest = Manifest(
            run_id=run_id_for(seed, self._now),
            seed=seed,
            created_at=self._now.isoformat(),
            api_url=api_url,
        )

    # -- run --------------------------------------------------------------------
    async def run(
        self, names: list[str], *, copies: int = 1, fleet_size: int = 5, manifest: Path
    ) -> Manifest:
        try:
            for name in names:
                for copy in range(copies):
                    scenario = build(name, seed=self._seed, copy=copy, fleet_size=fleet_size)
                    await self._run_scenario(scenario)
        finally:
            # Whatever was created is recorded, so cleanup works after a failure too.
            self.manifest.save(manifest)
        return self.manifest

    async def _run_scenario(self, scenario: Scenario) -> None:
        logger.info("Scenario %s: %s", scenario.name, scenario.description)
        for journey in scenario.journeys:
            record = await self._create(scenario.name, journey)
            await self._publish(record, journey)
            if journey.deliver:
                await self._wait_until_processed(record)
                await self._api.request(
                    "PATCH",
                    f"/api/v1/shipments/{record.shipment_id}/status",
                    body={"status": "delivered"},
                )
                record.delivered = True

    async def _create(self, scenario: str, journey: Journey) -> JourneyRecord:
        index = len(self.manifest.journeys) + 1
        tag = f"{DEMO_PREFIX}-{self.manifest.run_id}-{index:03d}"
        started = self._now - timedelta(seconds=journey.span_s)
        vehicle = await self._api.request(
            "POST",
            "/api/v1/vehicles",
            body={"registration_number": tag, "vehicle_type": "demo-van"},
        )
        record = JourneyRecord(
            scenario=scenario,
            index=index,
            vehicle_id=vehicle["id"],
            driver_id="",
            route_id="",
            shipment_id="",
            assignment_id="",
            started_at=started.isoformat(),
            last_fix_at="",
            fixes=len(journey.fixes),
            # JSON-normalised (tuples become lists), exactly as the manifest stores it.
            expectation=json.loads(json.dumps(asdict(journey.expectation))),
        )
        self.manifest.journeys.append(record)
        driver = await self._api.request(
            "POST",
            "/api/v1/drivers",
            body={"full_name": f"Demo driver {index}", "license_number": tag},
        )
        record.driver_id = driver["id"]
        stops = [
            {"name": name, "latitude": point[0], "longitude": point[1]}
            for name, point in zip(
                ["depot", *[f"waypoint {n}" for n in range(1, len(journey.stops) - 1)], "customer"],
                journey.stops,
                strict=True,
            )
        ]
        route = await self._api.request(
            "POST",
            "/api/v1/routes",
            body={
                "name": f"{DEMO_PREFIX} {self.manifest.run_id} {scenario} {index}",
                "description": "FleetPulse simulator demo data",
                "stops": stops,
            },
            headers={"Idempotency-Key": f"{tag}-route"},
        )
        record.route_id = route["id"]

        def at(offset_s: float | None) -> str | None:
            return None if offset_s is None else (started + timedelta(seconds=offset_s)).isoformat()

        shipment = await self._api.request(
            "POST",
            "/api/v1/shipments",
            body={
                "reference": tag,
                "origin": stops[0],
                "destination": stops[-1],
                "expected_delivery_at": at(journey.expected_offset_s),
                "latest_delivery_at": at(journey.latest_offset_s),
            },
        )
        record.shipment_id = shipment["id"]
        await self._api.request(
            "PUT",
            f"/api/v1/shipments/{record.shipment_id}/route",
            body={"route_id": record.route_id},
        )
        assignment = await self._api.request(
            "POST",
            "/api/v1/assignments",
            body={
                "vehicle_id": record.vehicle_id,
                "driver_id": record.driver_id,
                "shipment_id": record.shipment_id,
            },
        )
        record.assignment_id = assignment["id"]
        await self._api.request(
            "PATCH",
            f"/api/v1/shipments/{record.shipment_id}/status",
            body={"status": "in_transit"},
        )
        return record

    async def _publish(self, record: JourneyRecord, journey: Journey) -> None:
        started = datetime.fromisoformat(record.started_at)
        namespace = uuid5(NAMESPACE_URL, f"fleetpulse-demo:{self.manifest.run_id}:{record.index}")
        for number, fix in enumerate(journey.fixes):
            recorded_at = started + timedelta(seconds=fix.offset_s)
            await self._publisher.publish(
                GpsEvent(
                    event_id=uuid5(namespace, str(number)),
                    vehicle_id=UUID(record.vehicle_id),
                    # Declared: the fixes predate the assignment (back-filled timeline).
                    shipment_id=UUID(record.shipment_id),
                    latitude=fix.latitude,
                    longitude=fix.longitude,
                    speed_kmph=fix.speed_kmph,
                    recorded_at=recorded_at,
                )
            )
            record.last_fix_at = recorded_at.isoformat()
            if journey.pace_s:
                await asyncio.sleep(journey.pace_s)

    async def _wait_until_processed(self, record: JourneyRecord, timeout_s: float = 120) -> None:
        deadline = self._clock() + timeout_s
        expected = datetime.fromisoformat(record.last_fix_at)
        while self._clock() < deadline:
            state = await self._api.request(
                "GET", f"/api/v1/vehicles/{record.vehicle_id}/intelligence"
            )
            last = state.get("last_recorded_at")
            if last is not None and datetime.fromisoformat(last) >= expected:
                return
            await asyncio.sleep(1.0)
        raise TimeoutError(
            f"the evaluation worker did not process vehicle {record.vehicle_id} in "
            f"{timeout_s:.0f}s; is it running?"
        )


# ---------------------------------------------------------------------------
# verify
# ---------------------------------------------------------------------------
@dataclass
class Verdict:
    scenario: str
    index: int
    ok: bool
    problems: list[str]
    skipped: bool = False


async def verify(
    api: ApiClient, manifest: Manifest, *, include_monitor: bool = False
) -> list[Verdict]:
    verdicts = []
    for record in manifest.journeys:
        expectation = record.expectation
        if expectation.get("needs_monitor") and not include_monitor:
            verdicts.append(Verdict(record.scenario, record.index, True, [], skipped=True))
            continue
        problems: list[str] = []
        shipment = await api.request("GET", f"/api/v1/shipments/{record.shipment_id}")
        if shipment["status"] != expectation["shipment_status"]:
            problems.append(f"shipment status {shipment['status']}")
        intelligence = await api.request(
            "GET", f"/api/v1/shipments/{record.shipment_id}/intelligence"
        )
        wanted = expectation.get("delay_status")
        if wanted is not None and intelligence["delay"]["status"] != wanted:
            problems.append(f"delay status {intelligence['delay']['status']} (wanted {wanted})")
        vehicle_events = await _event_types(
            api, f"/api/v1/vehicles/{record.vehicle_id}/intelligence/events"
        )
        shipment_events = await _event_types(
            api, f"/api/v1/shipments/{record.shipment_id}/intelligence/events"
        )
        for event in expectation["vehicle_events"]:
            if event not in vehicle_events:
                problems.append(f"missing {event}")
        for event in expectation["shipment_events"]:
            if event not in shipment_events:
                problems.append(f"missing {event}")
        alerts = await api.request(
            "GET",
            "/api/v1/alerts",
            query={"vehicle_id": record.vehicle_id, "page_size": 100},
        )
        open_types = {a["type"] for a in alerts["items"] if a["status"] != "resolved"}
        resolved_types = {a["type"] for a in alerts["items"] if a["status"] == "resolved"}
        for alert in expectation["alerts"]:
            if alert not in open_types:
                problems.append(f"no open {alert} alert")
        for alert in expectation["resolved_alerts"]:
            if alert not in resolved_types:
                problems.append(f"no resolved {alert} alert")
        verdicts.append(Verdict(record.scenario, record.index, not problems, problems))
    return verdicts


async def _event_types(api: ApiClient, path: str) -> set[str]:
    page = await api.request("GET", path, query={"page_size": 100})
    return {item["event_type"] for item in page["items"]}


# ---------------------------------------------------------------------------
# cleanup
# ---------------------------------------------------------------------------
async def cleanup(api: ApiClient, manifest: Manifest) -> list[str]:
    """Retire everything the manifest lists; returns the problems (empty = clean)."""
    problems: list[str] = []

    async def attempt(method: str, path: str, body: dict[str, Any] | None = None) -> None:
        try:
            await api.request(method, path, body=body)
        except ApiError as exc:
            # 404: already gone; 409: already in the target state.
            if exc.status not in (404, 409):
                problems.append(str(exc))

    for record in manifest.journeys:
        if record.shipment_id and not record.delivered:
            await attempt(
                "PATCH", f"/api/v1/shipments/{record.shipment_id}/status", {"status": "cancelled"}
            )
        if record.assignment_id:
            await attempt("POST", f"/api/v1/assignments/{record.assignment_id}/end")
        if record.route_id:
            await attempt("PATCH", f"/api/v1/routes/{record.route_id}", {"is_active": False})
        if record.vehicle_id:
            await attempt(
                "PATCH", f"/api/v1/vehicles/{record.vehicle_id}/status", {"status": "inactive"}
            )
        if record.driver_id:
            await attempt(
                "PATCH", f"/api/v1/drivers/{record.driver_id}/status", {"status": "inactive"}
            )
        if record.vehicle_id:
            # Alerts the run raised on its own vehicles (inactivity, prolonged
            # stop, deviation) stay open after retirement; resolve them, so a
            # cleaned run leaves no open demo alert. Needs alert:resolve.
            for status in ("open", "acknowledged"):
                try:
                    page = await api.request(
                        "GET",
                        "/api/v1/alerts",
                        query={"vehicle_id": record.vehicle_id, "status": status, "page_size": 100},
                    )
                except ApiError as exc:
                    problems.append(str(exc))
                    continue
                for alert in page["items"]:
                    await attempt(
                        "POST",
                        f"/api/v1/alerts/{alert['id']}/resolve",
                        {"note": "scenario simulator cleanup"},
                    )
    return problems
