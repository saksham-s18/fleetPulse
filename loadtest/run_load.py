"""FleetPulse HTTP load generator (no extra dependencies: asyncio + httpx2).

Drives a running API with a fixed number of concurrent virtual users for a
fixed duration per scenario and reports throughput, latency percentiles and
status codes as JSON. It is a measurement tool, not a pass/fail test.

Setup (unless ``--skip-setup``): logs in as an administrator, creates
``--vehicles`` vehicles (registration prefix ``LOAD-``) and one shipment,
and issues a device credential per vehicle. ``--cleanup-hint`` prints what to
delete afterwards; the harness never deletes data itself.

Credentials come from the environment, never from arguments:
``LOADTEST_ADMIN_EMAIL`` and ``LOADTEST_ADMIN_PASSWORD``.

Scenarios
  device_ingest   POST /api/v1/locations with X-Device-Token (device auth,
                  per-vehicle rate limit, duplicate guard, Kafka publish)
  vehicle_list    GET /api/v1/vehicles?page_size=20
  shipment_list   GET /api/v1/shipments?page_size=20
  nearby          GET /api/v1/locations/nearby (Redis GEO)
  history         GET /api/v1/vehicles/{id}/locations/history
  login           POST /api/v1/auth/login (password hashing)

Example
  LOADTEST_ADMIN_EMAIL=... LOADTEST_ADMIN_PASSWORD=... \\
    python loadtest/run_load.py --base-url http://127.0.0.1:8000 \\
    --scenarios vehicle_list,device_ingest --concurrency 20 --duration 30
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import random
import statistics
import sys
import time
import uuid
from collections import Counter
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

import httpx2 as httpx

SCENARIOS = ("device_ingest", "vehicle_list", "shipment_list", "nearby", "history", "login")


@dataclass
class Fleet:
    admin_token: str
    vehicles: list[str] = field(default_factory=list)
    device_tokens: dict[str, str] = field(default_factory=dict)
    shipment_id: str | None = None


@dataclass
class Result:
    scenario: str
    concurrency: int
    duration_s: float
    latencies_ms: list[float] = field(default_factory=list)
    statuses: Counter[str] = field(default_factory=Counter)
    started_at: float = 0.0
    ended_at: float = 0.0

    def summary(self) -> dict[str, Any]:
        ok = sum(n for s, n in self.statuses.items() if s.startswith("2"))
        total = sum(self.statuses.values())
        lat = sorted(self.latencies_ms)

        def pct(p: float) -> float | None:
            if not lat:
                return None
            return round(lat[min(len(lat) - 1, int(p / 100 * len(lat)))], 2)

        return {
            "scenario": self.scenario,
            "started_at": round(self.started_at, 1),
            "ended_at": round(self.ended_at, 1),
            "concurrency": self.concurrency,
            "duration_s": round(self.duration_s, 1),
            "requests": total,
            "rps": round(total / self.duration_s, 1) if self.duration_s else 0,
            "success_rps": round(ok / self.duration_s, 1) if self.duration_s else 0,
            "error_rate": round(1 - ok / total, 4) if total else None,
            "p50_ms": pct(50),
            "p95_ms": pct(95),
            "p99_ms": pct(99),
            "max_ms": round(lat[-1], 2) if lat else None,
            "mean_ms": round(statistics.fmean(lat), 2) if lat else None,
            "statuses": dict(sorted(self.statuses.items())),
        }


def _auth(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


async def login_only(client: httpx.AsyncClient, email: str, password: str) -> Fleet:
    login = await client.post("/api/v1/auth/login", json={"email": email, "password": password})
    login.raise_for_status()
    return Fleet(admin_token=login.json()["access_token"])


async def setup(client: httpx.AsyncClient, email: str, password: str, vehicles: int) -> Fleet:
    login = await client.post("/api/v1/auth/login", json={"email": email, "password": password})
    login.raise_for_status()
    fleet = Fleet(admin_token=login.json()["access_token"])
    headers = _auth(fleet.admin_token)
    run = uuid.uuid4().hex[:8]
    for index in range(vehicles):
        created = await client.post(
            "/api/v1/vehicles",
            headers=headers,
            json={
                "registration_number": f"LOAD-{run}-{index:04d}",
                "vehicle_type": "van",
                "status": "active",
            },
        )
        created.raise_for_status()
        vehicle_id = created.json()["id"]
        fleet.vehicles.append(vehicle_id)
        issued = await client.post(
            f"/api/v1/vehicles/{vehicle_id}/device-credentials",
            headers=headers,
            json={"label": "loadtest"},
        )
        issued.raise_for_status()
        fleet.device_tokens[vehicle_id] = issued.json()["token"]
    shipment = await client.post(
        "/api/v1/shipments",
        headers=headers,
        json={
            "reference": f"LOAD-{run}",
            "origin": {"name": "Berlin", "latitude": 52.52, "longitude": 13.405},
            "destination": {"name": "Munich", "latitude": 48.137, "longitude": 11.575},
        },
    )
    shipment.raise_for_status()
    fleet.shipment_id = shipment.json()["id"]
    return fleet


def _request(scenario: str, fleet: Fleet, email: str, password: str) -> dict[str, Any]:
    vehicle = random.choice(fleet.vehicles) if fleet.vehicles else None
    admin = _auth(fleet.admin_token)
    if scenario == "device_ingest":
        assert vehicle is not None
        return {
            "method": "POST",
            "url": "/api/v1/locations",
            "headers": {"X-Device-Token": fleet.device_tokens[vehicle]},
            "json": {
                "event_id": str(uuid.uuid4()),
                "vehicle_id": vehicle,
                "latitude": 52.52 + random.uniform(-0.05, 0.05),
                "longitude": 13.405 + random.uniform(-0.05, 0.05),
                "speed_kmph": round(random.uniform(0, 90), 1),
                "heading": round(random.uniform(0, 359), 1),
                "recorded_at": datetime.now(UTC).isoformat(),
            },
        }
    if scenario == "vehicle_list":
        return {
            "method": "GET",
            "url": "/api/v1/vehicles",
            "headers": admin,
            "params": {"page_size": 20},
        }
    if scenario == "shipment_list":
        return {
            "method": "GET",
            "url": "/api/v1/shipments",
            "headers": admin,
            "params": {"page_size": 20},
        }
    if scenario == "nearby":
        return {
            "method": "GET",
            "url": "/api/v1/locations/nearby",
            "headers": admin,
            "params": {
                "latitude": 52.52,
                "longitude": 13.405,
                "radius": 10,
                "unit": "km",
                "limit": 50,
            },
        }
    if scenario == "history":
        assert vehicle is not None
        return {
            "method": "GET",
            "url": f"/api/v1/vehicles/{vehicle}/locations/history",
            "headers": admin,
            "params": {"page_size": 50},
        }
    if scenario == "login":
        return {
            "method": "POST",
            "url": "/api/v1/auth/login",
            "json": {"email": email, "password": password},
        }
    raise ValueError(scenario)


async def run_scenario(
    client: httpx.AsyncClient,
    scenario: str,
    fleet: Fleet,
    *,
    concurrency: int,
    duration: float,
    email: str,
    password: str,
) -> Result:
    result = Result(scenario, concurrency, duration)
    deadline = time.perf_counter() + duration

    async def virtual_user() -> None:
        while time.perf_counter() < deadline:
            spec = _request(scenario, fleet, email, password)
            started = time.perf_counter()
            try:
                response = await client.request(**spec)
                status = str(response.status_code)
            except httpx.HTTPError as exc:
                status = f"error:{type(exc).__name__}"
            result.latencies_ms.append((time.perf_counter() - started) * 1000)
            result.statuses[status] += 1

    started = time.perf_counter()
    result.started_at = time.time()
    await asyncio.gather(*(virtual_user() for _ in range(concurrency)))
    result.duration_s = time.perf_counter() - started
    result.ended_at = time.time()
    return result


async def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--base-url", default="http://127.0.0.1:8000")
    parser.add_argument("--scenarios", default="vehicle_list,shipment_list,device_ingest")
    parser.add_argument("--concurrency", type=int, default=10)
    parser.add_argument("--duration", type=float, default=20.0)
    parser.add_argument("--vehicles", type=int, default=20)
    parser.add_argument("--timeout", type=float, default=30.0)
    parser.add_argument("--output", help="write the JSON report here as well")
    parser.add_argument(
        "--reuse-vehicles",
        metavar="REPORT",
        help="read scenarios only: take vehicle ids from an earlier --output report "
        "instead of creating vehicles (device_ingest needs fresh credentials)",
    )
    args = parser.parse_args(argv)

    email = os.environ.get("LOADTEST_ADMIN_EMAIL")
    password = os.environ.get("LOADTEST_ADMIN_PASSWORD")
    if not email or not password:
        print("LOADTEST_ADMIN_EMAIL and LOADTEST_ADMIN_PASSWORD are required", file=sys.stderr)
        return 2
    scenarios = [s.strip() for s in args.scenarios.split(",") if s.strip()]
    unknown = set(scenarios) - set(SCENARIOS)
    if unknown:
        print(f"unknown scenarios: {sorted(unknown)}", file=sys.stderr)
        return 2

    limits = httpx.Limits(
        max_connections=args.concurrency * 2, max_keepalive_connections=args.concurrency * 2
    )
    async with httpx.AsyncClient(
        base_url=args.base_url, timeout=args.timeout, limits=limits
    ) as client:
        if args.reuse_vehicles:
            if "device_ingest" in scenarios:
                print("--reuse-vehicles cannot be combined with device_ingest", file=sys.stderr)
                return 2
            fleet = await login_only(client, email, password)
            with open(args.reuse_vehicles, encoding="utf-8") as handle:
                fleet.vehicles = list(json.load(handle)["vehicles"])
        else:
            fleet = await setup(client, email, password, args.vehicles)
        results = []
        for scenario in scenarios:
            outcome = await run_scenario(
                client,
                scenario,
                fleet,
                concurrency=args.concurrency,
                duration=args.duration,
                email=email,
                password=password,
            )
            results.append(outcome.summary())
            print(json.dumps(results[-1]), flush=True)
    report = {"base_url": args.base_url, "vehicles": fleet.vehicles, "results": results}
    if args.output:
        with open(args.output, "w", encoding="utf-8") as handle:
            json.dump(report, handle, indent=2)
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
