"""Deploy FleetPulse from nothing, break it, lose its database and recover.

Runs the real image against its own PostgreSQL, Kafka and Redis (Docker Compose
project ``fleetpulse-rehearsal-<random>``) and removes that project afterwards.
Nothing else on the machine is touched. Needs Docker and about 2 GB of memory;
Python standard library only::

    python deploy/rehearsal/rehearse.py [--image fleetpulse:dev] [--keep]

Without ``--image`` the image is built from the working tree. The steps:

1. deployment order: backends, migration, API, workers; a second migration run
2. the main flow for two organizations, notification and invitation e-mail
3. a GPS worker killed while events arrive; Kafka, Redis and PostgreSQL down
4. Redis emptied, live positions rebuilt from PostgreSQL
5. backup, more events, database lost, restored into a new database, the gap
   filled from Kafka, no organization mixed up
6. graceful shutdown of every process

Exit code 0 means that every check passed. This proves the procedures on one
machine. It is not evidence of production capacity or availability.
"""

from __future__ import annotations

import argparse
import contextlib
import json
import os
import re
import secrets
import subprocess
import sys
import time
import urllib.error
import urllib.request
import uuid
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
WORKERS = (
    "gps-worker",
    "evaluation-worker",
    "alert-monitor",
    "replay-worker",
    "dlq-replay-worker",
    "notification-worker",
)
GROUPS = ("fleetpulse-gps-processors", "fleetpulse-evaluation")
PLACES = {
    "origin": {"name": "Berlin", "latitude": 52.52, "longitude": 13.405},
    "destination": {"name": "Potsdam", "latitude": 52.39, "longitude": 13.06},
}


class RehearsalError(Exception):
    pass


class Stack:
    """Docker Compose, restricted to this run's own project."""

    def __init__(self, image: str) -> None:
        self.project = f"fleetpulse-rehearsal-{secrets.token_hex(3)}"
        self.admin_password = secrets.token_urlsafe(24)
        self.environment = os.environ | {
            "REHEARSAL_PROJECT": self.project,
            "REHEARSAL_IMAGE": image,
            "REHEARSAL_DB_KEY": secrets.token_hex(24),
            "REHEARSAL_JWT_KEY": secrets.token_hex(32),
            "REHEARSAL_ADMIN_KEY": self.admin_password,
        }

    def compose(self, *args: str, check: bool = True, timeout: float = 240) -> str:
        done = subprocess.run(
            ["docker", "compose", "-f", str(HERE / "compose.yaml"), *args],
            env=self.environment,
            capture_output=True,
            text=True,
            encoding="utf-8",
            timeout=timeout,
            check=False,
        )
        if check and done.returncode != 0:
            raise RehearsalError(
                f"compose {' '.join(args)}: {(done.stderr or done.stdout)[-1500:]}"
            )
        return done.stdout.strip()

    def sql(self, query: str, database: str) -> str:
        return self.compose(
            "exec", "-T", "postgres", "psql", "-U", "fleetpulse", "-d", database, "-qtAc", query
        )

    def kafka(self, script: str, *args: str) -> str:
        return self.compose(
            "exec", "-T", "kafka", f"/opt/kafka/bin/{script}", "--bootstrap-server",
            "localhost:9092", *args,
        )  # fmt: skip

    def states(self) -> dict[str, dict[str, Any]]:
        lines = self.compose("ps", "-a", "--format", "json").splitlines()
        return {row["Service"]: row for row in map(json.loads, lines)}

    def worker_ready(self, service: str) -> bool:
        probe = (
            "import urllib.request as u;"
            "print(u.urlopen('http://127.0.0.1:9100/health/ready', timeout=3).status)"
        )
        return self.compose("exec", "-T", service, "python", "-c", probe, check=False) == "200"


class Api:
    def __init__(self, base: str) -> None:
        self.base = base

    def __call__(
        self,
        method: str,
        path: str,
        body: object = None,
        *,
        token: str | None = None,
        device: str | None = None,
        expect: int | None = None,
    ) -> tuple[int, Any]:
        request = urllib.request.Request(
            self.base + path,
            data=None if body is None else json.dumps(body).encode(),
            method=method,
            headers={"Content-Type": "application/json"}
            | ({"Authorization": f"Bearer {token}"} if token else {})
            | ({"X-Device-Token": device} if device else {}),
        )
        try:
            with urllib.request.urlopen(request, timeout=30) as response:
                status, raw = response.status, response.read()
        except urllib.error.HTTPError as exc:
            status, raw = exc.code, exc.read()
        except OSError:
            status, raw = 0, b""
        data = json.loads(raw) if raw else None
        if expect is not None and status != expect:
            raise RehearsalError(f"{method} {path}: {status} instead of {expect}: {data}")
        return status, data


def wait_for(what: str, condition: Callable[[], object], seconds: float = 90) -> float:
    started = time.monotonic()
    while time.monotonic() - started < seconds:
        with contextlib.suppress(OSError):
            if condition():
                return time.monotonic() - started
        time.sleep(0.5)
    raise RehearsalError(f"{what}: not within {seconds:.0f} s")


class Tenant:
    """One organization with a vehicle, a device and a shipment on the road."""

    def __init__(self, name: str, token: str) -> None:
        self.name, self.token = name, token
        self.vehicle = self.device = self.shipment = ""
        self.sent: list[str] = []
        #: Not acknowledged; a device keeps such an event and sends it again.
        self.refused: list[dict[str, object]] = []

    def set_up(self, api: Api) -> None:
        mark = uuid.uuid4().hex[:6].upper()
        _, vehicle = api(
            "POST",
            "/api/v1/vehicles",
            # The same number plate in every organization, on purpose.
            {"registration_number": "REHEARSE-1", "vehicle_type": "van", "status": "active"},
            token=self.token,
            expect=201,
        )
        self.vehicle = vehicle["id"]
        _, driver = api(
            "POST",
            "/api/v1/drivers",
            {"full_name": "Rehearsal Driver", "license_number": f"L-{mark}"},
            token=self.token,
            expect=201,
        )
        deadline = datetime.now(UTC) + timedelta(hours=8)
        _, shipment = api(
            "POST",
            "/api/v1/shipments",
            {"reference": f"R-{mark}", "latest_delivery_at": deadline.isoformat(), **PLACES},
            token=self.token,
            expect=201,
        )
        self.shipment = shipment["id"]
        api(
            "POST",
            "/api/v1/assignments",
            {
                "vehicle_id": self.vehicle,
                "driver_id": driver["id"],
                "shipment_id": self.shipment,
            },
            token=self.token,
            expect=201,
        )
        self.change_status(api, "in_transit")
        _, credential = api(
            "POST",
            f"/api/v1/vehicles/{self.vehicle}/device-credentials",
            {"label": "rehearsal"},
            token=self.token,
            expect=201,
        )
        self.device = credential["token"]

    def change_status(self, api: Api, status: str) -> None:
        path = f"/api/v1/shipments/{self.shipment}/status"
        api("PATCH", path, {"status": status}, token=self.token, expect=200)

    def event(self) -> dict[str, object]:
        step = len(self.sent) * 0.0001
        return {
            "event_id": str(uuid.uuid4()),
            "vehicle_id": self.vehicle,
            "latitude": 52.52 - step,
            "longitude": 13.405 - step,
            "speed_kmph": 40.0,
            "heading": 225.0,
            "recorded_at": datetime.now(UTC).isoformat(),
        }

    def drive(self, api: Api, count: int) -> None:
        for event in [*self.refused, *(self.event() for _ in range(count))]:
            api("POST", "/api/v1/locations", event, device=self.device, expect=202)
            self.sent.append(str(event["event_id"]))
        self.refused.clear()


class Rehearsal:
    def __init__(self, stack: Stack) -> None:
        self.stack = stack
        self.api = Api("")
        self.database = "fleetpulse"
        self.tenants: list[Tenant] = []
        self.results: list[tuple[str, str]] = []

    def passed(self, check: str, detail: str = "") -> None:
        self.results.append((check, detail))
        print(f"ok   {check}{f' ({detail})' if detail else ''}", flush=True)

    def require(self, condition: object, check: str, detail: str = "") -> None:
        if not condition:
            raise RehearsalError(f"{check}: {detail}")
        self.passed(check, detail)

    # -- helpers ---------------------------------------------------------------

    def login(self, email: str, password: str) -> str:
        body = {"email": email, "password": password}
        return str(self.api("POST", "/api/v1/auth/login", body, expect=200)[1]["access_token"])

    def start_applications(self) -> None:
        self.stack.compose("up", "-d", "api", *WORKERS)
        self.api.base = "http://" + self.stack.compose("port", "api", "8000").splitlines()[0]
        wait_for("API ready", lambda: self.api("GET", "/health/ready")[0] == 200)

    def workers_ready(self) -> None:
        for worker in WORKERS:
            wait_for(f"{worker} ready", lambda name=worker: self.stack.worker_ready(name))  # type: ignore[misc]

    def stored(self) -> dict[str, int]:
        """Rows per event id, to see lost and duplicated events."""
        query = "SELECT event_id || ' ' || count(*) FROM gps_telemetry GROUP BY event_id"
        rows = self.stack.sql(query, self.database).splitlines()
        return {event: int(count) for event, count in (row.split() for row in rows)}

    def wait_until_stored(self, check: str) -> None:
        sent = {event for tenant in self.tenants for event in tenant.sent}
        seconds = wait_for(check, lambda: sent <= self.stored().keys(), 120)
        stored = self.stored()
        self.require(
            stored.keys() == sent and set(stored.values()) == {1},
            check,
            f"{len(sent)} events, each stored once, after {seconds:.0f} s",
        )

    def drive(self, count: int) -> None:
        for tenant in self.tenants:
            tenant.drive(self.api, count)

    def position(self, tenant: Tenant) -> tuple[int, Any]:
        return self.api("GET", f"/api/v1/locations/{tenant.vehicle}", token=tenant.token)

    def isolated(self, check: str) -> None:
        """No organization sees, or owns, anything of the other."""
        first, second = self.tenants
        for own, other in ((first, second), (second, first)):
            status, position = self.position(own)
            if status != 200 or position["vehicle_id"] != own.vehicle:
                raise RehearsalError(f"{check}: {own.name} lost its own position: {status}")
            for path in (
                f"/api/v1/vehicles/{other.vehicle}",
                f"/api/v1/locations/{other.vehicle}",
                f"/api/v1/shipments/{other.shipment}",
            ):
                self.api("GET", path, token=own.token, expect=404)
        foreign = """
            SELECT (SELECT count(*) FROM notifications n JOIN organization_memberships m
                      ON m.user_id = n.user_id AND m.organization_id = n.organization_id
                     WHERE m.id IS NULL)
                 + (SELECT count(*) FROM alerts a JOIN vehicles v ON v.id = a.vehicle_id
                     WHERE v.organization_id <> a.organization_id)
                 + (SELECT count(*) FROM intelligence_events e JOIN vehicles v
                      ON v.id = e.vehicle_id
                     WHERE e.organization_id <> v.organization_id)"""
        self.require(self.stack.sql(foreign, self.database) == "0", check)

    # -- steps -----------------------------------------------------------------

    def deploy(self) -> None:
        self.stack.compose("up", "-d", "--wait", "postgres", "redis", "kafka")
        self.stack.compose("run", "--rm", "migrate")
        self.stack.compose("run", "--rm", "migrate")
        self.passed("migration from an empty database; a second run changes nothing")
        self.start_applications()
        self.workers_ready()
        self.passed("API and all workers ready", f"{len(WORKERS)} workers started together")

    def main_flow(self) -> None:
        admin = self.login("admin@rehearsal.example", self.stack.admin_password)
        self.tenants.append(Tenant("first", admin))
        owner = "owner@second.example"
        self.api(
            "POST",
            "/api/v1/platform/organizations",
            {"name": "Second Fleet", "owner_email": owner, "send_email": True},
            token=admin,
            expect=201,
        )
        mail = ["exec", "-T", "notification-worker", "sh", "-c", "cat /tmp/mail/*.eml"]
        wait_for("invitation e-mail", lambda: owner in self.stack.compose(*mail, check=False))
        code = re.search(r"\b([A-Za-z0-9_.-]{40,})\s*$", self.stack.compose(*mail), re.MULTILINE)
        if code is None:
            raise RehearsalError("the invitation e-mail contains no code")
        password = secrets.token_urlsafe(24)
        self.api(
            "POST",
            "/api/v1/invitations/register",
            {"token": code.group(1), "password": password},
            expect=201,
        )
        self.tenants.append(Tenant("second", self.login(owner, password)))
        self.passed("second organization joined with the code from the invitation e-mail")

        for tenant in self.tenants:
            tenant.set_up(self.api)
        self.drive(10)
        self.wait_until_stored("API to Kafka to PostgreSQL")
        for tenant in self.tenants:
            wait_for("live position", lambda t=tenant: self.position(t)[0] == 200)  # type: ignore[misc]
        second = self.tenants[1]
        second.change_status(self.api, "delivered")
        unread = "/api/v1/notifications/unread-count"
        wait_for("notification", lambda: self.unread(unread, second) >= 1)
        _, inbox = self.api("GET", "/api/v1/notifications", token=second.token, expect=200)
        types = {item["event_type"] for item in inbox["items"]}
        self.require("shipment.delivered" in types, "delivery produced a notification")
        self.isolated("organizations are separate")

    def unread(self, path: str, tenant: Tenant) -> int:
        return int(self.api("GET", path, token=tenant.token, expect=200)[1]["unread"])

    def kill_worker(self) -> None:
        self.drive(20)
        self.stack.compose("kill", "-s", "SIGKILL", "gps-worker", "evaluation-worker")
        self.drive(20)
        self.stack.compose("up", "-d", "gps-worker", "evaluation-worker")
        self.wait_until_stored("GPS worker killed while events arrived")

    def outage(self, service: str, during: Callable[[], None]) -> None:
        before = self.stack.states()
        self.stack.compose("stop", "-t", "5", service)
        during()
        self.api("GET", "/health/live", expect=200)
        self.stack.compose("up", "-d", "--wait", service)
        seconds = wait_for(
            f"{service} reported as back",
            lambda: self.api("GET", "/health/dependencies")[1]["status"] == "ok",
        )
        self.workers_ready()
        after = self.stack.states()
        unchanged = all(before[name]["ID"] == after[name]["ID"] for name in ("api", *WORKERS))
        running = all(after[name]["State"] == "running" for name in ("api", *WORKERS))
        self.require(
            unchanged and running,
            f"{service} outage: every process survived without a restart",
            f"seen as back after {seconds:.0f} s",
        )
        self.drive(5)
        self.wait_until_stored(f"events after the {service} outage")

    def report(self, name: str) -> str:
        return str(self.api("GET", "/health/dependencies", expect=200)[1]["checks"][name])

    def kafka_down(self) -> None:
        tenant = self.tenants[0]
        tenant.refused.append(event := tenant.event())
        status, _ = self.api("POST", "/api/v1/locations", event, device=tenant.device)
        self.require(status == 503, "Kafka down: ingestion refuses instead of losing events")
        wait_for("Kafka reported down", lambda: self.report("kafka") == "unavailable")
        self.api("GET", "/health/ready", expect=200)
        self.api("GET", "/api/v1/notifications", token=tenant.token, expect=200)

    def redis_down(self) -> None:
        self.drive(2)
        self.passed("Redis down: ingestion continues")
        status, _ = self.position(self.tenants[0])
        self.require(status == 503, "Redis down: live positions answer 503")
        wait_for("Redis reported down", lambda: self.report("redis") == "unavailable")

    def postgres_down(self) -> None:
        wait_for("not ready", lambda: self.api("GET", "/health/ready")[0] == 503)
        self.passed("PostgreSQL down: not ready, still alive")
        wait_for("PostgreSQL reported down", lambda: self.report("database") == "unavailable")

    def rebuild_projection(self) -> None:
        self.stack.compose("exec", "-T", "redis", "redis-cli", "FLUSHALL")
        self.require(
            all(self.position(tenant)[0] == 404 for tenant in self.tenants), "Redis emptied"
        )
        # Rebuilding is a duty of its own: not even an administrator has it.
        account = {"email": "replay@rehearsal.example", "password": secrets.token_urlsafe(24)}
        body = {**account, "roles": ["replay_operator"]}
        self.api("POST", "/api/v1/users", body, token=self.tenants[0].token, expect=201)
        operator = self.login(**account)
        path = "/api/v1/replay-jobs"
        _, job = self.api("POST", path, {"kind": "rebuild"}, token=operator, expect=202)
        done = f"{path}/{job['id']}"
        wait_for(
            "rebuild",
            lambda: self.api("GET", done, token=operator)[1]["status"] in ("completed", "failed"),
        )
        _, job = self.api("GET", done, token=operator, expect=200)
        self.require(job["status"] == "completed", "live positions rebuilt from PostgreSQL")
        self.isolated("rebuild mixed up no organization")

    def restore(self) -> None:
        self.stack.compose(
            "run", "--rm", "--user", "root", "pgtools", "/scripts/backup.sh", "/backups"
        )
        dump = self.stack.compose("run", "--rm", "pgtools", "-c", "ls /backups/*.dump")
        manifest = self.stack.compose(
            "run", "--rm", "pgtools", "-c", f"cat {dump.removesuffix('.dump')}.manifest"
        )
        taken = datetime.fromisoformat(manifest.splitlines()[0].split()[1])
        backed_up = len(self.stored())
        time.sleep(2)
        self.drive(15)
        self.wait_until_stored("events after the backup")
        total = len(self.stored())

        started = time.monotonic()
        self.stack.compose("stop", "-t", "60", "api", *WORKERS)
        # The loss: nothing uses the old database any more.
        self.stack.sql("ALTER DATABASE fleetpulse RENAME TO fleetpulse_lost", "postgres")
        self.stack.sql("CREATE DATABASE fleetpulse_restored TEMPLATE template0", "postgres")
        self.stack.compose(
            "run", "--rm", "-e", "PGDATABASE=fleetpulse_restored", "pgtools",
            "/scripts/restore.sh", "--hold-email", dump,
        )  # fmt: skip
        self.database = "fleetpulse_restored"
        self.stack.environment["REHEARSAL_DATABASE"] = self.database
        self.require(
            len(self.stored()) == backed_up < total,
            "restored to the moment of the backup",
            f"{backed_up} of {total} events",
        )
        self.stack.compose("run", "--rm", "migrate", "alembic", "check")
        self.passed("restored schema is at the current revision and matches the models")

        since = (taken - timedelta(minutes=1)).strftime("%Y-%m-%dT%H:%M:%S.000")
        for group in GROUPS:
            self.stack.kafka(
                "kafka-consumer-groups.sh", "--group", group, "--topic", "gps.events",
                "--reset-offsets", "--to-datetime", since, "--execute",
            )  # fmt: skip
        self.start_applications()
        self.wait_until_stored("Kafka filled the gap after the restore")
        self.workers_ready()
        self.passed("recovered", f"{time.monotonic() - started:.0f} s from the loss")
        self.drive(3)
        self.wait_until_stored("new events after the recovery")
        self.isolated("recovery mixed up no organization")

    def shut_down(self) -> None:
        started = time.monotonic()
        self.stack.compose("stop", "-t", "60", "api", *WORKERS)
        codes = {name: self.stack.states()[name]["ExitCode"] for name in ("api", *WORKERS)}
        self.require(
            set(codes.values()) == {0},
            "every process stopped cleanly on SIGTERM",
            f"{time.monotonic() - started:.0f} s; exit codes {sorted(set(codes.values()))}",
        )

    def run(self) -> None:
        self.deploy()
        self.main_flow()
        self.kill_worker()
        self.outage("kafka", self.kafka_down)
        self.outage("redis", self.redis_down)
        self.outage("postgres", self.postgres_down)
        self.rebuild_projection()
        self.restore()
        self.shut_down()


def build_image() -> str:
    tag = f"fleetpulse:rehearsal-{secrets.token_hex(3)}"
    subprocess.run(["docker", "build", "-q", "-t", tag, str(ROOT)], check=True, timeout=1200)
    return tag


def main() -> int:
    parser = argparse.ArgumentParser(description="Rehearse a FleetPulse deployment and recovery.")
    parser.add_argument("--image", help="use this image instead of building one")
    parser.add_argument("--keep", action="store_true", help="leave the stack for inspection")
    args = parser.parse_args()

    image = args.image or build_image()
    stack = Stack(image)
    print(f"project {stack.project}, image {image}", flush=True)
    rehearsal = Rehearsal(stack)
    started = time.monotonic()
    try:
        rehearsal.run()
    except (RehearsalError, subprocess.TimeoutExpired, KeyError) as exc:
        print(f"FAIL {type(exc).__name__}: {exc}", flush=True)
        print(stack.compose("logs", "--no-color", "--tail", "20", check=False))
        return 1
    finally:
        if args.keep:
            print(f"kept: remove it with 'docker compose -p {stack.project} down -v'")
        else:
            stack.compose("--profile", "tools", "down", "-v", "--remove-orphans", check=False)
            if not args.image:
                subprocess.run(["docker", "rmi", image], check=False, capture_output=True)
    print(f"{len(rehearsal.results)} checks passed in {time.monotonic() - started:.0f} s")
    return 0


if __name__ == "__main__":
    sys.exit(main())
