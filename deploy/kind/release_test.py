"""Install the previous release in Kubernetes, upgrade it, lose its data, recover.

Creates a Kind cluster of its own (``fleetpulse-release-<random>``, with its own
kubeconfig) and deletes it afterwards. No other cluster, container or volume is
touched. Needs Docker, kind, helm, kubectl, git and openssl, and about 4 GB of memory;
Python standard library only::

    python deploy/kind/release_test.py [--image TAG --web-image TAG] [--keep]

Without images it builds them from the working tree. The steps:

1. the previous release (``PREVIOUS``) with two organizations and vehicles on the road
2. upgrade to this chart: migration, control tower, Ingress; no data lost
3. everything through HTTPS as a browser and a device see it
4. a change of configuration under traffic, without a failed request
5. a scheduled backup; one that fails, and the alert about it
6. rollback to the previous release and a second upgrade
7. PostgreSQL and Redis lost with everything in them, recovered from the backup
8. a clean installation

Exit code 0 means that every check passed. This proves the procedures on one node.
It is not evidence of production capacity or availability.
"""

from __future__ import annotations

import argparse
import base64
import contextlib
import http.client
import io
import json
import os
import re
import secrets
import shutil
import socket
import ssl
import subprocess
import sys
import tarfile
import tempfile
import threading
import time
import urllib.error
import urllib.request
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from http.cookies import SimpleCookie
from pathlib import Path
from typing import Any

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
sys.path.insert(0, str(ROOT / "deploy" / "rehearsal"))

from rehearse import GROUPS, Api, RehearsalError, Tenant, wait_for  # noqa: E402

#: The release that installations upgrade from: M12. Change it with every release.
PREVIOUS = "771cc76c59bb88cfc3f0d3baad20b48d592d0998"
CHART = "deploy/helm/fleetpulse"
HOST = "fleetpulse.test"
APP, DEPS, MONITORING = "fleetpulse", "fleetpulse-deps", "monitoring"
VALUES = [HERE / "values-kind.yaml", HERE / "values-release.yaml"]
#: Pulled by the node unless this machine already has them.
PUBLIC_IMAGES = ("postgres:16-alpine", "redis:7.4.2-alpine", "apache/kafka:3.9.0")
PROMETHEUS_IMAGE = "prom/prometheus:v2.55.1"
ADMIN = "admin@release.example"


def run(*command: str, stdin: str | None = None, timeout: float = 300, check: bool = True) -> str:
    done = subprocess.run(
        command,
        input=stdin,
        capture_output=True,
        text=True,
        encoding="utf-8",
        timeout=timeout,
        check=False,
    )
    if check and done.returncode != 0:
        shown = " ".join(command[:8])
        raise RehearsalError(f"{shown}: {(done.stderr or done.stdout)[-1500:]}")
    return done.stdout.strip()


def free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return int(probe.getsockname()[1])


class Cluster:
    """One Kind cluster of this run, reached through its own kubeconfig only."""

    def __init__(self, workdir: Path) -> None:
        self.name = f"fleetpulse-release-{secrets.token_hex(3)}"
        self.workdir = workdir
        self.kubeconfig = str(workdir / "kubeconfig")
        self.http, self.https = free_port(), free_port()

    def create(self) -> None:
        config = self.workdir / "kind.json"
        ports = [
            {"containerPort": inside, "hostPort": outside, "listenAddress": "127.0.0.1"}
            for inside, outside in ((30080, self.http), (30443, self.https))
        ]
        config.write_text(
            json.dumps(
                {
                    "kind": "Cluster",
                    "apiVersion": "kind.x-k8s.io/v1alpha4",
                    "nodes": [{"role": "control-plane", "extraPortMappings": ports}],
                }
            ),
            encoding="utf-8",
        )
        run(
            os.environ.get("KIND", "kind"), "create", "cluster", "--name", self.name,
            "--config", str(config), "--kubeconfig", self.kubeconfig, "--wait", "180s",
            timeout=600,
        )  # fmt: skip

    def delete(self) -> None:
        run(
            os.environ.get("KIND", "kind"), "delete", "cluster", "--name", self.name,
            "--kubeconfig", self.kubeconfig, check=False,
        )  # fmt: skip

    def load(self, *images: str) -> None:
        """One platform per image: Kind cannot import what a manifest list leaves out."""
        archive = str(self.workdir / "images.tar")
        try:
            run("docker", "save", "--platform", "linux/amd64", "-o", archive, *images)
        except RehearsalError:  # Docker before 28
            run("docker", "save", "-o", archive, *images)
        run(
            os.environ.get("KIND", "kind"), "load", "image-archive", archive,
            "--name", self.name, timeout=600,
        )  # fmt: skip
        os.remove(archive)

    def kubectl(self, *args: str, **options: Any) -> str:
        tool = os.environ.get("KUBECTL", "kubectl")
        return run(tool, "--kubeconfig", self.kubeconfig, *args, **options)

    def helm(self, *args: str, **options: Any) -> str:
        tool = os.environ.get("HELM", "helm")
        return run(tool, "--kubeconfig", self.kubeconfig, "-n", APP, *args, **options)

    def get(self, namespace: str, *args: str) -> Any:
        return json.loads(self.kubectl("-n", namespace, "get", *args, "-o", "json"))

    def apply(self, document: str | dict[str, object]) -> None:
        text = document if isinstance(document, str) else json.dumps(document)
        self.kubectl("apply", "-f", "-", stdin=text)

    def secret(self, namespace: str, name: str, values: dict[str, str], kind: str = "") -> None:
        encoded = {key: base64.b64encode(value.encode()).decode() for key, value in values.items()}
        self.apply(
            {
                "apiVersion": "v1",
                "kind": "Secret",
                "metadata": {"name": name, "namespace": namespace},
                "type": kind or "Opaque",
                "data": encoded,
            }
        )

    def ready(self, namespace: str, *deployments: str) -> None:
        for name in deployments:
            self.kubectl(
                "-n", namespace, "rollout", "status", f"deploy/{name}", "--timeout=300s",
                timeout=330,
            )  # fmt: skip

    def sql(self, query: str, database: str = "fleetpulse") -> str:
        return self.kubectl(
            "-n", DEPS, "exec", "-i", "deploy/postgres", "--",
            "psql", "-U", "fleetpulse", "-d", database, "-qtA", "-v", "ON_ERROR_STOP=1",
            stdin=query,
        )  # fmt: skip

    @contextlib.contextmanager
    def forward(self, namespace: str, target: str, port: int) -> Iterator[str]:
        """A port-forward to one pod; it ends when that pod is replaced."""
        local = free_port()
        process = subprocess.Popen(
            [
                os.environ.get("KUBECTL", "kubectl"), "--kubeconfig", self.kubeconfig,
                "-n", namespace, "port-forward", target, f"{local}:{port}",
            ],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )  # fmt: skip

        def listening() -> bool:
            with socket.create_connection(("127.0.0.1", local), 1):
                return True

        try:
            wait_for(f"port-forward to {target}", listening, 30)
            yield f"http://127.0.0.1:{local}"
        finally:
            process.terminate()
            process.wait(10)


class Site:
    """https://fleetpulse.test, without DNS: the name is checked, the address is local."""

    def __init__(self, cluster: Cluster, certificate: Path) -> None:
        context = ssl.create_default_context(cafile=str(certificate))
        https = cluster.https

        class Connection(http.client.HTTPSConnection):
            def connect(self) -> None:
                plain = socket.create_connection(("127.0.0.1", https), 30)
                self.sock = context.wrap_socket(plain, server_hostname=self.host)

        class Handler(urllib.request.HTTPSHandler):
            def https_open(self, request: urllib.request.Request) -> http.client.HTTPResponse:
                if request.host == HOST:
                    return self.do_open(Connection, request)  # type: ignore[arg-type]
                return super().https_open(request)

        # Api of the rehearsal uses urllib's default opener.
        urllib.request.install_opener(urllib.request.build_opener(Handler))

    @staticmethod
    def request(
        method: str, path: str, body: object = None, **headers: str
    ) -> tuple[int, dict[str, str], str]:
        request = urllib.request.Request(
            f"https://{HOST}{path}",
            data=None if body is None else json.dumps(body).encode(),
            method=method,
            headers={"Content-Type": "application/json"}
            | {name.replace("_", "-"): value for name, value in headers.items()},
        )
        try:
            with urllib.request.urlopen(request, timeout=30) as answer:
                status, received = answer.status, answer.headers
                text = answer.read().decode()
        except urllib.error.HTTPError as exc:
            status, received, text = exc.code, exc.headers, exc.read().decode()
        return status, {name.lower(): value for name, value in received.items()}, text


class ReleaseTest:
    def __init__(self, cluster: Cluster, images: dict[str, str], previous_chart: Path) -> None:
        self.cluster, self.images, self.previous_chart = cluster, images, previous_chart
        self.api = Api(f"https://{HOST}")
        self.tenants: list[Tenant] = []
        self.database = "fleetpulse"  # until it is lost
        self.keys = {
            name: secrets.token_hex(24)
            for name in ("postgres", "redis", "jwt", "metrics", "admin", "backup")
        }
        self.results: list[tuple[str, str]] = []
        self.started = time.monotonic()

    def require(self, condition: object, check: str, detail: str = "") -> None:
        if not condition:
            raise RehearsalError(f"{check}: {detail}")
        self.results.append((check, detail))
        elapsed = time.monotonic() - self.started
        print(f"ok   [{elapsed:4.0f}s] {check}{f' ({detail})' if detail else ''}", flush=True)

    # -- helpers ---------------------------------------------------------------

    def login(self, email: str, password: str) -> str:
        body = {"email": email, "password": password}
        return str(self.api("POST", "/api/v1/auth/login", body, expect=200)[1]["access_token"])

    def sign_in_again(self) -> None:
        """Access tokens last 15 minutes. The sign-in limit may still be in force."""
        accounts = (
            {"email": ADMIN, "password": self.keys["admin"]},
            self.second_account,
        )
        for tenant, account in zip(self.tenants, accounts, strict=True):
            answers: list[Any] = []

            def signed_in(account: dict[str, str] = account, answers: list[Any] = answers) -> bool:
                status, answer = self.api("POST", "/api/v1/auth/login", account)
                answers.append(answer)
                return status == 200

            wait_for("sign-in", signed_in, 90)
            tenant.token = str(answers[-1]["access_token"])

    def stored(self) -> dict[str, int]:
        rows = self.cluster.sql(
            "SELECT event_id || ' ' || count(*) FROM gps_telemetry GROUP BY event_id",
            self.database,
        ).splitlines()
        return {event: int(count) for event, count in (row.split() for row in rows)}

    def all_stored(self, check: str) -> None:
        sent = {event for tenant in self.tenants for event in tenant.sent}
        wait_for(check, lambda: sent <= self.stored().keys(), 120)
        stored = self.stored()
        self.require(
            stored.keys() == sent and set(stored.values()) == {1},
            check,
            f"{len(sent)} events, each stored once",
        )

    def drive(self, count: int) -> None:
        for tenant in self.tenants:
            tenant.drive(self.api, count)

    def isolated(self, check: str) -> None:
        first, second = self.tenants
        for own, other in ((first, second), (second, first)):
            self.api("GET", f"/api/v1/vehicles/{own.vehicle}", token=own.token, expect=200)
            for path in (
                f"/api/v1/vehicles/{other.vehicle}",
                f"/api/v1/locations/{other.vehicle}",
                f"/api/v1/shipments/{other.shipment}",
                f"/api/v1/analytics/vehicles/{other.vehicle}",
            ):
                self.api("GET", path, token=own.token, expect=404)
        self.require(True, check)

    def upgrade(self, chart: Path, *extra: str, image: str = "app") -> None:
        repository, tag = self.images[image].rsplit(":", 1)
        web_repository, web_tag = self.images["web"].rsplit(":", 1)
        files = [part for path in VALUES for part in ("-f", str(path))]
        self.cluster.helm(
            "upgrade", "--install", APP, str(chart), *files,
            "--set", f"image.repository={repository},image.tag={tag}",
            "--set", f"web.image.repository={web_repository},web.image.tag={web_tag}",
            *extra, "--wait", "--timeout", "8m", timeout=600,
        )  # fmt: skip

    def restarts(self) -> int:
        pods = self.cluster.get(APP, "pods")["items"]
        states = [state for pod in pods for state in pod["status"].get("containerStatuses", [])]
        return sum(int(state["restartCount"]) for state in states)

    def revision(self) -> str:
        return self.cluster.sql("SELECT version_num FROM alembic_version", self.database)

    @contextlib.contextmanager
    def through_port_forward(self) -> Iterator[None]:
        """The release before the control tower has no Ingress."""
        with self.cluster.forward(APP, "svc/fleetpulse-api", 8000) as base:
            self.api.base = base
            try:
                yield
            finally:
                self.api.base = f"https://{HOST}"

    def app_secret(self, database: str = "fleetpulse") -> None:
        self.cluster.secret(
            APP,
            "fleetpulse-secrets",
            {
                "DATABASE_URL": f"postgresql+asyncpg://fleetpulse:{self.keys['postgres']}"
                f"@postgres.{DEPS}.svc.cluster.local:5432/{database}",
                "REDIS_URL": f"redis://:{self.keys['redis']}@redis.{DEPS}.svc.cluster.local:6379/0",
                "AUTH_JWT_SECRET": self.keys["jwt"],
                "METRICS_AUTH_TOKEN": self.keys["metrics"],
                "AUTH_BOOTSTRAP_ADMIN_EMAIL": ADMIN,
                "AUTH_BOOTSTRAP_ADMIN_PASSWORD": self.keys["admin"],
            },
        )

    def backup_secret(self, password: str) -> None:
        self.cluster.secret(
            APP,
            "fleetpulse-backup",
            {
                "PGHOST": f"postgres.{DEPS}.svc.cluster.local",
                "PGDATABASE": self.database,
                "PGUSER": "fleetpulse_backup",
                "PGPASSWORD": password,
            },
        )

    def backup_role(self) -> None:
        self.cluster.sql(
            f"CREATE ROLE fleetpulse_backup LOGIN PASSWORD '{self.keys['backup']}';"
            "GRANT pg_read_all_data TO fleetpulse_backup;"
        )

    # -- steps -----------------------------------------------------------------

    def prepare(self, certificate: Path, key: Path) -> None:
        cluster = self.cluster
        for namespace in (DEPS, APP, MONITORING):
            cluster.apply(
                {
                    "apiVersion": "v1",
                    "kind": "Namespace",
                    "metadata": {
                        "name": namespace,
                        # Kubernetes itself then refuses every pod with a privilege.
                        "labels": {"pod-security.kubernetes.io/enforce": "restricted"}
                        if namespace == APP
                        else {},
                    },
                }
            )
        cluster.secret(DEPS, "postgres-credentials", {"password": self.keys["postgres"]})
        cluster.secret(DEPS, "redis-credentials", {"password": self.keys["redis"]})
        self.app_secret()
        self.backup_secret(self.keys["backup"])
        cluster.secret(
            APP,
            "fleetpulse-tls",
            {
                "tls.crt": certificate.read_text(encoding="utf-8"),
                "tls.key": key.read_text(encoding="utf-8"),
            },
            "kubernetes.io/tls",
        )
        cluster.kubectl("apply", "-f", str(ROOT / "deploy" / "backup" / "claim.yaml"))
        cluster.kubectl("apply", "-f", str(HERE / "dependencies.yaml"))
        cluster.kubectl("apply", "-f", str(HERE / "ingress.yaml"))
        cluster.secret(MONITORING, "fleetpulse-metrics-token", {"token": self.keys["metrics"]})
        prometheus = ROOT / "deploy" / "prometheus"
        files = {
            "prometheus.yml": prometheus / "scrape-config.yaml",
            "kubernetes-rules.yml": prometheus / "kubernetes-rules.yml",
            "rules.yml": ROOT / "ops" / "prometheus" / "rules.yml",
        }
        cluster.apply(
            {
                "apiVersion": "v1",
                "kind": "ConfigMap",
                "metadata": {"name": "prometheus-config", "namespace": MONITORING},
                "data": {name: path.read_text(encoding="utf-8") for name, path in files.items()},
            }
        )
        cluster.kubectl("apply", "-f", str(HERE / "monitoring.yaml"))
        cluster.ready(DEPS, "postgres", "redis", "kafka")
        cluster.ready("ingress", "traefik")
        self.backup_role()

    def install_previous(self) -> None:
        self.upgrade(self.previous_chart, image="previous")
        with self.through_port_forward():
            admin = self.login(ADMIN, self.keys["admin"])
            self.tenants.append(Tenant("first", admin))
            owner = "owner@second.example"
            _, created = self.api(
                "POST",
                "/api/v1/platform/organizations",
                {"name": "Second Fleet", "owner_email": owner},
                token=admin,
                expect=201,
            )
            password = secrets.token_urlsafe(24)
            token = created["owner_invitation"]["token"]
            self.api(
                "POST",
                "/api/v1/invitations/register",
                {"token": token, "password": password},
                expect=201,
            )
            self.second_account = {"email": owner, "password": password}
            self.tenants.append(Tenant("second", self.login(owner, password)))
            for tenant in self.tenants:
                tenant.set_up(self.api)
            self.drive(10)
            self.all_stored("previous release: positions of two organizations")
        self.previous_revision = self.revision()

    def upgrade_release(self) -> None:
        started = time.monotonic()
        self.upgrade(ROOT / CHART)
        took = time.monotonic() - started
        wait_for("Ingress", lambda: self.api("GET", "/api/v1/auth/me")[0] == 401)
        self.require(True, "upgraded from the previous release", f"{took:.0f} s")
        self.require(self.restarts() == 0, "no container restarted")
        heads = self.cluster.kubectl("-n", APP, "exec", "deploy/fleetpulse-api", "--",
                                     "alembic", "current")  # fmt: skip
        self.require(
            "(head)" in heads, "schema at head", f"{self.previous_revision} to {self.revision()}"
        )
        # Sessions of the previous release go on, through the new address.
        self.drive(5)
        self.all_stored("events before and after the upgrade")
        self.isolated("organizations are separate after the upgrade")

    def from_outside(self) -> None:
        status, headers, page = Site.request("GET", "/shipments")
        self.require(status == 200 and 'id="root"' in page, "HTTPS: control tower")
        policy = headers.get("content-security-policy", "")
        self.require(
            headers.get("strict-transport-security", "").startswith("max-age=31536000")
            and "script-src 'self'" in policy
            and "frame-ancestors 'none'" in policy
            and headers.get("x-content-type-options") == "nosniff",
            "security headers",
        )
        for path in ("/metrics", "/health/ready", "/health/dependencies", "/docs", "/openapi.json"):
            _, _, answer = Site.request("GET", path)
            if 'id="root"' not in answer:
                raise RehearsalError(f"{path} reaches the API from outside")
        self.require(True, "metrics, health and API documentation are not public")

        plain = http.client.HTTPConnection("127.0.0.1", self.cluster.http, timeout=10)
        plain.request("GET", "/api/v1/auth/me", headers={"Host": HOST})
        redirect = plain.getresponse()
        self.require(
            redirect.status in (301, 308)
            and str(redirect.getheader("Location")).startswith(f"https://{HOST}/"),
            "HTTP is redirected to HTTPS",
        )

        client = {"X_FleetPulse_Client": "release-test"}
        session = "/api/v1/auth/session"
        status, headers, body = Site.request("POST", session, self.second_account, **client)
        cookie = headers.get("set-cookie", "")
        self.require(
            status == 200
            and all(flag in cookie for flag in ("Secure", "HttpOnly", "SameSite=strict"))
            and "refresh_token" not in body,
            "sign-in sets a Secure, HttpOnly, SameSite=Strict cookie only",
        )
        jar = SimpleCookie(cookie)
        (name, value), *_ = jar.items()
        sent = {"Cookie": f"{name}={value.value}"}
        status, headers, _ = Site.request("POST", f"{session}/refresh", **client, **sent)
        self.require(status == 200 and name in headers.get("set-cookie", ""), "session renewed")
        status, _, _ = Site.request("POST", f"{session}/refresh", **sent)
        self.require(status in (400, 403), "a request another site could forge is refused")

        # Were a client's own X-Forwarded-For believed, each guess would be a new client.
        wrong = {"email": "nobody@release.example", "password": "wrong-password-0"}
        codes = [
            Site.request("POST", session, wrong, X_Forwarded_For=f"203.0.113.{n}", **client)[0]
            for n in range(8)
        ]
        self.require(
            codes[0] == 401 and codes[-1] == 429,
            "a forged X-Forwarded-For does not get around the sign-in limit",
        )
        audit = self.cluster.kubectl("-n", APP, "logs", "deploy/fleetpulse-api", "--tail=2000")
        self.require("203.0.113." not in audit, "forged addresses do not reach the logs")

        correlation = f"release-{secrets.token_hex(4)}"
        _, headers, _ = Site.request("GET", "/api/v1/auth/me", X_Correlation_ID=correlation)
        self.require(
            headers.get("x-correlation-id") == correlation, "correlation id returned to the browser"
        )

    def workflows(self) -> None:
        first, second = self.tenants
        for tenant in self.tenants:
            wait_for(
                "live position",
                lambda t=tenant: (
                    self.api("GET", f"/api/v1/locations/{t.vehicle}", token=t.token)[0]  # type: ignore[misc]
                    == 200
                ),
            )
        _, fleet = self.api("GET", "/api/v1/locations", token=first.token, expect=200)
        seen = json.dumps(fleet)
        self.require(
            first.vehicle in seen and second.vehicle not in seen, "fleet map: own vehicles only"
        )
        second.change_status(self.api, "delivered")
        inbox = "/api/v1/notifications"
        wait_for(
            "notification",
            lambda: "shipment.delivered" in json.dumps(self.api("GET", inbox, token=second.token)),
        )
        _, foreign = self.api("GET", inbox, token=first.token, expect=200)
        self.require(second.shipment not in json.dumps(foreign), "shipment delivered and notified")
        today = datetime.now(UTC).date()
        period = f"from={today - timedelta(days=6)}&to={today}"
        _, figures = self.api(
            "GET", f"/api/v1/analytics/overview?{period}", token=second.token, expect=200
        )
        self.require(
            {k: n for k, n in figures["shipments"]["by_status"].items() if n} == {"delivered": 1}
            and figures["fleet"]["total"] == 1,
            "analytics count what this organization has",
            json.dumps(figures["shipments"]["by_status"]),
        )
        status, headers, _ = Site.request(
            "GET",
            f"/api/v1/analytics/exports/shipment_delivery?{period}",
            Authorization=f"Bearer {second.token}",
        )
        self.require(
            status == 200 and "text/csv" in headers.get("content-type", ""), "report as CSV"
        )
        self.isolated("organizations are separate")

    def change_under_traffic(self) -> None:
        codes: list[int] = []
        stop = threading.Event()

        def ask(path: str) -> None:
            while not stop.is_set():
                try:
                    codes.append(Site.request("GET", path)[0])
                except OSError:
                    codes.append(0)
                time.sleep(0.05)

        clients = [
            threading.Thread(target=ask, args=(path,)) for path in ("/", "/api/v1/auth/me") * 2
        ]
        for client in clients:
            client.start()
        try:
            change = "config.LOG_LEVEL=DEBUG,web.liveRefreshSeconds=20"
            self.upgrade(ROOT / CHART, "--set", change)
        finally:
            time.sleep(2)
            stop.set()
            for client in clients:
                client.join()
        failed = [code for code in codes if code not in (200, 401)]
        self.require(
            not failed and len(codes) > 100,
            "rolling update without a failed request",
            f"{len(codes)} requests, failed: {failed[:5]}",
        )
        _, _, config = Site.request("GET", "/config.json")
        self.require(json.loads(config)["liveRefreshSeconds"] == 20, "new configuration served")

    def run_backup(self, name: str) -> bool:
        """Start the CronJob's job now; whether it succeeded."""
        self.cluster.kubectl(
            "-n", APP, "create", "job", name, "--from=cronjob/fleetpulse-backup"
        )  # fmt: skip
        return self.job_succeeded(name)

    def job_succeeded(self, name: str) -> bool:
        """Wait until the job has ended."""
        outcome: list[bool] = []

        def ended() -> bool:
            conditions = (
                self.cluster.get(APP, f"job/{name}").get("status", {}).get("conditions", [])
            )
            kinds = {item["type"] for item in conditions if item["status"] == "True"}
            if kinds & {"Complete", "Failed"}:
                outcome.append("Complete" in kinds)
            return bool(outcome)

        wait_for(f"job {name}", ended, 180)
        return outcome[0]

    def prometheus(self, path: str) -> Any:
        with (
            self.cluster.forward(MONITORING, "deploy/prometheus", 9090) as base,
            urllib.request.urlopen(f"{base}/api/v1/{path}", timeout=10) as answer,
        ):
            return json.loads(answer.read())["data"]

    def alert(self, name: str) -> str:
        """inactive, pending or firing, according to Prometheus."""
        groups = self.prometheus("rules?type=alert")["groups"]
        states = {rule["name"]: rule["state"] for group in groups for rule in group["rules"]}
        return str(states[name])

    def targets(self) -> dict[str, set[str]]:
        active = self.prometheus("targets?state=active")["activeTargets"]
        jobs: dict[str, set[str]] = {}
        for target in active:
            jobs.setdefault(target["labels"]["job"], set()).add(target["health"])
        return jobs

    def backups(self) -> None:
        self.sign_in_again()
        self.cluster.ready(MONITORING, "prometheus", "kube-state-metrics")
        expected = {"fleetpulse-api", "fleetpulse-workers", "kube-state-metrics"}
        wait_for(
            "Prometheus targets",
            lambda: (
                self.targets().keys() >= expected
                and all(health == {"up"} for health in self.targets().values())
            ),
            120,
        )
        self.require(True, "Prometheus reads the API, every worker and Kubernetes")

        self.require(self.run_backup("fleetpulse-backup-first"), "backup made and verified")
        log = self.cluster.kubectl("-n", APP, "logs", "job/fleetpulse-backup-first")
        self.require("can be restored" in log, "backup restored inside the job")
        self.require(self.alert("FleetPulseBackupFailed") == "inactive", "no alert after a success")

        self.backup_secret("not-the-password")
        failed = not self.run_backup("fleetpulse-backup-broken")
        self.backup_secret(self.keys["backup"])
        self.require(failed, "a backup that cannot connect fails its job")
        wait_for("alert", lambda: self.alert("FleetPulseBackupFailed") == "firing", 120)
        self.require(True, "FleetPulseBackupFailed fires")
        self.require(self.run_backup("fleetpulse-backup-again"), "next backup succeeds")
        wait_for("alert ends", lambda: self.alert("FleetPulseBackupFailed") == "inactive", 120)
        self.require(True, "the alert ends with the next good backup")

    def roll_back(self) -> None:
        self.cluster.helm("rollback", APP, "1", "--wait", "--timeout", "8m", timeout=600)
        image = self.cluster.get(APP, "deploy/fleetpulse-api")["spec"]["template"]["spec"]
        self.require(
            image["containers"][0]["image"] == self.images["previous"], "rolled back", "revision 1"
        )
        with self.through_port_forward():
            self.drive(5)
            self.all_stored("the previous release works on the newer schema")
            self.isolated("organizations are separate after the rollback")
        self.require(
            self.cluster.get(APP, "pvc/fleetpulse-backup")["status"]["phase"] == "Bound",
            "backups survive the rollback",
        )
        self.upgrade(ROOT / CHART)
        wait_for("Ingress", lambda: self.api("GET", "/api/v1/auth/me")[0] == 401)
        self.drive(2)
        self.all_stored("upgraded again after the rollback")

    def pause_applications(self) -> None:
        self.cluster.kubectl("-n", APP, "scale", "--replicas=0", "deploy", "--all")
        wait_for(
            "applications stopped",
            lambda: (
                not [
                    pod
                    for pod in self.cluster.get(APP, "pods")["items"]
                    if pod["status"]["phase"] == "Running"
                ]
            ),
        )

    def lose_everything(self) -> None:
        """PostgreSQL and Redis keep their data in the pod here: deleting it is the loss."""
        self.sign_in_again()
        self.require(self.run_backup("fleetpulse-backup-before"), "backup before the loss")
        backed_up = len(self.stored())
        time.sleep(1)
        self.drive(10)
        self.all_stored("events after the backup")
        total = len(self.stored())

        lost = time.monotonic()
        self.cluster.kubectl("-n", DEPS, "delete", "pod", "-l", "app in (postgres,redis)")
        self.pause_applications()
        self.cluster.ready(DEPS, "postgres", "redis")
        empty = self.cluster.sql("SELECT count(*) FROM pg_tables WHERE schemaname = 'public'")
        self.require(empty == "0", "PostgreSQL and Redis lost with all their data")
        self.backup_role()

        # The procedure of docs/backup-recovery.md, with its manifest.
        self.cluster.sql("CREATE DATABASE fleetpulse_restored TEMPLATE template0", "postgres")
        self.cluster.secret(
            APP,
            "fleetpulse-restore",
            {
                "PGHOST": f"postgres.{DEPS}.svc.cluster.local",
                "PGUSER": "fleetpulse",
                "PGPASSWORD": self.keys["postgres"],
            },
        )
        self.cluster.kubectl("apply", "-f", str(ROOT / "deploy" / "backup" / "restore-job.yaml"))
        succeeded = self.job_succeeded("fleetpulse-restore")
        log = self.cluster.kubectl("-n", APP, "logs", "job/fleetpulse-restore")
        self.database = "fleetpulse_restored"
        restored = len(self.stored())
        self.require(
            succeeded and "restored and verified" in log and restored == backed_up < total,
            "restored from the backup volume",
            f"{restored} of {total} events",
        )
        taken = datetime.fromisoformat(re.findall(r"^created_at (\S+)", log, re.MULTILINE)[0])
        since = (taken - timedelta(minutes=1)).strftime("%Y-%m-%dT%H:%M:%S.000")
        for group in GROUPS:
            self.cluster.kubectl(
                "-n", DEPS, "exec", "deploy/kafka", "--",
                "/opt/kafka/bin/kafka-consumer-groups.sh", "--bootstrap-server", "localhost:9092",
                "--group", group, "--topic", "gps.events",
                "--reset-offsets", "--to-datetime", since, "--execute",
            )  # fmt: skip
        self.app_secret(self.database)
        self.backup_secret(self.keys["backup"])
        self.upgrade(ROOT / CHART)  # also brings back the replicas
        wait_for("API", lambda: self.api("GET", "/api/v1/auth/me")[0] == 401)
        took = time.monotonic() - lost
        self.all_stored("Kafka filled the gap since the backup")
        self.require(True, "recovered", f"{took:.0f} s from the loss to serving, no position lost")

        operator = {"email": "replay@release.example", "password": secrets.token_urlsafe(24)}
        first = self.tenants[0]
        body = {**operator, "roles": ["replay_operator"]}
        self.api("POST", "/api/v1/users", body, token=first.token, expect=201)
        token = self.login(**operator)
        _, job = self.api(
            "POST", "/api/v1/replay-jobs", {"kind": "rebuild"}, token=token, expect=202
        )
        path = f"/api/v1/replay-jobs/{job['id']}"
        wait_for("rebuild", lambda: self.api("GET", path, token=token)[1]["status"] == "completed")
        for tenant in self.tenants:
            self.api("GET", f"/api/v1/locations/{tenant.vehicle}", token=tenant.token, expect=200)
        self.isolated("live positions rebuilt; recovery mixed up no organization")
        self.require(
            self.run_backup("fleetpulse-backup-after"), "backups follow to the new database"
        )
        log = self.cluster.kubectl("-n", APP, "logs", "job/fleetpulse-backup-after")
        self.require("/fleetpulse_restored-" in log, "and save that one")

    def clean_installation(self) -> None:
        self.cluster.helm("uninstall", APP, "--wait", timeout=300)
        self.require(
            self.cluster.get(APP, "pvc/fleetpulse-backup")["status"]["phase"] == "Bound",
            "backups survive the removal of the release",
        )
        self.cluster.sql("CREATE DATABASE fleetpulse_new TEMPLATE template0", "postgres")
        self.app_secret("fleetpulse_new")
        started = time.monotonic()
        self.upgrade(ROOT / CHART)
        took = time.monotonic() - started
        wait_for("Ingress", lambda: self.api("GET", "/api/v1/auth/me")[0] == 401)
        token = self.login(ADMIN, self.keys["admin"])
        _, vehicles = self.api("GET", "/api/v1/vehicles", token=token, expect=200)
        self.require(
            self.tenants[0].vehicle not in json.dumps(vehicles) and self.restarts() == 0,
            "clean installation",
            f"{took:.0f} s",
        )

    def run(self, certificate: Path, key: Path) -> None:
        self.prepare(certificate, key)
        self.install_previous()
        self.upgrade_release()
        self.from_outside()
        self.workflows()
        self.change_under_traffic()
        self.backups()
        self.roll_back()
        self.lose_everything()
        self.clean_installation()


def previous_release(workdir: Path) -> Path:
    """The tree of the previous release, from Git; the working tree is not touched."""
    tree = workdir / "previous"
    archive = subprocess.run(
        ["git", "-C", str(ROOT), "archive", "--format=tar", PREVIOUS],
        capture_output=True,
        check=True,
        timeout=60,
    )
    with tarfile.open(fileobj=io.BytesIO(archive.stdout)) as tar:
        tar.extractall(tree, filter="data")
    return tree


def build(tag: str, context: Path) -> None:
    run(
        "docker", "build", "--provenance=false", "--sbom=false", "-t", tag, str(context),
        timeout=1200,
    )  # fmt: skip


def certificate_for(workdir: Path) -> tuple[Path, Path]:
    certificate, key = workdir / "tls.crt", workdir / "tls.key"
    run(
        "openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2",
        "-keyout", str(key), "-out", str(certificate),
        "-subj", f"//CN={HOST}" if os.name == "nt" and os.environ.get("MSYSTEM") else f"/CN={HOST}",
        "-addext", f"subjectAltName=DNS:{HOST}",
    )  # fmt: skip
    return certificate, key


def diagnose(cluster: Cluster) -> None:
    print(cluster.kubectl("get", "pods", "-A", "-o", "wide", check=False))
    events = cluster.kubectl("-n", APP, "get", "events", "--sort-by=.lastTimestamp", check=False)
    print("\n".join(events.splitlines()[-25:]))
    for pod in cluster.kubectl("-n", APP, "get", "pods", "-o", "name", check=False).split():
        print(f"--- {pod}")
        print(cluster.kubectl("-n", APP, "logs", pod, "--tail=15", check=False))


def main() -> int:
    parser = argparse.ArgumentParser(description="Test a release of the FleetPulse Helm chart.")
    parser.add_argument("--image", help="backend image to use instead of building one")
    parser.add_argument("--web-image", help="control tower image to use instead of building one")
    parser.add_argument("--previous-image", help="image of the previous release, built before")
    parser.add_argument("--keep", action="store_true", help="leave the cluster for inspection")
    args = parser.parse_args()

    workdir = Path(tempfile.mkdtemp(prefix="fleetpulse-release-"))
    cluster = Cluster(workdir)
    mark = cluster.name.rsplit("-", 1)[1]
    images = {
        "app": args.image or f"fleetpulse:release-{mark}",
        "web": args.web_image or f"fleetpulse-web:release-{mark}",
        "previous": args.previous_image or f"fleetpulse:previous-{mark}",
    }
    built: list[str] = []
    print(f"cluster {cluster.name}, upgrade from {PREVIOUS[:12]}", flush=True)
    test: ReleaseTest | None = None
    try:
        tree = previous_release(workdir)
        given = {"app": args.image, "web": args.web_image, "previous": args.previous_image}
        contexts = {"app": ROOT, "web": ROOT / "frontend", "previous": tree}
        for part, context in contexts.items():
            if not given[part]:
                build(images[part], context)
                built.append(images[part])
        certificate, key = certificate_for(workdir)
        cluster.create()
        local = [
            name
            for name in (*PUBLIC_IMAGES, PROMETHEUS_IMAGE)
            if run("docker", "image", "ls", "-q", name)
        ]
        cluster.load(*images.values(), *local)
        Site(cluster, certificate)
        test = ReleaseTest(cluster, images, tree / CHART)
        test.run(certificate, key)
    except (RehearsalError, subprocess.SubprocessError, KeyError, OSError) as exc:
        print(f"FAIL {type(exc).__name__}: {exc}", flush=True)
        diagnose(cluster)
        return 1
    finally:
        if args.keep:
            print(f"kept: KUBECONFIG={cluster.kubeconfig}")
            print(f"remove it with: kind delete cluster --name {cluster.name}")
        else:
            cluster.delete()
            for image in built:
                run("docker", "rmi", image, check=False)
            shutil.rmtree(workdir, ignore_errors=True)
    print(f"{len(test.results)} checks passed in {time.monotonic() - test.started:.0f} s")
    return 0


if __name__ == "__main__":
    sys.exit(main())
