"""Startup validation, scope safety and readiness behaviour (no external services)."""

from uuid import uuid4

import pytest
from fastapi.testclient import TestClient
from pydantic import ValidationError

from app.core.config import Settings
from app.main import create_app
from app.workers import alert_monitor
from app.workers.runtime import WorkerObservability, validate_worker_id

VEHICLE = str(uuid4())


def plan_for(argv: list[str], **settings: object) -> alert_monitor.MonitorPlan:
    args = alert_monitor.build_parser().parse_args(argv)
    return alert_monitor.build_plan(args, Settings(**settings))  # type: ignore[arg-type]


def test_the_monitor_refuses_to_start_without_an_explicit_scope() -> None:
    with pytest.raises(alert_monitor.ConfigurationError, match="no scope"):
        plan_for([])


def test_fleet_scope_must_be_requested_explicitly() -> None:
    assert plan_for(["--fleet"]).vehicle_scope is None
    assert plan_for([], alert_monitor_fleet_scope=True).vehicle_scope is None


def test_an_explicit_vehicle_list_comes_from_the_cli_or_the_environment() -> None:
    assert [str(v) for v in plan_for(["--vehicle-id", VEHICLE]).vehicle_scope or ()] == [VEHICLE]
    configured = plan_for([], alert_monitor_vehicle_ids=f"{VEHICLE}, {VEHICLE}")
    assert [str(v) for v in configured.vehicle_scope or ()] == [VEHICLE]  # de-duplicated


def test_a_cli_vehicle_list_overrides_a_configured_fleet_scope() -> None:
    plan = plan_for(["--vehicle-id", VEHICLE], alert_monitor_fleet_scope=True)
    assert plan.vehicle_scope is not None and len(plan.vehicle_scope) == 1


def test_fleet_and_vehicles_are_mutually_exclusive() -> None:
    with pytest.raises(alert_monitor.ConfigurationError, match="mutually exclusive"):
        plan_for(["--fleet", "--vehicle-id", VEHICLE])
    with pytest.raises(ValidationError, match="mutually exclusive"):
        Settings(alert_monitor_vehicle_ids=VEHICLE, alert_monitor_fleet_scope=True)


def test_safe_defaults_apply_a_dormancy_ceiling_and_a_startup_grace() -> None:
    plan = plan_for(["--fleet"])
    assert plan.max_age_seconds == 86_400 and plan.grace_seconds == 300
    assert not plan.dry_run and not plan.once


def test_once_skips_the_startup_grace_and_dry_run_is_carried_through() -> None:
    plan = plan_for(["--fleet", "--once", "--dry-run"])
    assert plan.grace_seconds == 0 and plan.dry_run and plan.once


@pytest.mark.parametrize(
    ("argv", "message"),
    [
        (["--fleet", "--inactivity-threshold-seconds", "30"], "at least 60"),
        (["--fleet", "--interval-seconds", "900"], "shorter than the inactivity threshold"),
        (["--fleet", "--max-age-seconds", "900"], "must exceed"),
    ],
)
def test_inconsistent_timings_are_rejected(argv: list[str], message: str) -> None:
    with pytest.raises(alert_monitor.ConfigurationError, match=message):
        plan_for(argv)


def test_main_exits_with_a_configuration_code_for_an_unsafe_start() -> None:
    assert alert_monitor.main([]) == alert_monitor.EXIT_CONFIG == 2


@pytest.mark.parametrize(
    "kwargs",
    [
        {"alert_monitor_vehicle_ids": "not-a-uuid"},
        {"alert_inactivity_max_age_seconds": 900, "alert_inactivity_threshold_seconds": 900},
        {"alert_monitor_interval_seconds": 900.0},
        {"app_env": "production", "allowed_hosts": "*"},
        {"app_env": "staging", "allowed_hosts": "api.example.com, *"},
    ],
)
def test_unsafe_settings_fail_at_startup(kwargs: dict[str, object]) -> None:
    with pytest.raises(ValidationError):
        Settings(**kwargs)  # type: ignore[arg-type]


def test_production_accepts_explicit_hosts() -> None:
    settings = Settings(
        _env_file=None,
        app_env="production",
        allowed_hosts="api.example.com,ops.example.com",
        auth_enabled=True,
        auth_jwt_secret="a-production-signing-secret-with-enough-entropy",
        kafka_allow_plaintext=True,
    )
    assert settings.allowed_host_list == ["api.example.com", "ops.example.com"]


def test_requests_for_unexpected_hosts_are_refused() -> None:
    app = create_app(Settings(allowed_hosts="fleet.example.com"))
    with TestClient(app, base_url="http://fleet.example.com") as good:
        assert good.get("/health/live").status_code == 200
    with TestClient(app, base_url="http://evil.example.net") as bad:
        assert bad.get("/health/live").status_code == 400


@pytest.mark.parametrize(
    ("host", "status"),
    [
        # A Prometheus scrape of one replica under its pod DNS name (Helm adds
        # "*.<namespace>.pod.<clusterDomain>" to an explicit host list).
        ("10-244-0-29.fleetpulse.pod.cluster.local", 200),
        ("fleet.example.com", 200),
        # The wildcard does not open IP literals, other namespaces or look-alikes.
        ("10.244.0.29", 400),
        ("10-244-0-29.other.pod.cluster.local", 400),
        ("fleetpulse.pod.cluster.local.evil.example.net", 400),
        ("evil.example.net", 400),
    ],
)
def test_pod_dns_scrape_hosts_are_scoped_to_one_namespace(host: str, status: int) -> None:
    settings = Settings(
        _env_file=None,
        app_env="production",
        allowed_hosts="fleet.example.com,*.fleetpulse.pod.cluster.local",
        auth_enabled=True,
        auth_jwt_secret="a-production-signing-secret-with-enough-entropy",
        kafka_allow_plaintext=True,
        kafka_enabled=False,
        redis_enabled=False,
    )
    with TestClient(create_app(settings), base_url=f"http://{host}:8000") as client:
        assert client.get("/health/live").status_code == status


@pytest.mark.parametrize("value", ["worker-1", "replay-HOST-4242-1a2b3c", "a.b_c:d-e", "x" * 128])
def test_safe_worker_ids_are_accepted(value: str) -> None:
    assert validate_worker_id(value) == value


@pytest.mark.parametrize("value", ["", " ", "has space", "-leading", "x" * 129, "a;b", "ü", "a\nb"])
def test_unsafe_worker_ids_are_rejected(value: str) -> None:
    with pytest.raises(ValueError, match="worker id"):
        validate_worker_id(value)


def test_readiness_goes_stale_when_a_worker_stops_reporting() -> None:
    now = [100.0]
    observability = WorkerObservability(
        Settings(), "test-role", ready_ttl_seconds=30, clock=lambda: now[0]
    )
    assert not observability.is_ready()  # never reported
    observability.set_ready(True)
    now[0] += 29
    assert observability.is_ready()
    now[0] += 2  # wedged: no heartbeat for > ttl although the process is alive
    assert not observability.is_ready()
    observability.set_ready(True)
    assert observability.is_ready()
    observability.set_ready(False)
    assert not observability.is_ready()


def test_readiness_without_a_ttl_follows_the_last_report() -> None:
    observability = WorkerObservability(Settings(), "test-role-2")
    observability.set_ready(True)
    assert observability.is_ready()
