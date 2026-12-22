"""The shipped Prometheus/Grafana/Compose assets must agree with the code.

These are static checks (no Docker): they keep dashboards, scrape targets and
alert rules from drifting away from the metrics the application really exports.
"""

import json
import re
from pathlib import Path
from typing import Any

import pytest
import yaml

from app.observability.metrics import render_metrics

ROOT = Path(__file__).resolve().parents[1]
OPS = ROOT / "ops"
DASHBOARD = OPS / "grafana" / "dashboards" / "fleetpulse-operations.json"
METRIC = re.compile(r"\bfleetpulse_[a-z0-9_]+")
HISTOGRAM_SUFFIXES = ("_bucket", "_count", "_sum")


def exported_families() -> set[str]:
    """Metric family names announced by the exposition (``# TYPE name kind``)."""
    return {
        line.split()[2]
        for line in render_metrics().decode().splitlines()
        if line.startswith("# TYPE ")
    }


def base_metric(name: str) -> str:
    for suffix in HISTOGRAM_SUFFIXES:
        if name.endswith(suffix) and name[: -len(suffix)] in exported_families():
            return name[: -len(suffix)]
    return name


def expressions(document: Any) -> list[str]:
    """Every PromQL ``expr`` found anywhere in a parsed JSON/YAML document."""
    found: list[str] = []
    if isinstance(document, dict):
        for key, value in document.items():
            if key == "expr" and isinstance(value, str):
                found.append(value)
            else:
                found.extend(expressions(value))
    elif isinstance(document, list):
        for item in document:
            found.extend(expressions(item))
    return found


def load_yaml(path: Path) -> Any:
    return yaml.safe_load(path.read_text(encoding="utf-8"))


def test_the_dashboard_is_valid_json_with_unique_panel_ids() -> None:
    dashboard = json.loads(DASHBOARD.read_text(encoding="utf-8"))

    assert dashboard["uid"] == "fleetpulse-overview"
    ids = [panel["id"] for panel in dashboard["panels"]]
    assert len(ids) == len(set(ids)) and ids
    assert {panel["type"] for panel in dashboard["panels"]} <= {"row", "stat", "timeseries"}


def test_every_dashboard_query_uses_an_exported_metric() -> None:
    dashboard = json.loads(DASHBOARD.read_text(encoding="utf-8"))
    queries = expressions(dashboard)
    families = exported_families()

    assert len(queries) >= 20
    for query in queries:
        names = {base_metric(name) for name in METRIC.findall(query)}
        assert names, query
        assert names <= families, (query, names - families)


def test_every_dashboard_panel_uses_the_provisioned_datasource() -> None:
    datasource = load_yaml(OPS / "grafana" / "provisioning" / "datasources" / "prometheus.yml")
    uid = datasource["datasources"][0]["uid"]
    dashboard = json.loads(DASHBOARD.read_text(encoding="utf-8"))

    panels = [panel for panel in dashboard["panels"] if panel["type"] != "row"]
    assert panels
    for panel in panels:
        assert panel["datasource"]["uid"] == uid, panel["title"]
        assert all(target["datasource"]["uid"] == uid for target in panel["targets"])


def test_the_dashboard_provider_reads_the_mounted_directory() -> None:
    provider = load_yaml(OPS / "grafana" / "provisioning" / "dashboards" / "dashboards.yml")
    compose = load_yaml(ROOT / "compose.yaml")

    path = provider["providers"][0]["options"]["path"]
    mounts = compose["services"]["grafana"]["volumes"]
    assert any(
        mount.endswith(f":{path}:ro") and mount.startswith("./ops/grafana/dashboards")
        for mount in mounts
    )


def test_prometheus_alert_rules_only_use_exported_metrics() -> None:
    rules = load_yaml(OPS / "prometheus" / "rules.yml")
    queries = expressions(rules)
    families = exported_families()

    assert len(queries) >= 5
    for query in queries:
        for name in METRIC.findall(query):
            assert base_metric(name) in families, (query, name)


def test_every_scrape_target_is_distinct_and_matches_the_documented_ports() -> None:
    config = load_yaml(OPS / "prometheus" / "prometheus.yml")

    targets = {
        job["job_name"]: job["static_configs"][0]["targets"][0] for job in config["scrape_configs"]
    }
    assert targets == {
        "fleetpulse-api": "host.docker.internal:8000",
        "fleetpulse-gps-worker": "host.docker.internal:9101",
        "fleetpulse-evaluation-worker": "host.docker.internal:9102",
        "fleetpulse-alert-monitor": "host.docker.internal:9103",
        "fleetpulse-replay-worker": "host.docker.internal:9104",
        "fleetpulse-dlq-replay-worker": "host.docker.internal:9105",
        "fleetpulse-retention-worker": "host.docker.internal:9106",
    }
    assert len(set(targets.values())) == len(targets)


def test_compose_mounts_exist_and_observability_is_opt_in_and_loopback_only() -> None:
    compose = load_yaml(ROOT / "compose.yaml")
    services = compose["services"]

    for name in ("prometheus", "grafana"):
        service = services[name]
        assert service["profiles"] == ["observability"]  # never started by a plain `up`
        for port in service["ports"]:
            assert port.startswith("127.0.0.1:"), port
        for volume in service["volumes"]:
            source = volume.split(":")[0]
            if source.startswith("./"):
                assert (ROOT / source).exists(), source
    grafana_env = services["grafana"]["environment"]
    assert grafana_env["GF_AUTH_ANONYMOUS_ENABLED"] == "false"
    assert grafana_env["GF_USERS_ALLOW_SIGN_UP"] == "false"
    assert set(compose["volumes"]) >= {"fleetpulse_prometheus_data", "fleetpulse_grafana_data"}


# The local SASL_SSL test cluster necessarily carries credentials; it is
# checked by the stricter rule below instead (only public local-test values).
KAFKA_SECURE = OPS / "kafka-secure"
KAFKA_SECURE_CERTS = KAFKA_SECURE / "certs"


@pytest.mark.parametrize(
    "path",
    sorted(path for path in OPS.rglob("*") if path.is_file() and KAFKA_SECURE not in path.parents),
    ids=lambda path: path.relative_to(OPS).as_posix(),
)
def test_ops_assets_contain_no_credentials(path: Path) -> None:
    text = path.read_text(encoding="utf-8").lower()

    for marker in ("password", "secret", "token", "api_key", "apikey", "postgresql://"):
        assert marker not in text, marker


LOCAL_TEST_CREDENTIAL = re.compile(r"local-test-[a-z0-9]+-only")
# password="x", password=x, user_<name>="x" (Kafka JAAS), KAFKA_SASL_PASSWORD=x
CREDENTIAL_ASSIGNMENT = re.compile(
    r"""(?:password|user_[a-z0-9_-]+)\s*[=:]\s*["']?([^\s"',;\]|]+)""",
    re.IGNORECASE,
)


@pytest.mark.parametrize(
    "path",
    sorted(
        path
        for path in KAFKA_SECURE.rglob("*")
        if path.is_file() and KAFKA_SECURE_CERTS not in path.parents
    ),
    ids=lambda path: path.relative_to(OPS).as_posix(),
)
def test_local_kafka_cluster_only_carries_public_test_credentials(path: Path) -> None:
    text = path.read_text(encoding="utf-8")
    lowered = text.lower()
    for marker in ("token", "api_key", "apikey", "postgresql://", "private key-----"):
        assert marker not in lowered, marker
    for value in CREDENTIAL_ASSIGNMENT.findall(text):
        if value.startswith(("$", "<")):  # variable or documentation placeholder
            continue
        assert LOCAL_TEST_CREDENTIAL.fullmatch(value), f"unexpected credential value {value!r}"


def test_local_kafka_cluster_credentials_are_found_and_certs_are_never_committed() -> None:
    # Guards the guard: the scan above must actually see the test credentials.
    values = {
        value
        for path in KAFKA_SECURE.glob("*")
        if path.is_file()
        for value in CREDENTIAL_ASSIGNMENT.findall(path.read_text(encoding="utf-8"))
    }
    assert {
        "local-test-admin-only",
        "local-test-plain-only",
        "local-test-scram-only",
        "local-test-scram256-only",
    } <= values
    gitignore = (ROOT / ".gitignore").read_text(encoding="utf-8").splitlines()
    assert "ops/kafka-secure/certs/" in gitignore
