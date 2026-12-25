"""The shipped Prometheus/Grafana/Compose assets must agree with the code.

These are static checks (no Docker): they keep dashboards, scrape targets and
alert rules from drifting away from the metrics the application really exports.
"""

import json
import re
from pathlib import Path
from typing import Any, get_args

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


def test_alerts_on_a_first_occurrence_watch_counters_that_start_at_zero() -> None:
    """``increase()`` does not see a series appear with value 1."""
    from app.observability.metrics import REGISTRY, announce_alerted_counters
    from app.workers import (
        dlq_replay_worker,
        evaluation_worker,
        gps_worker,
        notification_worker,
        retention_worker,
    )

    for module in (
        gps_worker,
        evaluation_worker,
        dlq_replay_worker,
        retention_worker,
        notification_worker,
    ):
        announce_alerted_counters(module.ROLE)
    exported = [
        (sample.name, sample.labels) for family in REGISTRY.collect() for sample in family.samples
    ]
    first_occurrence = re.compile(r"increase\((fleetpulse_\w+)(?:\{([^}]*)\})?\[\w+\]\)\) > 0\b")
    checked = set()
    for group in load_yaml(OPS / "prometheus" / "rules.yml")["groups"]:
        for rule in group["rules"]:
            if "for" in rule:  # needs repeated failures anyway
                continue
            for name, body in first_occurrence.findall(rule["expr"]):
                wanted = {label: value for label, op, value in MATCHER.findall(body) if op == "="}
                assert any(
                    name == exported_name and wanted.items() <= labels.items()
                    for exported_name, labels in exported
                ), rule["alert"]
                checked.add(rule["alert"])
    assert len(checked) >= 7, checked


def test_every_kind_of_report_has_a_counter_that_starts_at_zero() -> None:
    from app.models.enums import ReportKind
    from app.observability.metrics import REPORT_NAMES

    assert set(REPORT_NAMES) == {kind.value for kind in ReportKind}


def test_every_alert_leads_to_a_runbook_that_exists() -> None:
    files = (
        OPS / "prometheus" / "rules.yml",
        ROOT / "deploy" / "prometheus" / "kubernetes-rules.yml",
    )
    text = (ROOT / "docs" / "runbooks.md").read_text(encoding="utf-8")
    runbooks = set(re.findall(r"^## Runbook: (.+)$", text, re.MULTILINE))
    contents = set(re.findall(r"^- \[(.+)\]\(#runbook-", text, re.MULTILINE))

    alerts = [
        rule for path in files for group in load_yaml(path)["groups"] for rule in group["rules"]
    ]
    assert len({rule["alert"] for rule in alerts}) == len(alerts)
    for rule in alerts:
        assert rule["labels"]["severity"] in {"critical", "warning", "info"}, rule["alert"]
        named = re.search(r"\(Runbook: (.+?)\)", rule["annotations"].get("description", ""))
        assert named, f"{rule['alert']} names no runbook"
        assert named.group(1) in runbooks, rule["alert"]
        section = text.split(f"## Runbook: {named.group(1)}\n", 1)[1].split("\n## ", 1)[0]
        assert rule["alert"] in section, f"{rule['alert']} is not explained in its runbook"
    assert contents == runbooks  # the table of contents is complete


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
        "fleetpulse-notification-worker": "host.docker.internal:9107",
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


# Label values that the code can emit, for the labels whose values are a closed
# set. A selector on any other value can never match, so the panel stays empty
# or the alert can never fire.
def _emitted_label_values() -> dict[tuple[str, str], set[str]]:
    from app.models.enums import (
        AlertSeverity,
        AlertType,
        DelayStatus,
        DeliveryStatus,
        NotificationChannel,
        ReportKind,
    )
    from app.observability.dependencies import DependencyName
    from app.services.gps_consumer import GpsConsumeOutcome
    from app.services.intelligence.engine import IntelligenceOutcome
    from app.services.intelligence.events import EventType

    consumers = {"gps", "evaluation", "replay", "dlq-replay"}
    return {
        ("fleetpulse_consumer_messages_total", "outcome"): {o.value for o in GpsConsumeOutcome}
        | {"error"},
        ("fleetpulse_consumer_messages_total", "consumer"): consumers,
        ("fleetpulse_kafka_consumer_lag", "consumer"): consumers,
        ("fleetpulse_intelligence_evaluations_total", "outcome"): {
            o.value for o in IntelligenceOutcome
        },
        ("fleetpulse_intelligence_events_total", "type"): {t.value for t in EventType},
        ("fleetpulse_intelligence_delay_transitions_total", "status"): {
            s.value for s in DelayStatus
        },
        ("fleetpulse_intelligence_sweep_shipments_total", "result"): {
            "changed",
            "unchanged",
            "skipped_locked",
        },
        ("fleetpulse_dependency_up", "dependency"): set(get_args(DependencyName)),
        ("fleetpulse_database_errors_total", "kind"): {
            "connection",
            "timeout",
            "contention",
            "constraint",
            "other",
        },
        ("fleetpulse_db_pool_connections", "state"): {"in_use", "idle", "overflow", "capacity"},
        ("fleetpulse_background_task_seconds", "outcome"): {"ok", "error"},
        ("fleetpulse_notification_deliveries_total", "channel"): {
            c.value for c in NotificationChannel
        },
        ("fleetpulse_notification_deliveries_total", "outcome"): {
            s.value for s in DeliveryStatus if s not in (DeliveryStatus.PENDING, "sending")
        }
        | {"retry"},
        ("fleetpulse_analytics_query_seconds_count", "outcome"): {"ok", "timeout", "busy", "error"},
        ("fleetpulse_analytics_cache_total", "outcome"): {"hit", "miss", "error"},
        ("fleetpulse_analytics_exports_total", "outcome"): {"ok", "too_large", "error"},
        ("fleetpulse_report_runs_total", "report"): {kind.value for kind in ReportKind},
        ("fleetpulse_report_runs_total", "outcome"): {
            "succeeded",
            "retry",
            "failed",
            "skipped",
            "lost",
        },
        ("fleetpulse_notification_queue", "stage"): {"event", "delivery"},
        ("fleetpulse_notification_queue", "state"): {"pending", "sending", "failed", "dead"},
        ("fleetpulse_notification_oldest_pending_seconds", "stage"): {"event", "delivery"},
        ("fleetpulse_notification_events_total", "outcome"): {
            "notified",
            "duplicate",
            "repeated",
            "not_notable",
            "stale",
            "no_recipient",
            "ignored",
            "subject_deleted",
            "retry",
            "dead",
            "ownership_mismatch",
            "no_owner",
        },
        ("fleetpulse_alerts_created_total", "type"): {t.value for t in AlertType},
        ("fleetpulse_alerts_created_total", "severity"): {s.value for s in AlertSeverity},
        ("fleetpulse_alerts_auto_resolved_total", "type"): {t.value for t in AlertType},
    }


SELECTOR = re.compile(r"\b(fleetpulse_[a-z0-9_]+)\{([^}]*)\}")
MATCHER = re.compile(r'([a-z_]+)\s*(=~|!~|!=|=)\s*"([^"]*)"')


def _selectors() -> list[tuple[str, str, str, str]]:
    documents = [
        json.loads(DASHBOARD.read_text(encoding="utf-8")),
        load_yaml(OPS / "prometheus" / "rules.yml"),
    ]
    found = []
    for document in documents:
        for query in expressions(document):
            for metric, body in SELECTOR.findall(query):
                for label, operator, value in MATCHER.findall(body):
                    found.append((base_metric(metric), label, operator, value))
    return found


def test_label_selectors_only_use_values_the_code_emits() -> None:
    emitted = _emitted_label_values()
    checked = 0
    for metric, label, operator, value in _selectors():
        known = emitted.get((metric, label))
        if known is None or operator.startswith("!"):
            continue
        checked += 1
        if operator == "=":
            assert value in known, (metric, label, value, sorted(known))
        else:
            pattern = re.compile(value)
            assert any(pattern.fullmatch(v) for v in known), (metric, label, value)
            # Every alternative of a plain alternation must exist on its own.
            if re.fullmatch(r"[A-Za-z0-9_.\-|]+", value):
                for alternative in value.split("|"):
                    assert alternative in known, (metric, label, alternative)
    assert checked >= 10


def test_the_consumer_names_in_the_label_table_are_the_worker_roles() -> None:
    from app.workers import dlq_replay_worker, evaluation_worker, gps_worker, replay_worker

    roles = {m.ROLE for m in (gps_worker, evaluation_worker, replay_worker, dlq_replay_worker)}
    assert _emitted_label_values()[("fleetpulse_consumer_messages_total", "consumer")] == roles
