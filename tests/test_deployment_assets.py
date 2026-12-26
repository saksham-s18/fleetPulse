"""What is deployed must agree with itself: one version, one copy of every script.

Static checks without Docker or Helm. The rendered chart is checked in CI
(``deploy/helm/check-render-failures.sh``) and in a cluster
(``deploy/kind/release_test.py``).
"""

import json
import re
import tomllib
from pathlib import Path
from typing import Any

import pytest
import yaml

from app.core.config import Settings

ROOT = Path(__file__).resolve().parents[1]
CHART = ROOT / "deploy" / "helm" / "fleetpulse"
BACKUP = ROOT / "ops" / "backup"
CHART_BACKUP = CHART / "files" / "backup"


def load_yaml(path: Path) -> Any:
    return yaml.safe_load(path.read_text(encoding="utf-8"))


def test_every_part_carries_the_same_version() -> None:
    chart = load_yaml(CHART / "Chart.yaml")
    project = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    web = json.loads((ROOT / "frontend" / "package.json").read_text(encoding="utf-8"))
    lock = json.loads((ROOT / "frontend" / "package-lock.json").read_text(encoding="utf-8"))

    versions = {
        "chart": chart["version"],
        "chart appVersion": chart["appVersion"],
        "pyproject.toml": project["project"]["version"],
        "APP_VERSION": Settings.model_fields["app_version"].default,
        "frontend/package.json": web["version"],
        "frontend/package-lock.json": lock["version"],
    }
    assert len(set(versions.values())) == 1, versions


def test_the_chart_runs_the_backup_scripts_of_the_repository() -> None:
    """Helm can only read files inside the chart, so it holds a copy."""
    shipped = {path.name for path in CHART_BACKUP.iterdir()}
    called = {
        name
        for path in CHART_BACKUP.glob("*.sh")
        for name in re.findall(r"\b([a-z]+\.sh)\b", path.read_text(encoding="utf-8"))
    }

    assert {"scheduled.sh", "backup.sh", "restore.sh", "verify.sh", "prune.sh"} <= shipped
    assert called - {"rehearse.sh"} <= shipped
    for name in shipped:
        assert (CHART_BACKUP / name).read_bytes() == (BACKUP / name).read_bytes(), (
            f"copy ops/backup/{name} to {CHART_BACKUP.relative_to(ROOT)}"
        )


@pytest.mark.parametrize("environment", ["staging", "production"])
def test_deployed_environments_state_every_decision(environment: str) -> None:
    values = load_yaml(CHART / f"values-{environment}.yaml")

    assert values["ingress"]["enabled"] and values["ingress"]["tls"]["secretName"]
    backup = values["backup"]
    assert backup["enabled"] and backup["existingSecret"] and backup["existingClaim"]
    assert values["config"]["TRUSTED_PROXY_CIDRS"]
    assert values["database"]["maxConnections"] > 0
    assert values["networkPolicy"]["egress"]["enabled"]


def test_local_services_are_reachable_from_this_machine_only() -> None:
    compose = load_yaml(ROOT / "compose.yaml")

    published = [
        str(port) for service in compose["services"].values() for port in service.get("ports", [])
    ]
    assert published
    for port in published:
        assert port.startswith(("127.0.0.1:", "${PUBLISH_HOST:-127.0.0.1}:")), port


LOCAL = ROOT / "deploy" / "local"


def test_the_local_stack_publishes_the_web_application_and_nothing_else() -> None:
    services = load_yaml(LOCAL / "compose.yaml")["services"]
    published = {name: item["ports"] for name, item in services.items() if item.get("ports")}

    assert list(published) == ["web"]
    assert all(port.startswith("127.0.0.1:") for port in published["web"])


def test_the_local_stack_runs_every_worker_that_production_runs() -> None:
    """Except the clean-up of old data, which deletes and is therefore switched on by choice."""

    def workers(parts: dict[str, Any]) -> set[str]:
        commands = [part["command"] for part in parts.values() if "command" in (part or {})]
        return {word for command in commands for word in command if "app.workers." in word}

    services = load_yaml(LOCAL / "compose.yaml")["services"]
    values = load_yaml(CHART / "values.yaml")
    production = workers({key: item for key, item in values.items() if isinstance(item, dict)})
    assert len(production) == 7
    assert workers(services) == production - {"app.workers.retention_worker"}
    for name, item in services.items():
        if name.endswith(("worker", "monitor", "api", "web", "postgres", "redis", "kafka")):
            assert "healthcheck" in item, name
            assert "mem_limit" in item, name


def test_the_local_stack_has_no_fixed_passwords_and_shares_nothing() -> None:
    text = (LOCAL / "compose.yaml").read_text(encoding="utf-8")
    stack = yaml.safe_load(text)
    development = load_yaml(ROOT / "compose.yaml")

    assert stack["name"] == "fleetpulse-local"
    assert not any("container_name" in item for item in stack["services"].values())
    assert not any("env_file" in item for item in stack["services"].values())
    assert stack["services"]["postgres"]["environment"]["POSTGRES_PASSWORD_FILE"]
    assert "POSTGRES_PASSWORD:" not in text
    assert "AUTH_JWT_SECRET" not in text
    # Without a name of their own the volumes carry the project's.
    assert all(volume is None for volume in stack["volumes"].values())
    assert not set(stack["volumes"]) & set(development["volumes"])


def test_the_demo_starts_only_when_it_is_asked_for() -> None:
    services = load_yaml(LOCAL / "compose.yaml")["services"]
    demo, traffic = services["demo"], services["traffic"]

    assert demo["profiles"] == ["demo"] and traffic["profiles"] == ["traffic"]
    for item in (demo, traffic):
        # Neither starts, rebuilds or waits for anything that is running.
        assert "depends_on" not in item and "build" not in item
        assert item["restart"] == "no"
        assert item["read_only"] and item["cap_drop"] == ["ALL"]
        assert "demo:/demo" in item["volumes"]
        assert "../../simulator:/simulation/simulator:ro" in item["volumes"]
        assert item["entrypoint"][-4:-2] == ["--api-url", "http://web:8080"]
    # The seed works as the application does; it asks for the password.
    application = services["api"]["environment"]
    assert application.items() <= demo["environment"].items()
    assert demo["environment"]["FLEETPULSE_PASSWORD"] is None
    # What runs for days knows device tokens, but neither passwords nor the database.
    assert not any("secrets" in volume for volume in traffic["volumes"])
    assert set(traffic["environment"]) == {"PYTHONPATH"}
    assert traffic["command"] == ["traffic"]


def test_the_web_settings_of_every_environment_have_the_same_keys() -> None:
    files = [
        ROOT / "frontend" / "public" / "config.json",
        ROOT / "frontend" / "docker" / "config.json",
        LOCAL / "config.json",
    ]
    keys = [set(json.loads(path.read_text(encoding="utf-8"))) for path in files]

    assert keys[0] == keys[1] == keys[2]
    # Asking a third party for the map is decided by whoever installs the application.
    assert json.loads(files[1].read_text(encoding="utf-8"))["mapTiles"] is None
