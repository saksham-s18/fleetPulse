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
