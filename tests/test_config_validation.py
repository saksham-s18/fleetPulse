"""Validation of the settings added for replay, alerting and observability."""

from typing import Any

import pytest
from pydantic import ValidationError

from app.core.config import Settings


def make_settings(**overrides: Any) -> Settings:
    """Build settings from defaults plus overrides, ignoring any local ``.env`` file."""
    return Settings(_env_file=None, **overrides)


def test_defaults_are_valid_and_conservative() -> None:
    settings = make_settings()

    assert settings.kafka_evaluation_consumer_group_id != settings.kafka_consumer_group_id
    assert settings.kafka_evaluation_dlq_topic not in (
        settings.kafka_gps_topic,
        settings.kafka_gps_dlq_topic,
    )
    assert settings.worker_metrics_host == "127.0.0.1"  # not exposed beyond loopback
    assert settings.worker_metrics_port == 0  # no endpoint unless asked for
    assert settings.metrics_enabled is True
    assert settings.log_format == "text"
    assert settings.replay_job_poll_interval_seconds < settings.replay_job_lease_seconds


@pytest.mark.parametrize(
    ("overrides", "message"),
    [
        (
            {"kafka_evaluation_consumer_group_id": "fleetpulse-gps-processors"},
            "KAFKA_EVALUATION_CONSUMER_GROUP_ID",
        ),
        ({"kafka_evaluation_dlq_topic": "gps.events"}, "KAFKA_EVALUATION_DLQ_TOPIC"),
        ({"kafka_evaluation_dlq_topic": "gps.events.dlq"}, "KAFKA_EVALUATION_DLQ_TOPIC"),
        (
            {"replay_job_poll_interval_seconds": 60, "replay_job_lease_seconds": 60},
            "REPLAY_JOB_POLL_INTERVAL_SECONDS",
        ),
        (
            {"replay_job_poll_interval_seconds": 90, "replay_job_lease_seconds": 60},
            "REPLAY_JOB_POLL_INTERVAL_SECONDS",
        ),
    ],
)
def test_inconsistent_combinations_are_rejected_with_the_variable_name(
    overrides: dict[str, Any], message: str
) -> None:
    with pytest.raises(ValidationError, match=message):
        make_settings(**overrides)


@pytest.mark.parametrize(
    "overrides",
    [
        {"worker_metrics_port": -1},
        {"worker_metrics_port": 65536},
        {"worker_metrics_host": ""},
        {"log_format": "xml"},
        {"alert_inactivity_threshold_seconds": 59},
        {"alert_monitor_interval_seconds": 0.5},
        {"route_deviation_threshold_meters": 0},
        {"route_deviation_threshold_meters": 100_001},
        {"route_deviation_min_consecutive_events": 0},
        {"route_deviation_clear_ratio": 0},
        {"route_deviation_clear_ratio": 1.01},
        {"evaluation_cache_ttl_seconds": -1},
        {"replay_job_lease_seconds": 4},
        {"replay_job_max_attempts": 0},
        {"projection_catchup_margin_seconds": -1},
        {"projection_cleanup_grace_seconds": -1},
    ],
    ids=lambda overrides: ",".join(f"{key}={value}" for key, value in overrides.items()),
)
def test_out_of_range_values_are_rejected(overrides: dict[str, Any]) -> None:
    with pytest.raises(ValidationError):
        make_settings(**overrides)


@pytest.mark.parametrize("value", [" JSON ", "Json", "json"])
def test_the_log_format_is_case_and_whitespace_insensitive(value: str) -> None:
    assert make_settings(log_format=value).log_format == "json"


def test_settings_are_read_from_environment_variables(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("WORKER_METRICS_PORT", "9102")
    monkeypatch.setenv("ROUTE_DEVIATION_MIN_CONSECUTIVE_EVENTS", "5")
    monkeypatch.setenv("KAFKA_EVALUATION_CONSUMER_GROUP_ID", "custom-evaluation")

    settings = make_settings()

    assert settings.worker_metrics_port == 9102
    assert settings.route_deviation_min_consecutive_events == 5
    assert settings.kafka_evaluation_consumer_group_id == "custom-evaluation"


def test_secrets_never_appear_in_the_settings_repr() -> None:
    settings = make_settings(
        database_url="postgresql+asyncpg://user:hunter2@db:5432/x",
        redis_url="redis://:hunter2@cache:6379/0",
    )

    rendered = repr(settings) + str(settings.model_dump())
    assert "hunter2" not in rendered


def test_every_setting_is_documented_in_the_env_example() -> None:
    import re
    from pathlib import Path

    text = (Path(__file__).resolve().parents[1] / ".env.example").read_text(encoding="utf-8")
    documented = set(re.findall(r"^#?\s*([A-Z][A-Z0-9_]+)=", text, re.MULTILINE))

    missing = sorted(
        name.upper() for name in Settings.model_fields if name.upper() not in documented
    )

    assert missing == []


def test_the_env_example_loads_into_valid_settings() -> None:
    from pathlib import Path

    example = Path(__file__).resolve().parents[1] / ".env.example"

    settings = Settings(_env_file=example)

    assert settings.kafka_evaluation_consumer_group_id == "fleetpulse-evaluation"
    assert settings.worker_metrics_port == 0
    assert settings.route_deviation_min_consecutive_events == 3
