"""Unit tests for Kafka transport security and topic durability rules.

Real-broker behaviour (TLS handshakes, SASL rejection, ISR refusal) is
covered by tests/integration/test_kafka_security.py and
test_kafka_durability.py (marker ``kafka_secure``).
"""

from __future__ import annotations

import ast
import ssl
from pathlib import Path
from typing import Any

import pytest
from pydantic import SecretStr, ValidationError

from app.core.config import Settings
from app.infrastructure.kafka_security import (
    PLAINTEXT,
    KafkaSecurity,
    KafkaSecurityError,
    kafka_security_problem,
    security_from_settings,
)
from app.infrastructure.kafka_topics import (
    TopicPolicy,
    TopicSpec,
    dlq_topic_policy,
    durability_warnings,
    gps_topic_policy,
)

PASSWORD = "unit-test-kafka-password-never-logged"
APP_DIR = Path(__file__).resolve().parents[1] / "app"


def scram(**overrides: Any) -> KafkaSecurity:
    values: dict[str, Any] = {
        "protocol": "SASL_SSL",
        "sasl_mechanism": "SCRAM-SHA-512",
        "sasl_username": "fleetpulse",
        "sasl_password": SecretStr(PASSWORD),
    }
    values.update(overrides)
    return KafkaSecurity(**values)


def settings(**overrides: Any) -> Settings:
    values: dict[str, Any] = {"_env_file": None}
    values.update(overrides)
    return Settings(**values)


def production(**overrides: Any) -> dict[str, Any]:
    values: dict[str, Any] = {
        "_env_file": None,
        "app_env": "production",
        "allowed_hosts": "api.example.com",
        "auth_enabled": True,
        "auth_jwt_secret": "a-production-signing-secret-with-enough-entropy",
        "kafka_gps_replication_factor": 3,
    }
    values.update(overrides)
    return values


# --------------------------------------------------------------- KafkaSecurity
def test_plaintext_is_the_default_and_adds_nothing_but_the_protocol() -> None:
    assert PLAINTEXT.client_kwargs() == {"security_protocol": "PLAINTEXT"}
    assert settings().kafka_security() == PLAINTEXT


def test_sasl_ssl_client_kwargs_carry_credentials_and_a_verifying_context() -> None:
    kwargs = scram().client_kwargs()
    assert kwargs["security_protocol"] == "SASL_SSL"
    assert kwargs["sasl_mechanism"] == "SCRAM-SHA-512"
    assert kwargs["sasl_plain_username"] == "fleetpulse"
    assert kwargs["sasl_plain_password"] == PASSWORD
    context = kwargs["ssl_context"]
    assert isinstance(context, ssl.SSLContext)
    assert context.verify_mode == ssl.CERT_REQUIRED
    assert context.check_hostname is True
    assert context.minimum_version == ssl.TLSVersion.TLSv1_3


def test_tls12_floor_is_honoured_when_configured() -> None:
    context = scram(ssl_minimum_version="TLSv1.2").ssl_context()
    assert context.minimum_version == ssl.TLSVersion.TLSv1_2


def test_protocol_is_normalised_to_upper_case() -> None:
    assert scram(protocol="sasl_ssl").protocol == "SASL_SSL"


@pytest.mark.parametrize(
    ("overrides", "message"),
    [
        ({"protocol": "TLS"}, "unsupported Kafka security protocol"),
        ({"sasl_mechanism": None}, "requires a SASL mechanism"),
        ({"sasl_mechanism": "GSSAPI"}, "requires a SASL mechanism"),
        ({"sasl_username": ""}, "requires a SASL username"),
        ({"sasl_password": None}, "requires a SASL password"),
        ({"sasl_password": SecretStr("")}, "requires a SASL password"),
        ({"protocol": "SASL_PLAINTEXT", "sasl_mechanism": "PLAIN"}, "unencrypted"),
        ({"ssl_certfile": "client.crt"}, "both the certificate and the private key"),
        ({"ssl_keyfile": "client.key"}, "both the certificate and the private key"),
        ({"ssl_key_password": SecretStr("x")}, "needs a private key file"),
        ({"ssl_minimum_version": "TLSv1.1"}, "unsupported minimum TLS version"),
    ],
)
def test_invalid_sasl_and_tls_combinations_are_refused(
    overrides: dict[str, Any], message: str
) -> None:
    with pytest.raises(KafkaSecurityError, match=message):
        scram(**overrides)


@pytest.mark.parametrize(
    "overrides",
    [
        {"sasl_mechanism": "SCRAM-SHA-512"},
        {"sasl_username": "fleetpulse"},
        {"sasl_password": SecretStr(PASSWORD)},
        {"ssl_cafile": "ca.crt"},
        {"ssl_check_hostname": False},
    ],
)
def test_settings_that_plaintext_would_silently_ignore_are_refused(
    overrides: dict[str, Any],
) -> None:
    with pytest.raises(KafkaSecurityError):
        KafkaSecurity(protocol="PLAINTEXT", **overrides)


def test_sasl_plaintext_with_scram_is_allowed() -> None:
    kwargs = scram(protocol="SASL_PLAINTEXT").client_kwargs()
    assert "ssl_context" not in kwargs


def test_repr_str_and_describe_never_contain_the_password() -> None:
    security = scram(ssl_key_password=None)
    for text in (repr(security), str(security), security.describe(), f"{security!r}"):
        assert PASSWORD not in text
    assert security.describe() == (
        "SASL_SSL sasl=SCRAM-SHA-512 ca=system client_cert=no hostname_check=on min_tls=TLSv1.3"
    )


def test_missing_tls_files_are_reported_without_reading_them(tmp_path: Path) -> None:
    missing = tmp_path / "absent-ca.crt"
    with pytest.raises(KafkaSecurityError, match="CA file does not exist"):
        scram(ssl_cafile=str(missing)).client_kwargs()


def test_an_unparseable_ca_file_fails_the_client_build(tmp_path: Path) -> None:
    bogus = tmp_path / "ca.crt"
    bogus.write_text("not a certificate\n", newline="\n")
    with pytest.raises(ssl.SSLError):
        scram(ssl_cafile=str(bogus)).client_kwargs()


# -------------------------------------------------------------------- settings
def test_settings_build_the_same_security_for_every_client() -> None:
    configured = settings(
        kafka_security_protocol="sasl_ssl",
        kafka_sasl_mechanism="scram-sha-256",
        kafka_sasl_username="fleetpulse",
        kafka_sasl_password=PASSWORD,
    )
    security = configured.kafka_security()
    assert security == security_from_settings(configured)
    assert security.protocol == "SASL_SSL"
    assert security.sasl_mechanism == "SCRAM-SHA-256"


def test_empty_optional_values_mean_unset() -> None:
    configured = settings(
        kafka_sasl_mechanism="",
        kafka_sasl_username="",
        kafka_sasl_password="",
        kafka_ssl_cafile="",
    )
    assert configured.kafka_security() == PLAINTEXT


def test_password_may_be_absent_at_startup_but_the_preflight_reports_it() -> None:
    # Processes that never build a Kafka client (alert monitor, migrations)
    # must not need the Kafka credential Secret.
    configured = settings(
        kafka_security_protocol="SASL_SSL",
        kafka_sasl_mechanism="SCRAM-SHA-512",
        kafka_sasl_username="fleetpulse",
    )
    problem = kafka_security_problem(configured)
    assert problem is not None
    assert "requires a SASL password" in problem
    assert kafka_security_problem(settings()) is None


def test_structural_errors_fail_settings_validation() -> None:
    with pytest.raises(ValidationError, match="Kafka security settings are invalid"):
        settings(kafka_security_protocol="SASL_SSL", kafka_sasl_username="fleetpulse")


def test_settings_validation_errors_never_echo_the_password() -> None:
    with pytest.raises(ValidationError) as excinfo:
        settings(
            kafka_security_protocol="PLAINTEXT",
            kafka_sasl_username="fleetpulse",
            kafka_sasl_password=PASSWORD,
        )
    assert PASSWORD not in str(excinfo.value)
    assert PASSWORD not in repr(excinfo.value)


@pytest.mark.parametrize("env", ["staging", "production"])
def test_plaintext_is_refused_outside_development_unless_explicitly_allowed(env: str) -> None:
    with pytest.raises(ValidationError, match="PLAINTEXT is refused"):
        Settings(**production(app_env=env))
    assert Settings(**production(app_env=env, kafka_allow_plaintext=True)).app_env == env


def test_production_accepts_sasl_ssl() -> None:
    configured = Settings(
        **production(
            kafka_security_protocol="SASL_SSL",
            kafka_sasl_mechanism="SCRAM-SHA-512",
            kafka_sasl_username="fleetpulse",
            kafka_sasl_password=PASSWORD,
            kafka_min_insync_replicas=2,
        )
    )
    assert configured.kafka_security().uses_tls


def test_disabling_the_hostname_check_is_refused_in_production() -> None:
    with pytest.raises(ValidationError, match="CHECK_HOSTNAME=false is refused"):
        Settings(
            **production(
                kafka_security_protocol="SSL",
                kafka_ssl_check_hostname=False,
            )
        )


def test_min_insync_replicas_cannot_exceed_the_replication_factor() -> None:
    with pytest.raises(ValidationError, match="MIN_INSYNC_REPLICAS cannot exceed"):
        settings(kafka_gps_replication_factor=1, kafka_min_insync_replicas=2)


@pytest.mark.parametrize(
    "overrides",
    [
        {"kafka_gps_retention_ms": 60_000},
        {"kafka_dlq_retention_ms": 3_600_000},
        {"kafka_topic_config_mode": "overwrite"},
        {"kafka_min_insync_replicas": 0},
    ],
)
def test_unsafe_durability_settings_are_refused(overrides: dict[str, Any]) -> None:
    with pytest.raises(ValidationError):
        settings(**overrides)


def test_gps_and_dlq_policies_follow_settings() -> None:
    configured = settings(
        kafka_gps_replication_factor=3,
        kafka_min_insync_replicas=2,
        kafka_topic_config_mode="verify",
    )
    gps, dlq = gps_topic_policy(configured), dlq_topic_policy(configured)
    assert gps == TopicPolicy(2, configured.kafka_gps_retention_ms, "verify")
    assert dlq == TopicPolicy(2, configured.kafka_dlq_retention_ms, "verify")
    # A dead letter must outlive the event it describes.
    assert dlq.retention_ms is not None and gps.retention_ms is not None
    assert dlq.retention_ms > gps.retention_ms


# ---------------------------------------------------------------- topic rules
def test_topic_spec_refuses_min_isr_above_replication_factor() -> None:
    with pytest.raises(ValueError, match="cannot exceed the replication factor"):
        TopicSpec("t", partitions=1, replication_factor=2, min_insync_replicas=3)


@pytest.mark.parametrize("retention", [0, -2])
def test_topic_spec_refuses_invalid_retention(retention: int) -> None:
    with pytest.raises(ValueError, match="retention_ms"):
        TopicSpec("t", partitions=1, replication_factor=1, retention_ms=retention)


def test_managed_configs_only_include_what_is_managed() -> None:
    assert TopicSpec("t", 1, 1).managed_configs() == {}
    assert TopicSpec("t", 1, 3, min_insync_replicas=2, retention_ms=-1).managed_configs() == {
        "min.insync.replicas": "2",
        "retention.ms": "-1",
    }


def test_durability_warnings() -> None:
    assert durability_warnings(TopicSpec("t", 1, 3, min_insync_replicas=2)) == []
    assert durability_warnings(TopicSpec("t", 1, 1, min_insync_replicas=1)) == []
    (weak,) = durability_warnings(TopicSpec("t", 1, 3, min_insync_replicas=1))
    assert "single replica" in weak
    (brittle,) = durability_warnings(TopicSpec("t", 1, 2, min_insync_replicas=2))
    assert "blocks every producer" in brittle


def test_policy_mode_is_validated() -> None:
    with pytest.raises(ValueError, match="mode must be one of"):
        TopicPolicy(mode="force")


# ------------------------------------------------------- one security posture
def _kafka_client_calls() -> list[tuple[Path, ast.Call]]:
    calls = []
    for path in sorted(APP_DIR.rglob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            name = getattr(node.func, "id", None) or getattr(node.func, "attr", None)
            if isinstance(name, str) and name.startswith("AIOKafka"):
                calls.append((path, node))
    return calls


def test_every_kafka_client_in_the_application_uses_the_shared_security_options() -> None:
    calls = _kafka_client_calls()
    # Producer (GPS, DLQ, DLQ replay), consumer (GPS, DLQ reader), admin.
    assert len(calls) >= 6
    offenders = []
    for path, call in calls:
        spreads = [
            kw.value
            for kw in call.keywords
            if kw.arg is None
            and isinstance(kw.value, ast.Call)
            and getattr(kw.value.func, "attr", None) == "client_kwargs"
        ]
        explicit = {kw.arg for kw in call.keywords if kw.arg is not None}
        overridden = explicit & {
            "security_protocol",
            "ssl_context",
            "sasl_mechanism",
            "sasl_plain_username",
            "sasl_plain_password",
        }
        if len(spreads) != 1 or overridden:
            offenders.append(f"{path.relative_to(APP_DIR.parent)}:{call.lineno}")
    assert offenders == []
