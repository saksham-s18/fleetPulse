"""Unit tests for topic planning, risk classification, provisioning and ACLs.

The fake admin speaks the real response shapes; the same behaviour is checked
against real brokers in tests/integration/test_kafka_durability.py and
test_kafka_acls.py (marker ``kafka_secure``).
"""

from __future__ import annotations

import json
from collections.abc import Iterator
from typing import Any

import pytest
from aiokafka.errors import TopicAlreadyExistsError

from app.core.config import Settings
from app.infrastructure import kafka_topics
from app.infrastructure.kafka_acls import (
    ROLES,
    AclRule,
    kafka_acls_arguments,
    role_acls,
    strimzi_acls,
)
from app.infrastructure.kafka_topics import (
    ChangeRisk,
    TopicApprovalRequiredError,
    TopicConfigurationError,
    TopicOutcome,
    classify_change,
    ensure_topic,
)
from app.workers import kafka_topic_admin
from tests.kafka_admin_fake import FakeAdmin

DAY = 86_400_000


@pytest.fixture(autouse=True)
def fake_admin(monkeypatch: pytest.MonkeyPatch) -> Iterator[type[FakeAdmin]]:
    FakeAdmin.reset()
    monkeypatch.setattr(kafka_topics, "AIOKafkaAdminClient", FakeAdmin)
    yield FakeAdmin
    FakeAdmin.reset()


def settings(**overrides: Any) -> Settings:
    values: dict[str, Any] = {"_env_file": None}
    values.update(overrides)
    return Settings(**values)


async def ensure(mode: str = "reconcile", **overrides: Any) -> TopicOutcome:
    options: dict[str, Any] = {
        "bootstrap_servers": "broker:9092",
        "topic": "t",
        "partitions": 1,
        "replication_factor": 1,
        "min_insync_replicas": 1,
        "retention_ms": 7 * DAY,
        "mode": mode,
    }
    options.update(overrides)
    return await ensure_topic(**options)


# ---------------------------------------------- creation is visible everywhere
@pytest.fixture
def fast_visibility(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(kafka_topics, "TOPIC_VISIBILITY_POLL_SECONDS", 0.0)


@pytest.mark.asyncio
async def test_losing_a_creation_race_waits_until_the_brokers_know_the_topic(
    fake_admin: type[FakeAdmin], fast_visibility: None
) -> None:
    # The controller refuses the duplicate at once, the brokers learn of it later.
    fake_admin.brokers = 3
    fake_admin.create_error = TopicAlreadyExistsError()
    fake_admin.metadata_lag = {0: 4, 1: 1, 2: 3}

    assert await ensure() is TopicOutcome.UNCHANGED
    assert fake_admin.metadata_lag == {0: 0, 1: 0, 2: 0}


@pytest.mark.asyncio
async def test_the_creator_returns_only_when_every_broker_knows_the_topic(
    fake_admin: type[FakeAdmin], fast_visibility: None
) -> None:
    fake_admin.brokers = 3
    fake_admin.metadata_lag = {1: 2, 2: 5}

    assert await ensure() is TopicOutcome.CREATED
    assert fake_admin.metadata_lag == {1: 0, 2: 0}


@pytest.mark.asyncio
async def test_a_new_topic_is_ready_only_with_a_leader_for_every_partition(
    fake_admin: type[FakeAdmin], fast_visibility: None
) -> None:
    fake_admin.leaderless = 3

    assert await ensure(partitions=2) is TopicOutcome.CREATED
    assert fake_admin.leaderless == 0


@pytest.mark.asyncio
async def test_a_broker_that_is_down_does_not_block_topic_creation(
    fake_admin: type[FakeAdmin], fast_visibility: None
) -> None:
    fake_admin.brokers = 3
    fake_admin.unreachable = {2}

    assert await ensure() is TopicOutcome.CREATED


@pytest.mark.asyncio
async def test_a_broker_that_dies_during_the_check_does_not_fail_a_finished_creation(
    fake_admin: type[FakeAdmin], fast_visibility: None
) -> None:
    """The client asks a random broker for the cluster, possibly the dead one."""
    fake_admin.brokers = 3
    fake_admin.cluster_errors = 2

    assert await ensure() is TopicOutcome.CREATED
    assert fake_admin.cluster_errors == 0


@pytest.mark.asyncio
async def test_a_cluster_that_stops_answering_ends_the_wait(
    fake_admin: type[FakeAdmin], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(kafka_topics, "TOPIC_VISIBILITY_POLL_SECONDS", 0.001)
    monkeypatch.setattr(kafka_topics, "TOPIC_VISIBILITY_TIMEOUT_SECONDS", 0.05)
    fake_admin.cluster_errors = 10**9

    with pytest.raises(TopicConfigurationError, match="no broker answered"):
        await ensure()


@pytest.mark.asyncio
async def test_waiting_for_a_new_topic_is_bounded(
    fake_admin: type[FakeAdmin], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(kafka_topics, "TOPIC_VISIBILITY_POLL_SECONDS", 0.001)
    monkeypatch.setattr(kafka_topics, "TOPIC_VISIBILITY_TIMEOUT_SECONDS", 0.05)
    fake_admin.brokers = 2
    fake_admin.metadata_lag = {1: 10**9}

    with pytest.raises(TopicConfigurationError, match="not known to every broker"):
        await ensure()


@pytest.mark.asyncio
async def test_a_race_lost_to_another_shape_is_still_refused(
    fake_admin: type[FakeAdmin], fast_visibility: None
) -> None:
    fake_admin.metadata_lag = {0: 1}  # the first look says "missing"
    fake_admin.existing_topics["t"] = (6, 1)
    fake_admin.create_error = TopicAlreadyExistsError()

    with pytest.raises(TopicConfigurationError, match="6 partitions"):
        await ensure()


# ------------------------------------------------------------ classification
@pytest.mark.parametrize(
    ("key", "current", "desired", "risk"),
    [
        ("retention.ms", "2592000000", "604800000", ChangeRisk.DATA_LOSS),
        ("retention.ms", "-1", "604800000", ChangeRisk.DATA_LOSS),  # forever -> finite
        ("retention.ms", "604800000", "2592000000", ChangeRisk.SAFE),
        ("retention.ms", "604800000", "-1", ChangeRisk.SAFE),
        ("min.insync.replicas", "2", "1", ChangeRisk.DATA_LOSS),
        ("min.insync.replicas", "1", "2", ChangeRisk.AVAILABILITY),
        ("retention.ms", None, "604800000", ChangeRisk.DATA_LOSS),  # unknown: assume worst
        ("retention.ms", "garbage", "604800000", ChangeRisk.DATA_LOSS),
        ("cleanup.policy", "delete", "compact", ChangeRisk.DATA_LOSS),
    ],
)
def test_changes_are_classified_by_their_worst_outcome(
    key: str, current: str | None, desired: str, risk: ChangeRisk
) -> None:
    assert classify_change(key, current, desired).risk is risk


# ------------------------------------------------------------------ runtime
@pytest.mark.asyncio
async def test_verify_never_creates_a_missing_topic(fake_admin: type[FakeAdmin]) -> None:
    with pytest.raises(TopicConfigurationError, match="never creates topics"):
        await ensure("verify")
    assert "t" not in fake_admin.existing_topics
    assert all(not admin.created for admin in fake_admin.instances)


@pytest.mark.asyncio
async def test_verify_accepts_a_matching_topic_without_altering(
    fake_admin: type[FakeAdmin],
) -> None:
    fake_admin.existing_topics["t"] = (1, 1)
    fake_admin.topic_configs["t"] = {"min.insync.replicas": "1", "retention.ms": str(7 * DAY)}
    assert await ensure("verify") is TopicOutcome.UNCHANGED
    assert all(not admin.altered for admin in fake_admin.instances)


@pytest.mark.asyncio
async def test_verify_refuses_even_safe_drift(fake_admin: type[FakeAdmin]) -> None:
    fake_admin.existing_topics["t"] = (1, 1)
    fake_admin.topic_configs["t"] = {"min.insync.replicas": "1", "retention.ms": str(DAY)}
    with pytest.raises(TopicConfigurationError, match="verify never changes topics"):
        await ensure("verify")
    assert all(not admin.altered for admin in fake_admin.instances)


@pytest.mark.asyncio
async def test_reconcile_refuses_a_retention_reduction_and_changes_nothing(
    fake_admin: type[FakeAdmin],
) -> None:
    fake_admin.existing_topics["t"] = (1, 1)
    # 30 days today; the desired 7 days would delete 23 days of records.
    fake_admin.topic_configs["t"] = {"retention.ms": str(30 * DAY), "max.message.bytes": "9"}
    with pytest.raises(TopicApprovalRequiredError, match="--approve-data-loss t"):
        await ensure("reconcile")
    assert fake_admin.topic_configs["t"] == {
        "retention.ms": str(30 * DAY),
        "max.message.bytes": "9",
    }
    assert all(not admin.altered for admin in fake_admin.instances)


@pytest.mark.asyncio
async def test_reconcile_refuses_a_lower_min_insync_replicas(fake_admin: type[FakeAdmin]) -> None:
    fake_admin.existing_topics["t"] = (1, 3)
    fake_admin.topic_configs["t"] = {"min.insync.replicas": "2", "retention.ms": str(7 * DAY)}
    with pytest.raises(TopicApprovalRequiredError, match="fewer replicas"):
        await ensure("reconcile", replication_factor=3, min_insync_replicas=1)
    assert fake_admin.topic_configs["t"]["min.insync.replicas"] == "2"


@pytest.mark.asyncio
async def test_reconcile_applies_safe_changes_and_keeps_foreign_overrides(
    fake_admin: type[FakeAdmin],
) -> None:
    fake_admin.existing_topics["t"] = (1, 3)
    fake_admin.topic_configs["t"] = {"retention.ms": str(DAY), "max.message.bytes": "9"}
    outcome = await ensure("reconcile", replication_factor=3, min_insync_replicas=2)
    assert outcome is TopicOutcome.RECONCILED
    assert fake_admin.topic_configs["t"] == {
        "retention.ms": str(7 * DAY),
        "min.insync.replicas": "2",
        "max.message.bytes": "9",
    }


@pytest.mark.asyncio
async def test_a_change_is_finished_when_every_broker_has_heard_of_it(
    fake_admin: type[FakeAdmin], fast_visibility: None
) -> None:
    # The controller confirms the change at once, the brokers learn of it later.
    fake_admin.brokers = 3
    fake_admin.existing_topics["t"] = (1, 1)
    fake_admin.topic_configs["t"] = {"retention.ms": str(DAY)}
    fake_admin.config_lag = {0: 4, 1: 1, 2: 3}

    assert await ensure("reconcile") is TopicOutcome.RECONCILED
    assert fake_admin.config_lag == {0: 0, 1: 0, 2: 0}


@pytest.mark.asyncio
async def test_a_dead_broker_does_not_hold_up_a_change(
    fake_admin: type[FakeAdmin], fast_visibility: None
) -> None:
    fake_admin.brokers = 3
    fake_admin.unreachable = {2}
    fake_admin.existing_topics["t"] = (1, 1)
    fake_admin.topic_configs["t"] = {"retention.ms": str(DAY)}

    assert await ensure("reconcile") is TopicOutcome.RECONCILED


@pytest.mark.asyncio
async def test_a_change_that_never_shows_is_an_error(
    fake_admin: type[FakeAdmin], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(kafka_topics, "TOPIC_VISIBILITY_POLL_SECONDS", 0.001)
    monkeypatch.setattr(kafka_topics, "TOPIC_VISIBILITY_TIMEOUT_SECONDS", 0.05)
    fake_admin.existing_topics["t"] = (1, 1)
    fake_admin.topic_configs["t"] = {"retention.ms": str(DAY)}
    fake_admin.ignored_configs = {"retention.ms"}

    with pytest.raises(TopicConfigurationError, match=r"did not accept retention\.ms"):
        await ensure("reconcile", retention_ms=8 * DAY)


@pytest.mark.asyncio
async def test_shape_mismatch_is_refused_before_any_config_change(
    fake_admin: type[FakeAdmin],
) -> None:
    fake_admin.existing_topics["t"] = (2, 1)
    fake_admin.topic_configs["t"] = {"retention.ms": str(DAY)}
    with pytest.raises(TopicConfigurationError, match="2 partitions"):
        await ensure("reconcile")
    assert fake_admin.topic_configs["t"] == {"retention.ms": str(DAY)}


# -------------------------------------------------------------- provisioning
@pytest.mark.asyncio
async def test_plan_is_read_only_and_reports_every_topic(fake_admin: type[FakeAdmin]) -> None:
    configured = settings()
    fake_admin.existing_topics[configured.kafka_gps_topic] = (3, 1)
    fake_admin.topic_configs[configured.kafka_gps_topic] = {"retention.ms": str(30 * DAY)}

    code, report = await kafka_topic_admin.run_topics(configured, apply=False, approved=set())

    assert code == kafka_topic_admin.EXIT_OK
    topics = {item["topic"]: item for item in report["topics"]}
    assert set(topics) == {
        configured.kafka_gps_topic,
        configured.kafka_gps_dlq_topic,
        configured.kafka_evaluation_dlq_topic,
    }
    gps = topics[configured.kafka_gps_topic]
    assert [c["risk"] for c in gps["changes"] if c["key"] == "retention.ms"] == ["data-loss"]
    assert topics[configured.kafka_gps_dlq_topic]["exists"] is False
    assert all(not admin.created and not admin.altered for admin in fake_admin.instances)

    check, _ = await kafka_topic_admin.run_topics(
        configured, apply=False, approved=set(), check=True
    )
    assert check == kafka_topic_admin.EXIT_APPROVAL_REQUIRED


@pytest.mark.asyncio
async def test_apply_creates_topics_but_needs_approval_per_topic_for_data_loss(
    fake_admin: type[FakeAdmin],
) -> None:
    configured = settings()
    gps = configured.kafka_gps_topic
    fake_admin.existing_topics[gps] = (3, 1)
    fake_admin.topic_configs[gps] = {"retention.ms": str(30 * DAY)}

    code, report = await kafka_topic_admin.run_topics(configured, apply=True, approved=set())
    assert code == kafka_topic_admin.EXIT_APPROVAL_REQUIRED
    assert report["results"][gps] == "approval_required"
    assert report["results"][configured.kafka_gps_dlq_topic] == "created"
    assert report["results"][configured.kafka_evaluation_dlq_topic] == "created"
    assert fake_admin.topic_configs[gps] == {"retention.ms": str(30 * DAY)}

    code, report = await kafka_topic_admin.run_topics(configured, apply=True, approved={gps})
    assert code == kafka_topic_admin.EXIT_OK
    assert report["results"][gps] == "reconciled"
    assert fake_admin.topic_configs[gps]["retention.ms"] == str(configured.kafka_gps_retention_ms)


@pytest.mark.asyncio
async def test_approval_for_an_unknown_topic_is_a_usage_error() -> None:
    code, report = await kafka_topic_admin.run_topics(
        settings(), apply=True, approved={"typo.topic"}
    )
    assert code == kafka_topic_admin.EXIT_USAGE
    assert "typo.topic" in report["error"]


# ---------------------------------------------------------------------- ACLs
def test_no_role_gets_administrative_or_cluster_permissions() -> None:
    configured = settings(kafka_topic_config_mode="verify")
    for role in ROLES:
        for rule in role_acls(configured, role):
            assert rule.resource_type != "cluster", (role, rule)
            assert rule.operation not in ("All", "Delete", "Alter", "ClusterAction"), (role, rule)
            assert rule.resource_name != "*", (role, rule)


def test_runtime_roles_cannot_create_or_alter_topics_in_verify_mode() -> None:
    configured = settings(kafka_topic_config_mode="verify")
    for role in ("api", "gps-worker", "evaluation-worker", "dlq-replay-worker", "keda"):
        operations = {rule.operation for rule in role_acls(configured, role)}
        assert not operations & {"Create", "AlterConfigs"}, role
    admin_ops = {rule.operation for rule in role_acls(configured, "topic-admin")}
    assert {"Create", "AlterConfigs"} <= admin_ops
    assert not admin_ops & {"Read", "Write"}


def test_reconcile_mode_adds_create_and_alter_only_on_own_topics() -> None:
    configured = settings(kafka_topic_config_mode="reconcile")
    rules = role_acls(configured, "gps-worker")
    creatable = {r.resource_name for r in rules if r.operation in ("Create", "AlterConfigs")}
    assert creatable == {configured.kafka_gps_topic, configured.kafka_gps_dlq_topic}


def test_each_role_has_exactly_the_data_access_it_needs() -> None:
    s = settings(kafka_topic_config_mode="verify")
    gps, gdlq, edlq = s.kafka_gps_topic, s.kafka_gps_dlq_topic, s.kafka_evaluation_dlq_topic

    def access(role: str) -> set[tuple[str, str]]:
        return {
            (r.resource_name, r.operation)
            for r in role_acls(s, role)
            if r.operation in ("Read", "Write")
        }

    assert access("api") == {(gps, "Write"), (gdlq, "Read"), (edlq, "Read")}
    assert access("gps-worker") == {
        (gps, "Read"),
        (s.kafka_consumer_group_id, "Read"),
        (gdlq, "Write"),
    }
    assert access("evaluation-worker") == {
        (gps, "Read"),
        (s.kafka_evaluation_consumer_group_id, "Read"),
        (edlq, "Write"),
    }
    assert access("dlq-replay-worker") == {(gdlq, "Read"), (edlq, "Read"), (gps, "Write")}
    assert access("keda") == set()


def test_acl_renderings() -> None:
    rules = [AclRule("topic", "gps.events", "Read"), AclRule("topic", "gps.events", "Describe")]
    assert kafka_acls_arguments("User:w", rules) == [
        [
            "--add",
            "--allow-principal",
            "User:w",
            "--topic",
            "gps.events",
            "--resource-pattern-type",
            "literal",
            "--operation",
            "Describe",
            "--operation",
            "Read",
        ]
    ]
    assert strimzi_acls(rules) == [
        {
            "resource": {"type": "topic", "name": "gps.events", "patternType": "literal"},
            "operations": ["Describe", "Read"],
            "host": "*",
        }
    ]


def test_cli_prints_acls_without_connecting(capsys: pytest.CaptureFixture[str]) -> None:
    assert (
        kafka_topic_admin.main(["acls", "--role", "keda", "--principal", "User:keda", "--format",
                                "strimzi"])
        == 0
    )  # fmt: skip
    document = json.loads(capsys.readouterr().out)
    assert document["authorization"]["type"] == "simple"
    assert kafka_topic_admin.main(["acls", "--role", "keda", "--principal", "keda"]) == 2


def test_unknown_role_is_refused() -> None:
    with pytest.raises(ValueError, match="unknown role"):
        role_acls(settings(), "superuser")
