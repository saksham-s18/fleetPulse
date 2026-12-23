"""Least-privilege Kafka ACLs for every FleetPulse principal.

The rules are derived from settings (topic and group names), so they always
match what the processes actually do:

==================  ==========================================================
role                needs
==================  ==========================================================
api                 Write GPS topic; Read both DLQ topics (group-less DLQ
                    inspection reader)
gps-worker          Read GPS topic in the GPS group; Write the GPS DLQ topic
evaluation-worker   Read GPS topic in the evaluation group; Write its DLQ topic
dlq-replay-worker   Read both DLQ topics (group-less); Write the GPS topic
topic-admin         Create topics and alter their configuration (provisioning)
keda                Describe the GPS topic and both consumer groups (lag)
==================  ==========================================================

Every role that touches a topic also gets Describe (metadata) and, for the
topics it verifies at startup, DescribeConfigs. With
``KAFKA_TOPIC_CONFIG_MODE=reconcile`` the runtime roles additionally need
Create and AlterConfigs on their own topics; ``verify`` (the staging and
production setting) keeps them out of topic administration entirely.

No role gets ``All``, Delete, Alter (ACL changes), ClusterAction or any
cluster-level permission. Idempotent producers need no cluster ACL on
Kafka >= 3.0 (KIP-679): Write on the topic implies IdempotentWrite.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Literal

if TYPE_CHECKING:  # pragma: no cover
    from app.core.config import Settings

ResourceType = Literal["topic", "group", "cluster"]
Operation = Literal["Read", "Write", "Create", "Describe", "DescribeConfigs", "AlterConfigs"]

ROLES: tuple[str, ...] = (
    "api",
    "gps-worker",
    "evaluation-worker",
    "dlq-replay-worker",
    "topic-admin",
    "keda",
)


@dataclass(frozen=True, order=True)
class AclRule:
    """ALLOW ``operation`` on one literal resource, from any host."""

    resource_type: ResourceType
    resource_name: str
    operation: Operation


def role_acls(settings: Settings, role: str) -> list[AclRule]:
    """The complete, minimal rule set for ``role`` (sorted, no duplicates)."""
    if role not in ROLES:
        raise ValueError(f"unknown role {role!r}; expected one of {', '.join(ROLES)}")
    gps = settings.kafka_gps_topic
    gps_dlq = settings.kafka_gps_dlq_topic
    eval_dlq = settings.kafka_evaluation_dlq_topic
    reconcile = settings.kafka_topic_config_mode == "reconcile"

    rules: set[AclRule] = set()

    def topic(name: str, *operations: Operation) -> None:
        rules.update(AclRule("topic", name, op) for op in ("Describe", *operations))

    def group(name: str, *operations: Operation) -> None:
        rules.update(AclRule("group", name, op) for op in operations)

    def startup_check(*names: str) -> None:
        # ensure_topic at startup: verify reads configs; reconcile may also
        # create the topic and apply safe changes.
        for name in names:
            topic(name, "DescribeConfigs", *(("Create", "AlterConfigs") if reconcile else ()))

    if role == "api":
        topic(gps, "Write")
        startup_check(gps)
        topic(gps_dlq, "Read")
        topic(eval_dlq, "Read")
    elif role == "gps-worker":
        topic(gps, "Read")
        group(settings.kafka_consumer_group_id, "Read")
        topic(gps_dlq, "Write")
        startup_check(gps, gps_dlq)
    elif role == "evaluation-worker":
        topic(gps, "Read")
        group(settings.kafka_evaluation_consumer_group_id, "Read")
        topic(eval_dlq, "Write")
        startup_check(gps, eval_dlq)
    elif role == "dlq-replay-worker":
        topic(gps_dlq, "Read")
        topic(eval_dlq, "Read")
        topic(gps, "Write")
    elif role == "topic-admin":
        for name in (gps, gps_dlq, eval_dlq):
            topic(name, "Create", "DescribeConfigs", "AlterConfigs")
    elif role == "keda":
        topic(gps)
        group(settings.kafka_consumer_group_id, "Describe")
        group(settings.kafka_evaluation_consumer_group_id, "Describe")
    return sorted(rules)


def _grouped(rules: Iterable[AclRule]) -> dict[tuple[str, str], list[str]]:
    grouped: dict[tuple[str, str], list[str]] = {}
    for rule in sorted(rules):
        grouped.setdefault((rule.resource_type, rule.resource_name), []).append(rule.operation)
    return grouped


def kafka_acls_arguments(principal: str, rules: Iterable[AclRule]) -> list[list[str]]:
    """``kafka-acls.sh`` arguments (after the connection options), one per resource."""
    commands = []
    for (resource_type, name), operations in _grouped(rules).items():
        command = ["--add", "--allow-principal", principal]
        command += [f"--{resource_type}", name, "--resource-pattern-type", "literal"]
        for operation in operations:
            command += ["--operation", operation]
        commands.append(command)
    return commands


def strimzi_acls(rules: Iterable[AclRule]) -> list[dict[str, object]]:
    """``KafkaUser.spec.authorization.acls`` entries (Strimzi, type ``simple``)."""
    return [
        {
            "resource": {"type": resource_type, "name": name, "patternType": "literal"},
            "operations": operations,
            "host": "*",
        }
        for (resource_type, name), operations in _grouped(rules).items()
    ]
