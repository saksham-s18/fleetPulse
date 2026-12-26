"""Kafka topic provisioning, verification and safe reconciliation.

Every process that produces to or consumes from a topic calls
:func:`ensure_topic` at startup with the topic's full durability contract:

* partition count and replication factor - fixed after creation. A mismatch
  is always an error: growing partitions would re-map vehicle keys (breaking
  per-vehicle ordering) and changing the replication factor needs a
  reassignment, so neither is done implicitly.
* ``min.insync.replicas`` and ``retention.ms`` - topic-level configs managed
  explicitly. Every difference is first *planned* (read-only) and classified:

  - ``safe``: no data or durability is lost (e.g. longer retention).
  - ``availability``: a higher ``min.insync.replicas``; writes are refused
    sooner when replicas are missing, nothing is lost.
  - ``data-loss``: shorter retention (records older than the new limit are
    deleted by the broker) or a lower ``min.insync.replicas`` (acknowledged
    writes may then exist on fewer replicas). Never applied without an
    explicit, per-topic operator approval (:mod:`app.workers.kafka_topic_admin`).

Modes (``KAFKA_TOPIC_CONFIG_MODE``) for long-running processes:

* ``verify`` (staging/production): describe only. A missing topic, a shape
  mismatch or any configuration difference stops the process. Runtime
  principals need only Describe/DescribeConfigs, never Create or Alter.
  Topics are provisioned separately (``python -m app.workers.kafka_topic_admin
  apply``, the Helm topic-provisioning Job, or Strimzi ``KafkaTopic``).
* ``reconcile`` (local development): create a missing topic and apply
  ``safe``/``availability`` changes; ``data-loss`` changes are refused and
  nothing is altered.

The admin API in aiokafka only offers the non-incremental ``AlterConfigs``
request, which *replaces* every topic-level override. Reconciliation therefore
re-sends all existing dynamic topic overrides together with the managed keys,
so settings owned by someone else (``max.message.bytes``, ...) survive.

``create_topics`` reports per-topic failures in its response instead of
raising, so each topic error code is checked here; a failed creation is never
reported as success. A creation is finished only when every reachable broker
serves the topic (:func:`_wait_until_visible`), whoever created it: any number of
processes may start at the same time. A configuration change is finished only
when every reachable broker reports it (:func:`_wait_until_configured`).
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Iterable
from dataclasses import dataclass, field
from enum import StrEnum
from typing import TYPE_CHECKING, Any, Literal

from aiokafka.admin import AIOKafkaAdminClient, NewTopic
from aiokafka.admin.config_resource import ConfigResource, ConfigResourceType
from aiokafka.errors import KafkaError, TopicAlreadyExistsError
from aiokafka.protocol.admin import DescribeConfigsRequest
from aiokafka.protocol.metadata import MetadataRequest

from app.infrastructure.kafka_security import PLAINTEXT, KafkaSecurity
from app.observability.metrics import KAFKA_TOPIC_CHECKS

if TYPE_CHECKING:  # pragma: no cover
    from app.core.config import Settings

logger = logging.getLogger(__name__)

TopicConfigMode = Literal["reconcile", "verify"]
TOPIC_CONFIG_MODES: tuple[str, ...] = ("reconcile", "verify")

#: How long a topic that was just created or changed may take to reach every broker.
TOPIC_VISIBILITY_TIMEOUT_SECONDS = 60.0
TOPIC_VISIBILITY_POLL_SECONDS = 0.1

MIN_INSYNC_REPLICAS = "min.insync.replicas"
RETENTION_MS = "retention.ms"

# Kafka protocol error codes / config sources used below.
_NO_ERROR = 0
_UNKNOWN_TOPIC_OR_PARTITION = 3
_TOPIC_AUTHORIZATION_FAILED = 29
_CLUSTER_AUTHORIZATION_FAILED = 31
_TOPIC_ALREADY_EXISTS = 36
_DYNAMIC_TOPIC_CONFIG = 1
_AUTHORIZATION_ERRORS = {
    _TOPIC_AUTHORIZATION_FAILED: "TOPIC_AUTHORIZATION_FAILED",
    _CLUSTER_AUTHORIZATION_FAILED: "CLUSTER_AUTHORIZATION_FAILED",
}


class TopicConfigurationError(KafkaError):  # type: ignore[misc]
    """A topic cannot be created, or exists with an incompatible configuration.

    A ``KafkaError`` subclass so every caller that already translates broker
    failures into its own domain error also handles this one.
    """

    retriable = False


class TopicApprovalRequiredError(TopicConfigurationError):
    """A change would risk data loss and was not explicitly approved."""


class TopicOutcome(StrEnum):
    CREATED = "created"
    UNCHANGED = "unchanged"
    RECONCILED = "reconciled"


class ChangeRisk(StrEnum):
    SAFE = "safe"
    AVAILABILITY = "availability"
    DATA_LOSS = "data-loss"


@dataclass(frozen=True)
class ConfigChange:
    key: str
    current: str | None
    desired: str
    risk: ChangeRisk
    reason: str

    def describe(self) -> str:
        return f"{self.key}={self.current} -> {self.desired} [{self.risk.value}: {self.reason}]"


@dataclass(frozen=True)
class TopicPlan:
    """What :func:`ensure_topic` would do to one topic. Building it changes nothing."""

    spec: TopicSpec
    exists: bool
    shape_problems: tuple[str, ...] = ()
    changes: tuple[ConfigChange, ...] = ()
    #: All existing dynamic overrides (needed to re-send them on AlterConfigs).
    overrides: dict[str, str | None] = field(default_factory=dict)

    @property
    def data_loss_changes(self) -> tuple[ConfigChange, ...]:
        return tuple(c for c in self.changes if c.risk is ChangeRisk.DATA_LOSS)

    @property
    def in_sync(self) -> bool:
        return self.exists and not self.shape_problems and not self.changes

    def describe(self) -> str:
        if not self.exists:
            configs = self.spec.managed_configs()
            return (
                f"topic {self.spec.name}: missing - would create with "
                f"{self.spec.partitions} partitions, replication factor "
                f"{self.spec.replication_factor}"
                + (", " + ", ".join(f"{k}={v}" for k, v in configs.items()) if configs else "")
            )
        if self.in_sync:
            return f"topic {self.spec.name}: in sync"
        parts = list(self.shape_problems) + [change.describe() for change in self.changes]
        return f"topic {self.spec.name}: " + "; ".join(parts)


@dataclass(frozen=True)
class TopicSpec:
    """The complete durability contract of one topic."""

    name: str
    partitions: int
    replication_factor: int
    #: ``None`` leaves the broker default untouched (only for ad-hoc tooling).
    min_insync_replicas: int | None = None
    #: ``None`` leaves the broker default untouched; -1 keeps data forever.
    retention_ms: int | None = None

    def __post_init__(self) -> None:
        if not self.name:
            raise ValueError("topic must not be empty")
        if self.partitions < 1:
            raise ValueError("partitions must be at least 1")
        if self.replication_factor < 1:
            raise ValueError("replication_factor must be at least 1")
        if self.min_insync_replicas is not None:
            if self.min_insync_replicas < 1:
                raise ValueError("min_insync_replicas must be at least 1")
            if self.min_insync_replicas > self.replication_factor:
                # Every acks=all write would fail with NOT_ENOUGH_REPLICAS.
                raise ValueError(
                    f"min_insync_replicas ({self.min_insync_replicas}) cannot exceed the "
                    f"replication factor ({self.replication_factor}) of topic {self.name}"
                )
        if self.retention_ms is not None and self.retention_ms != -1 and self.retention_ms < 1:
            raise ValueError("retention_ms must be positive, or -1 for unlimited")

    def managed_configs(self) -> dict[str, str]:
        configs: dict[str, str] = {}
        if self.min_insync_replicas is not None:
            configs[MIN_INSYNC_REPLICAS] = str(self.min_insync_replicas)
        if self.retention_ms is not None:
            configs[RETENTION_MS] = str(self.retention_ms)
        return configs


@dataclass(frozen=True)
class TopicPolicy:
    """Topic-level durability settings a client applies when it ensures a topic."""

    min_insync_replicas: int | None = None
    retention_ms: int | None = None
    mode: str = "reconcile"

    def __post_init__(self) -> None:
        if self.mode not in TOPIC_CONFIG_MODES:
            raise ValueError(f"mode must be one of {', '.join(TOPIC_CONFIG_MODES)}")


#: Ad-hoc tooling and tests: create with broker defaults, never alter.
UNMANAGED = TopicPolicy()


def gps_topic_policy(settings: Settings) -> TopicPolicy:
    return TopicPolicy(
        min_insync_replicas=settings.kafka_min_insync_replicas,
        retention_ms=settings.kafka_gps_retention_ms,
        mode=settings.kafka_topic_config_mode,
    )


def dlq_topic_policy(settings: Settings) -> TopicPolicy:
    return TopicPolicy(
        min_insync_replicas=settings.kafka_min_insync_replicas,
        retention_ms=settings.kafka_dlq_retention_ms,
        mode=settings.kafka_topic_config_mode,
    )


def _as_object(response: Any) -> Any:
    """aiokafka returns protocol ``Response`` objects; tests may pass dicts."""
    return response.to_object() if hasattr(response, "to_object") else response


def durability_warnings(spec: TopicSpec) -> list[str]:
    """Human-readable warnings for legal but risky durability settings."""
    warnings: list[str] = []
    rf, isr = spec.replication_factor, spec.min_insync_replicas
    if rf > 1 and isr == 1:
        warnings.append(
            f"topic {spec.name}: replication factor {rf} with min.insync.replicas=1 - an "
            "acknowledged write may exist on a single replica only"
        )
    if rf > 1 and isr is not None and isr >= rf:
        warnings.append(
            f"topic {spec.name}: min.insync.replicas={isr} equals the replication factor - "
            "losing any one replica blocks every producer"
        )
    return warnings


def classify_change(key: str, current: str | None, desired: str) -> ConfigChange:
    """Classify moving ``key`` from ``current`` to ``desired`` by its worst outcome."""

    def number(value: str | None) -> float | None:
        try:
            parsed = int(value) if value is not None else None
        except ValueError:
            return None
        if parsed is None:
            return None
        # retention.ms=-1 keeps data forever.
        return float("inf") if key == RETENTION_MS and parsed < 0 else float(parsed)

    old, new = number(current), number(desired)
    if old is None or new is None:
        return ConfigChange(
            key, current, desired, ChangeRisk.DATA_LOSS, "current value unknown or not numeric"
        )
    if key == RETENTION_MS:
        if new < old:
            return ConfigChange(
                key,
                current,
                desired,
                ChangeRisk.DATA_LOSS,
                "shorter retention: the broker deletes records older than the new limit",
            )
        return ConfigChange(key, current, desired, ChangeRisk.SAFE, "longer retention")
    if key == MIN_INSYNC_REPLICAS:
        if new < old:
            return ConfigChange(
                key,
                current,
                desired,
                ChangeRisk.DATA_LOSS,
                "fewer replicas must hold an acknowledged write",
            )
        return ConfigChange(
            key,
            current,
            desired,
            ChangeRisk.AVAILABILITY,
            "more replicas must be in sync; writes are refused sooner",
        )
    return ConfigChange(key, current, desired, ChangeRisk.DATA_LOSS, "unclassified setting")


async def ensure_topic(
    *,
    bootstrap_servers: str,
    topic: str,
    partitions: int,
    replication_factor: int,
    client_id: str = "fleetpulse-kafka-admin",
    security: KafkaSecurity | None = None,
    min_insync_replicas: int | None = None,
    retention_ms: int | None = None,
    mode: str = "reconcile",
    policy: TopicPolicy | None = None,
) -> TopicOutcome:
    """Verify ``topic``, or create it / apply safe changes in ``reconcile`` mode.

    ``policy`` (when given) supplies ``min_insync_replicas``, ``retention_ms``
    and ``mode`` together and takes precedence over the individual arguments.
    Data-loss changes are never applied here (see :func:`apply_plan`).
    """
    if policy is not None:
        min_insync_replicas = policy.min_insync_replicas
        retention_ms = policy.retention_ms
        mode = policy.mode
    if not bootstrap_servers:
        raise ValueError("bootstrap_servers must not be empty")
    if mode not in TOPIC_CONFIG_MODES:
        raise ValueError(f"mode must be one of {', '.join(TOPIC_CONFIG_MODES)}")
    spec = TopicSpec(
        name=topic,
        partitions=partitions,
        replication_factor=replication_factor,
        min_insync_replicas=min_insync_replicas,
        retention_ms=retention_ms,
    )
    for warning in durability_warnings(spec):
        logger.warning("Kafka durability: %s", warning)

    admin = admin_client(bootstrap_servers, security, client_id)
    try:
        await admin.start()
        plan = await plan_topic(admin, spec)
        if mode == "verify":
            outcome = _verified(plan)
        else:
            outcome = await apply_plan(admin, plan, create=True, approve_data_loss=False)
    except TopicConfigurationError:
        KAFKA_TOPIC_CHECKS.labels(outcome="mismatch").inc()
        raise
    except BaseException:
        KAFKA_TOPIC_CHECKS.labels(outcome="error").inc()
        raise
    finally:
        await admin.close()
    KAFKA_TOPIC_CHECKS.labels(outcome=outcome.value).inc()
    return outcome


def admin_client(
    bootstrap_servers: str, security: KafkaSecurity | None, client_id: str
) -> AIOKafkaAdminClient:
    return AIOKafkaAdminClient(
        bootstrap_servers=bootstrap_servers,
        client_id=client_id,
        **(security or PLAINTEXT).client_kwargs(),
    )


def _verified(plan: TopicPlan) -> TopicOutcome:
    name = plan.spec.name
    if not plan.exists:
        raise TopicConfigurationError(
            f"topic {name} does not exist; KAFKA_TOPIC_CONFIG_MODE=verify never creates topics: "
            "provision it first (python -m app.workers.kafka_topic_admin apply)"
        )
    if plan.shape_problems or plan.changes:
        raise TopicConfigurationError(
            f"{plan.describe()}; KAFKA_TOPIC_CONFIG_MODE=verify never changes topics"
        )
    return TopicOutcome.UNCHANGED


async def plan_topic(admin: Any, spec: TopicSpec) -> TopicPlan:
    """Describe ``spec.name`` and compute the changes needed. Read-only."""
    existing = await _describe_topic(admin, spec.name)
    if existing is None:
        return TopicPlan(spec=spec, exists=False)
    shape = tuple(_shape_problems(spec, existing))
    desired = spec.managed_configs()
    if not desired:
        return TopicPlan(spec=spec, exists=True, shape_problems=shape)
    current = await _describe_configs(admin, spec.name)
    changes = tuple(
        classify_change(key, current[key].value if key in current else None, value)
        for key, value in desired.items()
        if key not in current or current[key].value != value
    )
    overrides = {
        key: entry.value
        for key, entry in current.items()
        if entry.source == _DYNAMIC_TOPIC_CONFIG and key not in desired
    }
    return TopicPlan(
        spec=spec, exists=True, shape_problems=shape, changes=changes, overrides=overrides
    )


async def apply_plan(
    admin: Any, plan: TopicPlan, *, create: bool, approve_data_loss: bool
) -> TopicOutcome:
    """Carry out ``plan``: create the topic and/or apply its config changes.

    Refuses (and changes nothing) on a shape mismatch, or when the plan holds
    a data-loss change that was not approved.
    """
    spec = plan.spec
    if not plan.exists:
        if not create:
            raise TopicConfigurationError(f"topic {spec.name} does not exist")
        if await _create(admin, spec):
            logger.info(
                "Created Kafka topic %s (%d partitions, replication factor %d, %s)",
                spec.name,
                spec.partitions,
                spec.replication_factor,
                ", ".join(f"{k}={v}" for k, v in spec.managed_configs().items()) or "defaults",
            )
            await _wait_until_visible(admin, spec.name)
            return TopicOutcome.CREATED
        # Lost a creation race with another process: check what it created.
        await _wait_until_visible(admin, spec.name)
        plan = await plan_topic(admin, spec)
        if not plan.exists:  # pragma: no cover - deleted again in between
            raise TopicConfigurationError(f"topic {spec.name} vanished while being created")
        return await apply_plan(admin, plan, create=False, approve_data_loss=approve_data_loss)

    if plan.shape_problems:
        raise TopicConfigurationError(
            f"topic {spec.name} exists with " + " and ".join(plan.shape_problems) + "; "
            "partitions and replication factor are never changed automatically "
            "(see README, Kafka durability)"
        )
    if not plan.changes:
        return TopicOutcome.UNCHANGED
    risky = plan.data_loss_changes
    if risky and not approve_data_loss:
        raise TopicApprovalRequiredError(
            f"topic {spec.name}: "
            + "; ".join(change.describe() for change in risky)
            + "; nothing was changed. Data-loss changes need explicit operator approval: "
            f"python -m app.workers.kafka_topic_admin apply --approve-data-loss {spec.name}"
        )
    hidden = [key for key, value in plan.overrides.items() if value is None]
    if hidden:
        # AlterConfigs replaces all overrides: a value the broker will not reveal
        # cannot be re-sent, so refuse rather than silently drop it.
        raise TopicConfigurationError(
            f"topic {spec.name} has sensitive overrides ({', '.join(sorted(hidden))}) that "
            "cannot be preserved; reconcile it manually"
        )
    desired = spec.managed_configs()
    full = {k: v for k, v in plan.overrides.items() if v is not None} | desired
    responses = await admin.alter_configs(
        [ConfigResource(ConfigResourceType.TOPIC, spec.name, configs=full)]
    )
    for response in responses:
        for resource in _as_object(response).get("resources", []):
            code = resource.get("error_code", _NO_ERROR)
            if code != _NO_ERROR:
                raise TopicConfigurationError(
                    f"updating topic {spec.name} failed with {_error_name(code)}: "
                    f"{resource.get('error_message') or 'no message'}"
                )
    await _wait_until_configured(admin, spec.name, full)
    logger.warning(
        "Reconciled Kafka topic %s: %s",
        spec.name,
        "; ".join(change.describe() for change in plan.changes),
    )
    return TopicOutcome.RECONCILED


def _error_name(code: int) -> str:
    name = _AUTHORIZATION_ERRORS.get(code)
    return f"Kafka error {code} ({name})" if name else f"Kafka error {code}"


async def _describe_topic(admin: Any, name: str) -> dict[str, Any] | None:
    described = await admin.describe_topics([name])
    entry = next((item for item in described if item.get("topic") == name), None)
    if entry is None:
        raise TopicConfigurationError(f"the broker did not describe topic {name}")
    code = entry.get("error_code", _NO_ERROR)
    if code == _UNKNOWN_TOPIC_OR_PARTITION:
        return None
    if code != _NO_ERROR:
        raise TopicConfigurationError(f"describing topic {name} failed with {_error_name(code)}")
    return dict(entry)


async def _create(admin: Any, spec: TopicSpec) -> bool:
    """Create the topic; False when another process created it first."""
    cluster = await admin.describe_cluster()
    brokers = len(cluster.get("brokers") or [])
    if brokers and spec.replication_factor > brokers:
        raise TopicConfigurationError(
            f"topic {spec.name} needs replication factor {spec.replication_factor} but only "
            f"{brokers} broker(s) are registered"
        )
    try:
        raw = await admin.create_topics(
            [
                NewTopic(
                    spec.name,
                    num_partitions=spec.partitions,
                    replication_factor=spec.replication_factor,
                    topic_configs=spec.managed_configs(),
                )
            ]
        )
    except TopicAlreadyExistsError:
        # Some client versions raise instead of returning error code 36.
        logger.info("Kafka topic %s was created concurrently", spec.name)
        return False
    response = _as_object(raw)
    for error in (response or {}).get("topic_errors", []):
        if error.get("topic") != spec.name:
            continue
        code = error.get("error_code", _NO_ERROR)
        if code == _TOPIC_ALREADY_EXISTS:
            logger.info("Kafka topic %s was created concurrently", spec.name)
            return False
        if code != _NO_ERROR:
            raise TopicConfigurationError(
                f"creating topic {spec.name} failed with {_error_name(code)}: "
                f"{error.get('error_message') or 'no message'}"
            )
    return True


async def _wait_until_visible(admin: Any, name: str) -> None:
    """Return once every reachable broker serves ``name`` with a leader per partition.

    The controller answers a creation (or refuses a duplicate) as soon as its
    own log has the topic. Brokers apply that log asynchronously, and the admin
    client describes topics on a *random* broker, so right after a creation a
    describe can truthfully answer "unknown topic". Looking once is therefore a
    race; asking each broker until all of them know the topic is not.
    """
    loop = asyncio.get_running_loop()
    deadline = loop.time() + TOPIC_VISIBILITY_TIMEOUT_SECONDS
    while True:
        waiting = await _brokers_without(admin, name)
        if waiting == []:
            return
        if loop.time() >= deadline:
            raise TopicConfigurationError(
                f"topic {name} was created but is not known to every broker after "
                f"{TOPIC_VISIBILITY_TIMEOUT_SECONDS:g}s "
                f"({'no broker answered' if waiting is None else f'missing on {waiting}'})"
            )
        await asyncio.sleep(TOPIC_VISIBILITY_POLL_SECONDS)


async def _brokers_without(admin: Any, name: str) -> list[int] | None:
    """Brokers that cannot serve ``name`` yet; ``None`` when no broker answered."""
    try:
        cluster = await admin.describe_cluster()
    except (KafkaError, OSError):
        # It asks a random broker, which may just have died. The client then
        # refreshes its list, and the topic exists: ask again.
        return None
    nodes = [int(broker["node_id"]) for broker in cluster.get("brokers") or []]

    async def serves(node_id: int) -> bool | None:
        try:
            # The public describe_topics() cannot choose the broker it asks.
            answer = await admin._send_request(MetadataRequest([name]), node_id)
        except (KafkaError, OSError):
            return None  # it cannot serve any client either
        topic = next(iter(_as_object(answer)["topics"]), None)
        if topic is None or topic["error_code"] == _UNKNOWN_TOPIC_OR_PARTITION:
            return False
        if topic["error_code"] in _AUTHORIZATION_ERRORS:
            raise TopicConfigurationError(
                f"describing topic {name} failed with {_error_name(topic['error_code'])}"
            )
        partitions = topic["partitions"]
        return bool(partitions) and all(item["leader"] >= 0 for item in partitions)

    answers = await asyncio.gather(*(serves(node_id) for node_id in nodes))
    if all(answer is None for answer in answers):
        return None
    return [node for node, answer in zip(nodes, answers, strict=True) if answer is False]


async def _wait_until_configured(admin: Any, name: str, expected: dict[str, str]) -> None:
    """Return once every reachable broker reports ``expected`` for ``name``.

    As with a creation, the controller confirms a change before the brokers have
    applied it, and the next describe may ask any of them.
    """
    loop = asyncio.get_running_loop()
    deadline = loop.time() + TOPIC_VISIBILITY_TIMEOUT_SECONDS
    while True:
        missing = await _configs_not_reported(admin, name, expected)
        if missing == set():
            return
        if loop.time() >= deadline:
            if missing is None:
                raise TopicConfigurationError(
                    f"topic {name} was changed but no broker answered to confirm it "
                    f"within {TOPIC_VISIBILITY_TIMEOUT_SECONDS:g}s"
                )
            raise TopicConfigurationError(
                f"topic {name} did not accept {', '.join(sorted(missing))} on every broker "
                f"within {TOPIC_VISIBILITY_TIMEOUT_SECONDS:g}s"
            )
        await asyncio.sleep(TOPIC_VISIBILITY_POLL_SECONDS)


async def _configs_not_reported(admin: Any, name: str, expected: dict[str, str]) -> set[str] | None:
    """Keys some broker still reports differently; ``None`` when no broker answered."""
    try:
        cluster = await admin.describe_cluster()
    except (KafkaError, OSError):
        return None  # a random broker, which may just have died: ask again

    async def missing_on(node_id: int) -> set[str] | None:
        try:
            # The public describe_configs() cannot choose the broker it asks.
            answer = await admin._send_request(
                DescribeConfigsRequest([(ConfigResourceType.TOPIC, name, None)]), node_id
            )
        except (KafkaError, OSError):
            return None  # it cannot serve any client either
        found = _config_entries([answer], name)
        return {k for k, value in expected.items() if k not in found or found[k].value != value}

    nodes = [int(broker["node_id"]) for broker in cluster.get("brokers") or []]
    answers = [
        answer
        for answer in await asyncio.gather(*(missing_on(node_id) for node_id in nodes))
        if answer is not None
    ]
    return set().union(*answers) if answers else None


def _shape_problems(spec: TopicSpec, existing: dict[str, Any]) -> Iterable[str]:
    partitions = existing.get("partitions") or []
    if len(partitions) != spec.partitions:
        yield f"{len(partitions)} partitions (expected {spec.partitions})"
    replicas = {len(partition.get("replicas") or []) for partition in partitions}
    if replicas and replicas != {spec.replication_factor}:
        found = ",".join(str(count) for count in sorted(replicas))
        yield f"replication factor {found} (expected {spec.replication_factor})"


@dataclass(frozen=True)
class _ConfigEntry:
    value: str | None
    source: int
    sensitive: bool


async def _describe_configs(admin: Any, name: str) -> dict[str, _ConfigEntry]:
    return _config_entries(
        await admin.describe_configs([ConfigResource(ConfigResourceType.TOPIC, name)]), name
    )


def _config_entries(responses: Iterable[Any], name: str) -> dict[str, _ConfigEntry]:
    entries: dict[str, _ConfigEntry] = {}
    for response in responses:
        for resource in _as_object(response).get("resources", []):
            code = resource.get("error_code", _NO_ERROR)
            if code != _NO_ERROR:
                raise TopicConfigurationError(
                    f"reading the configuration of topic {name} failed with {_error_name(code)}"
                )
            for entry in resource.get("config_entries", []):
                # The field is spelled "config_names" in aiokafka's protocol schema.
                key = entry.get("config_names") or entry.get("config_name")
                if key:
                    entries[key] = _ConfigEntry(
                        value=entry.get("config_value"),
                        source=int(entry.get("config_source", -1)),
                        sensitive=bool(entry.get("is_sensitive")),
                    )
    return entries
