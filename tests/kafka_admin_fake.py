"""In-memory stand-in for ``AIOKafkaAdminClient`` used by unit tests.

It speaks the same response shapes as the real client (``describe_topics``,
``describe_configs``, ``create_topics`` error codes, non-incremental
``alter_configs``) so the unit tests exercise the real topic logic in
:mod:`app.infrastructure.kafka_topics`. Broker behaviour itself is verified by
the integration tests against real brokers.
"""

from typing import Any, ClassVar

from aiokafka.errors import KafkaConnectionError, NodeNotReadyError, TopicAlreadyExistsError
from aiokafka.protocol.admin import DescribeConfigsRequest


class FakeAdmin:
    """Pretend to administer topics on a single imaginary broker."""

    instances: ClassVar[list["FakeAdmin"]] = []
    #: name -> (partitions, replication factor)
    existing_topics: ClassVar[dict[str, tuple[int, int]]] = {}
    #: name -> dynamic topic overrides
    topic_configs: ClassVar[dict[str, dict[str, str]]] = {}
    create_error: ClassVar[BaseException | None] = None
    brokers: ClassVar[int] = 1
    #: broker -> how many more answers it gives before it has heard of new topics
    metadata_lag: ClassVar[dict[int, int]] = {}
    #: broker -> how many more answers it gives before it has heard of a changed
    #: configuration; until then it describes ``old_configs``
    config_lag: ClassVar[dict[int, int]] = {}
    old_configs: ClassVar[dict[str, dict[str, str]]] = {}
    #: configuration keys whose change is confirmed and then never seen
    ignored_configs: ClassVar[set[str]] = set()
    #: brokers that do not answer at all
    unreachable: ClassVar[set[int]] = set()
    #: how often the cluster is asked for after a creation while the client still
    #: picks a dead broker
    cluster_errors: ClassVar[int] = 0
    #: partitions of every topic have no leader for this many more answers
    leaderless: ClassVar[int] = 0

    def __init__(self, **kwargs: object) -> None:
        self.kwargs = kwargs
        self.started = False
        self.closed = False
        self.created: list[Any] = []
        self.altered: list[dict[str, str]] = []
        FakeAdmin.instances.append(self)

    @classmethod
    def reset(cls) -> None:
        cls.instances.clear()
        cls.existing_topics = {}
        cls.topic_configs = {}
        cls.create_error = None
        cls.brokers = 1
        cls.metadata_lag = {}
        cls.config_lag = {}
        cls.old_configs = {}
        cls.ignored_configs = set()
        cls.unreachable = set()
        cls.leaderless = 0
        cls.cluster_errors = 0

    async def start(self) -> None:
        self.started = True

    async def close(self) -> None:
        self.closed = True

    async def describe_cluster(self) -> dict[str, Any]:
        if self.created and FakeAdmin.cluster_errors > 0:
            FakeAdmin.cluster_errors -= 1
            raise NodeNotReadyError("node is not ready")
        return {"brokers": [{"node_id": index} for index in range(self.brokers)]}

    def _behind(self, node_id: int) -> bool:
        """Whether this broker still answers from metadata without the topics."""
        left = FakeAdmin.metadata_lag.get(node_id, 0)
        if left > 0:
            FakeAdmin.metadata_lag[node_id] = left - 1
        return left > 0

    async def _send_request(self, request: Any, node_id: int | None = None) -> dict[str, Any]:
        """A request answered by one chosen broker."""
        assert node_id is not None
        if node_id in FakeAdmin.unreachable:
            raise KafkaConnectionError("broker is down")
        if isinstance(request, DescribeConfigsRequest):
            return self._known_configs([name for _, name, _ in request._resources], node_id)
        names = list(request._topics)
        if self._behind(node_id):
            return {"topics": [{"topic": n, "error_code": 3, "partitions": []} for n in names]}
        return {"topics": await self._known_topics(names)}

    async def describe_topics(self, names: list[str]) -> list[dict[str, Any]]:
        # The real client asks a random broker; the first one is as good as any.
        if self._behind(0):
            return [{"topic": n, "error_code": 3, "partitions": []} for n in names]
        return await self._known_topics(names)

    async def _known_topics(self, names: list[str]) -> list[dict[str, Any]]:
        leader = 0
        if FakeAdmin.leaderless > 0:
            FakeAdmin.leaderless -= 1
            leader = -1
        result = []
        for name in names:
            if name not in FakeAdmin.existing_topics:
                result.append({"topic": name, "error_code": 3, "partitions": []})
                continue
            partitions, replicas = FakeAdmin.existing_topics[name]
            result.append(
                {
                    "topic": name,
                    "error_code": 0,
                    "partitions": [
                        {
                            "partition": index,
                            "leader": leader,
                            "replicas": list(range(replicas)),
                        }
                        for index in range(partitions)
                    ],
                }
            )
        return result

    async def create_topics(self, new_topics: list[Any], **kwargs: object) -> dict[str, Any]:
        del kwargs
        if FakeAdmin.create_error is not None:
            if isinstance(FakeAdmin.create_error, TopicAlreadyExistsError):
                # Another process won the race and created the same topic.
                for topic in new_topics:
                    FakeAdmin.existing_topics.setdefault(
                        topic.name, (topic.num_partitions, topic.replication_factor)
                    )
            raise FakeAdmin.create_error
        self.created.extend(new_topics)
        for topic in new_topics:
            FakeAdmin.existing_topics[topic.name] = (topic.num_partitions, topic.replication_factor)
            FakeAdmin.topic_configs[topic.name] = dict(topic.topic_configs or {})
        return {"topic_errors": [{"topic": t.name, "error_code": 0} for t in new_topics]}

    async def describe_configs(self, resources: list[Any], **kwargs: object) -> list[Any]:
        del kwargs
        # The real client asks a random broker; the first one is as good as any.
        return [self._known_configs([resource.name], 0) for resource in resources]

    def _known_configs(self, names: list[str], node_id: int) -> dict[str, Any]:
        result = []
        for name in names:
            known = FakeAdmin.topic_configs
            if name in FakeAdmin.old_configs and FakeAdmin.config_lag.get(node_id, 0) > 0:
                FakeAdmin.config_lag[node_id] -= 1
                known = FakeAdmin.old_configs
            overrides = known.get(name, {})
            entries = [
                {"config_names": key, "config_value": value, "config_source": 1}
                for key, value in overrides.items()
            ]
            for key, default in (("min.insync.replicas", "1"), ("retention.ms", "604800000")):
                if key not in overrides:
                    entries.append(
                        {"config_names": key, "config_value": default, "config_source": 5}
                    )
            result.append({"error_code": 0, "resource_name": name, "config_entries": entries})
        return {"resources": result}

    async def alter_configs(self, resources: list[Any]) -> list[Any]:
        for resource in resources:
            # Non-incremental, like the real AlterConfigs request.
            FakeAdmin.old_configs[resource.name] = FakeAdmin.topic_configs.get(resource.name, {})
            FakeAdmin.topic_configs[resource.name] = {
                key: value
                for key, value in resource.configs.items()
                if key not in FakeAdmin.ignored_configs
            }
            self.altered.append(dict(resource.configs))
        return [{"resources": [{"error_code": 0, "resource_name": r.name} for r in resources]}]
