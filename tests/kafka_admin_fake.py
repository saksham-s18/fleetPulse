"""In-memory stand-in for ``AIOKafkaAdminClient`` used by unit tests.

It speaks the same response shapes as the real client (``describe_topics``,
``describe_configs``, ``create_topics`` error codes, non-incremental
``alter_configs``) so the unit tests exercise the real topic logic in
:mod:`app.infrastructure.kafka_topics`. Broker behaviour itself is verified by
the integration tests against real brokers.
"""

from typing import Any, ClassVar

from aiokafka.errors import TopicAlreadyExistsError


class FakeAdmin:
    """Pretend to administer topics on a single imaginary broker."""

    instances: ClassVar[list["FakeAdmin"]] = []
    #: name -> (partitions, replication factor)
    existing_topics: ClassVar[dict[str, tuple[int, int]]] = {}
    #: name -> dynamic topic overrides
    topic_configs: ClassVar[dict[str, dict[str, str]]] = {}
    create_error: ClassVar[BaseException | None] = None
    brokers: ClassVar[int] = 1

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

    async def start(self) -> None:
        self.started = True

    async def close(self) -> None:
        self.closed = True

    async def describe_cluster(self) -> dict[str, Any]:
        return {"brokers": [{"node_id": index} for index in range(self.brokers)]}

    async def describe_topics(self, names: list[str]) -> list[dict[str, Any]]:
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
                        {"partition": index, "replicas": list(range(replicas))}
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
                    FakeAdmin.existing_topics[topic.name] = (
                        topic.num_partitions,
                        topic.replication_factor,
                    )
            raise FakeAdmin.create_error
        self.created.extend(new_topics)
        for topic in new_topics:
            FakeAdmin.existing_topics[topic.name] = (topic.num_partitions, topic.replication_factor)
            FakeAdmin.topic_configs[topic.name] = dict(topic.topic_configs or {})
        return {"topic_errors": [{"topic": t.name, "error_code": 0} for t in new_topics]}

    async def describe_configs(self, resources: list[Any], **kwargs: object) -> list[Any]:
        del kwargs
        result = []
        for resource in resources:
            overrides = FakeAdmin.topic_configs.get(resource.name, {})
            entries = [
                {"config_names": key, "config_value": value, "config_source": 1}
                for key, value in overrides.items()
            ]
            for key, default in (("min.insync.replicas", "1"), ("retention.ms", "604800000")):
                if key not in overrides:
                    entries.append(
                        {"config_names": key, "config_value": default, "config_source": 5}
                    )
            result.append(
                {
                    "resources": [
                        {"error_code": 0, "resource_name": resource.name, "config_entries": entries}
                    ]
                }
            )
        return result

    async def alter_configs(self, resources: list[Any]) -> list[Any]:
        for resource in resources:
            # Non-incremental, like the real AlterConfigs request.
            FakeAdmin.topic_configs[resource.name] = dict(resource.configs)
            self.altered.append(dict(resource.configs))
        return [{"resources": [{"error_code": 0, "resource_name": r.name} for r in resources]}]
