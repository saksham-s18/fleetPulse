"""Prometheus metrics shared by the API and every worker.

All metrics live on one private registry so tests and multiple imports never
collide with the default global registry. Label values are deliberately
low-cardinality (operation names, outcomes, route *templates*): no vehicle ids,
event ids, URLs or other request data ever become labels, so metrics cannot
leak identifiers or connection details.
"""

from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram, generate_latest

REGISTRY = CollectorRegistry(auto_describe=True)

_LATENCY_BUCKETS = (0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0)
_SLOW_BUCKETS = (0.01, 0.05, 0.1, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0)

HTTP_REQUESTS = Counter(
    "fleetpulse_http_requests_total",
    "HTTP requests handled by the API.",
    ["method", "route", "status"],
    registry=REGISTRY,
)
HTTP_LATENCY = Histogram(
    "fleetpulse_http_request_duration_seconds",
    "API request latency by route template.",
    ["method", "route"],
    buckets=_LATENCY_BUCKETS,
    registry=REGISTRY,
)
GPS_INGEST = Counter(
    "fleetpulse_gps_ingest_total",
    "GPS events submitted to the ingestion API, by result.",
    ["result"],
    registry=REGISTRY,
)
CONSUMER_MESSAGES = Counter(
    "fleetpulse_consumer_messages_total",
    "Kafka messages finished by a consumer, by outcome.",
    ["consumer", "outcome"],
    registry=REGISTRY,
)
CONSUMER_DURATION = Histogram(
    "fleetpulse_consumer_processing_seconds",
    "Time to process one Kafka message, including retries.",
    ["consumer"],
    buckets=_LATENCY_BUCKETS,
    registry=REGISTRY,
)
CONSUMER_LAG = Gauge(
    "fleetpulse_kafka_consumer_lag",
    "Records between the consumer position and the partition high-water mark.",
    ["consumer", "topic", "partition"],
    registry=REGISTRY,
)
REDIS_OPERATIONS = Counter(
    "fleetpulse_redis_operations_total",
    "Live-location Redis operations, by operation and outcome.",
    ["operation", "outcome"],
    registry=REGISTRY,
)
REDIS_DURATION = Histogram(
    "fleetpulse_redis_operation_duration_seconds",
    "Live-location Redis operation latency.",
    ["operation"],
    buckets=_LATENCY_BUCKETS,
    registry=REGISTRY,
)
REPLAY_JOBS = Counter(
    "fleetpulse_replay_jobs_total",
    "Replay jobs that reached a terminal or re-queued state.",
    ["kind", "status"],
    registry=REGISTRY,
)
REPLAY_JOBS_RUNNING = Gauge(
    "fleetpulse_replay_jobs_running",
    "Replay jobs currently executing in this process.",
    ["kind"],
    registry=REGISTRY,
)
REPLAY_EVENTS = Counter(
    "fleetpulse_replay_events_total",
    "Telemetry rows replayed into Redis, by outcome.",
    ["outcome"],
    registry=REGISTRY,
)
REPLAY_BATCH_DURATION = Histogram(
    "fleetpulse_replay_batch_duration_seconds",
    "Time to read, apply and checkpoint one replay batch.",
    buckets=_SLOW_BUCKETS,
    registry=REGISTRY,
)
PROJECTION_ACTIVATIONS = Counter(
    "fleetpulse_projection_activations_total",
    "Shadow projections activated by a rebuild.",
    registry=REGISTRY,
)
GEOFENCE_EVALUATIONS = Counter(
    "fleetpulse_geofence_evaluations_total",
    "Geofence evaluations of one vehicle against one geofence, by result.",
    ["result"],
    registry=REGISTRY,
)
GEOFENCE_TRANSITIONS = Counter(
    "fleetpulse_geofence_transitions_total",
    "Confirmed geofence transitions.",
    ["direction"],
    registry=REGISTRY,
)
ALERTS_CREATED = Counter(
    "fleetpulse_alerts_created_total",
    "Alerts created (deduplicated attempts are not counted).",
    ["type", "severity"],
    registry=REGISTRY,
)
ALERTS_RESOLVED_BY_SYSTEM = Counter(
    "fleetpulse_alerts_auto_resolved_total",
    "Alerts resolved automatically because the condition cleared.",
    ["type"],
    registry=REGISTRY,
)
ALERTS_OPEN = Gauge(
    "fleetpulse_alerts_unresolved",
    "Unresolved alerts by type and status, sampled by the alert monitor.",
    ["type", "status"],
    registry=REGISTRY,
)
MONITOR_CYCLES = Counter(
    "fleetpulse_alert_monitor_cycles_total",
    "Inactivity monitor cycles, by result.",
    ["result"],
    registry=REGISTRY,
)
WORKER_UP = Gauge(
    "fleetpulse_worker_up",
    "1 while a worker process is running and ready.",
    ["worker"],
    registry=REGISTRY,
)
AUTHENTICATION_ATTEMPTS = Counter(
    "fleetpulse_authentication_attempts_total",
    "Login and refresh attempts, by result.",
    ["operation", "result"],
    registry=REGISTRY,
)
AUTHORIZATION_DECISIONS = Counter(
    "fleetpulse_authorization_decisions_total",
    "Permission checks, by permission and result.",
    ["permission", "result"],
    registry=REGISTRY,
)
AUTH_TOKEN_EVENTS = Counter(
    "fleetpulse_auth_token_events_total",
    "Access/refresh token lifecycle events.",
    ["event"],
    registry=REGISTRY,
)


def render_metrics() -> bytes:
    """Serialise the registry in the Prometheus text exposition format."""
    return generate_latest(REGISTRY)


CONTENT_TYPE = "text/plain; version=0.0.4; charset=utf-8"
