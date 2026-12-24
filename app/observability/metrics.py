"""Prometheus metrics shared by the API and every worker.

All metrics live on one private registry so tests and multiple imports never
collide with the default global registry. Label values are deliberately
low-cardinality (operation names, outcomes, route *templates*): no vehicle ids,
event ids, URLs or other request data ever become labels, so metrics cannot
leak identifiers or connection details.
"""

import time
import weakref
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any

from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram, generate_latest
from prometheus_client.core import GaugeMetricFamily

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
EVENT_TIME_REJECTIONS = Counter(
    "fleetpulse_gps_event_time_rejections_total",
    "GPS observations rejected by the event-time integrity policy.",
    # source: api | gps | evaluation | dlq_replay | redis | <worker name>;
    # reason: invalid_event_time | invalid_speed. Both are closed sets.
    ["source", "reason"],
    registry=REGISTRY,
)
TELEMETRY_REMEDIATION = Counter(
    "fleetpulse_telemetry_remediation_total",
    "Rows or projection entries handled by the event-time remediation tool.",
    # step: quarantine | geofence_state | redis; outcome: closed set per step.
    ["step", "outcome"],
    registry=REGISTRY,
)
KAFKA_TOPIC_CHECKS = Counter(
    "fleetpulse_kafka_topic_checks_total",
    "Startup topic checks: created, unchanged, reconciled, mismatch or error.",
    # outcome only: topic names are configuration and would add nothing here.
    ["outcome"],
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
DLQ_MESSAGES_REGISTERED = Counter(
    "fleetpulse_dlq_messages_registered_total",
    "Dead-letter messages written to the durable registry, by consumer and category.",
    ["consumer", "category"],
    registry=REGISTRY,
)
DLQ_REGISTRY_BACKLOG = Gauge(
    "fleetpulse_dlq_registry_messages",
    "Registered dead-letter messages by consumer and status.",
    ["consumer", "status"],
    registry=REGISTRY,
)
DLQ_OLDEST_MESSAGE_AGE = Gauge(
    "fleetpulse_dlq_oldest_message_age_seconds",
    "Age of the oldest unresolved dead-letter message, by consumer.",
    ["consumer"],
    registry=REGISTRY,
)
DLQ_REPLAY_JOBS = Gauge(
    "fleetpulse_dlq_replay_jobs",
    "Controlled DLQ replays by durable state.",
    ["status"],
    registry=REGISTRY,
)
DLQ_REPLAY_LEASE_EXPIRATIONS = Counter(
    "fleetpulse_dlq_replay_lease_expirations_total",
    "Replays taken over after a worker lease expired.",
    ["phase"],
    registry=REGISTRY,
)
DLQ_REPLAY_PUBLICATION_FAILURES = Counter(
    "fleetpulse_dlq_replay_publication_failures_total",
    "Failed replay publication or validation attempts, by bounded reason.",
    ["reason"],
    registry=REGISTRY,
)
DLQ_REGISTRY_DEGRADED = Counter(
    "fleetpulse_dlq_registry_degraded_total",
    "Dead-letter publications that could not update the durable registry.",
    ["consumer", "stage"],
    registry=REGISTRY,
)
DLQ_PAYLOAD_INSPECTIONS = Counter(
    "fleetpulse_dlq_payload_inspections_total",
    "Authorized payload inspections, by result.",
    ["result"],
    registry=REGISTRY,
)
DLQ_REPLAYS = Counter(
    "fleetpulse_dlq_replays_total",
    "Dead-letter replay attempts that reached a state, by status and result.",
    ["status"],
    registry=REGISTRY,
)
DLQ_REPLAY_DURATION = Histogram(
    "fleetpulse_dlq_replay_duration_seconds",
    "Time to publish one replayed message.",
    buckets=_SLOW_BUCKETS,
    registry=REGISTRY,
)
DLQ_PAYLOADS_PURGED = Counter(
    "fleetpulse_dlq_payloads_purged_total",
    "Payload copies removed after the retention period.",
    registry=REGISTRY,
)
RETENTION_RECORDS = Counter(
    "fleetpulse_retention_records_total",
    "Rows handled by retention, by policy and outcome "
    "(scanned, eligible, protected, deleted, archived, cascaded). Dry runs count "
    "scanned/eligible/protected only.",
    ["policy", "outcome"],
    registry=REGISTRY,
)
RETENTION_RUNS = Counter(
    "fleetpulse_retention_runs_total",
    "Retention runs that reached a terminal state, by status and mode.",
    ["status", "mode"],
    registry=REGISTRY,
)
RETENTION_POLICY_RESULTS = Counter(
    "fleetpulse_retention_policy_results_total",
    "Per-policy results of retention runs (completed, truncated, deferred, failed, cancelled).",
    ["policy", "status"],
    registry=REGISTRY,
)
RETENTION_FAILURES = Counter(
    "fleetpulse_retention_failures_total",
    "Retention batch failures, by policy and bounded reason.",
    ["policy", "reason"],
    registry=REGISTRY,
)
RETENTION_BATCH_DURATION = Histogram(
    "fleetpulse_retention_batch_duration_seconds",
    "Duration of one retention batch transaction, by policy.",
    ["policy"],
    buckets=_SLOW_BUCKETS,
    registry=REGISTRY,
)
RETENTION_LAST_SUCCESS = Gauge(
    "fleetpulse_retention_last_success_timestamp_seconds",
    "Unix time a real (non-dry) retention policy last completed; 0 if never.",
    ["policy"],
    registry=REGISTRY,
)
RETENTION_ENABLED = Gauge(
    "fleetpulse_retention_enabled",
    "1 when scheduled retention is enabled for the policy (period > 0 and RETENTION_ENABLED).",
    ["policy"],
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
# Shipment intelligence. Labels are bounded enums (event type, outcome, status):
# never vehicle or shipment ids.
INTELLIGENCE_EVENTS = Counter(
    "fleetpulse_intelligence_events_total",
    "Intelligence events written to the event log (deduplicated writes not counted).",
    ["type"],
    registry=REGISTRY,
)
INTELLIGENCE_EVALUATIONS = Counter(
    "fleetpulse_intelligence_evaluations_total",
    "GPS events evaluated by the intelligence engine, by outcome.",
    ["outcome"],
    registry=REGISTRY,
)
INTELLIGENCE_DURATION = Histogram(
    "fleetpulse_intelligence_evaluation_seconds",
    "Time to evaluate one GPS event (one transaction), by stage.",
    ["stage"],
    buckets=_LATENCY_BUCKETS,
    registry=REGISTRY,
)
INTELLIGENCE_ETA_ERROR = Histogram(
    "fleetpulse_intelligence_eta_error_seconds",
    "Absolute error of the last ETA before delivery (measured at delivery).",
    buckets=(60, 300, 600, 900, 1800, 3600, 7200, 14_400, 43_200),
    registry=REGISTRY,
)
INTELLIGENCE_DELAY_TRANSITIONS = Counter(
    "fleetpulse_intelligence_delay_transitions_total",
    "Shipment delay status changes, by new status.",
    ["status"],
    registry=REGISTRY,
)
INTELLIGENCE_SWEEP = Counter(
    "fleetpulse_intelligence_sweep_shipments_total",
    "Shipments re-evaluated by the periodic sweep, by result.",
    ["result"],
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

WORKER_HEARTBEAT = Gauge(
    "fleetpulse_worker_heartbeat_timestamp_seconds",
    "Unix time at which the worker's main loop last made progress.",
    ["worker"],
    registry=REGISTRY,
)
WORKER_STALL_LIMIT = Gauge(
    "fleetpulse_worker_stall_limit_seconds",
    "Age of the heartbeat at which the worker counts as wedged and fails liveness.",
    ["worker"],
    registry=REGISTRY,
)
WORKER_STARTED = Gauge(
    "fleetpulse_worker_start_timestamp_seconds",
    "Unix time at which the worker process started; it changes on every restart.",
    ["worker"],
    registry=REGISTRY,
)
KAFKA_CONNECTED = Gauge(
    "fleetpulse_kafka_connected",
    "1 while the consumer can reach a Kafka broker, else 0.",
    ["consumer"],
    registry=REGISTRY,
)
DEPENDENCY_UP = Gauge(
    "fleetpulse_dependency_up",
    "1 when the API reached the dependency at the last periodic check, else 0.",
    ["dependency"],
    registry=REGISTRY,
)
DATABASE_ERRORS = Counter(
    "fleetpulse_database_errors_total",
    "Failed database operations by component and kind.",
    ["component", "kind"],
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

DEVICE_AUTHENTICATIONS = Counter(
    "fleetpulse_device_authentications_total",
    "Device credential authentications, by result.",
    ["result"],
    registry=REGISTRY,
)
DEVICE_CREDENTIAL_EVENTS = Counter(
    "fleetpulse_device_credential_events_total",
    "Device credential lifecycle operations (issue, rotate, revoke).",
    ["event"],
    registry=REGISTRY,
)
RATE_LIMIT_DECISIONS = Counter(
    "fleetpulse_rate_limit_decisions_total",
    "Rate limiter decisions, by limiter and result (allowed or limited).",
    ["limiter", "result"],
    registry=REGISTRY,
)
IDEMPOTENCY_REQUESTS = Counter(
    "fleetpulse_idempotency_requests_total",
    "Requests carrying an Idempotency-Key, by operation and outcome "
    "(executed, replayed, key_reused).",
    ["operation", "outcome"],
    registry=REGISTRY,
)

RATE_LIMIT_BACKEND_FALLBACKS = Counter(
    "fleetpulse_rate_limit_backend_fallbacks_total",
    "Times a limiter used in-process state because Redis was unavailable.",
    ["limiter"],
    registry=REGISTRY,
)
GPS_INGEST_DUPLICATES = Counter(
    "fleetpulse_gps_ingest_duplicates_total",
    "Device GPS submissions recognised by the duplicate guard, by outcome.",
    ["outcome"],
    registry=REGISTRY,
)

#: Counted where the event is written, so that it also moves without a dispatcher.
NOTIFICATION_EVENTS_QUEUED = Counter(
    "fleetpulse_notification_events_queued_total",
    "Fleet events written for the notification worker.",
    registry=REGISTRY,
)
NOTIFICATION_EVENTS = Counter(
    "fleetpulse_notification_events_total",
    "Fleet events the dispatcher finished or retried, by outcome.",
    ["outcome"],
    registry=REGISTRY,
)
NOTIFICATIONS_CREATED = Counter(
    "fleetpulse_notifications_created_total",
    "Notifications created (one per recipient).",
    ["category", "severity"],
    registry=REGISTRY,
)
NOTIFICATION_DELIVERIES = Counter(
    "fleetpulse_notification_deliveries_total",
    "Delivery attempts by result. accepted = taken by the provider, not received by the person.",
    ["channel", "outcome"],
    registry=REGISTRY,
)
NOTIFICATION_SEND_SECONDS = Histogram(
    "fleetpulse_notification_send_seconds",
    "Time the e-mail provider needed to answer.",
    ["provider"],
    buckets=_SLOW_BUCKETS,
    registry=REGISTRY,
)
NOTIFICATION_DELIVERY_LATENCY = Histogram(
    "fleetpulse_notification_delivery_latency_seconds",
    "From queueing a message to its acceptance by the provider, retries included.",
    ["channel"],
    buckets=(1.0, 5.0, 15.0, 30.0, 60.0, 300.0, 900.0, 3600.0, 14400.0, 86400.0),
    registry=REGISTRY,
)
#: From PostgreSQL, so every notification worker reports the same: use max().
NOTIFICATION_QUEUE = Gauge(
    "fleetpulse_notification_queue",
    "Rows waiting in the notification pipeline.",
    ["stage", "state"],
    registry=REGISTRY,
)
NOTIFICATION_OLDEST_SECONDS = Gauge(
    "fleetpulse_notification_oldest_pending_seconds",
    "Age of the oldest event or message that is due and not settled.",
    ["stage"],
    registry=REGISTRY,
)
ANALYTICS_SECONDS = Histogram(
    "fleetpulse_analytics_query_seconds",
    "Time to compute one analytics answer (cache hits are not computed).",
    # report: closed set of names; outcome: ok | timeout | busy | error.
    ["report", "outcome"],
    buckets=_SLOW_BUCKETS,
    registry=REGISTRY,
)
ANALYTICS_CACHE = Counter(
    "fleetpulse_analytics_cache_total",
    "Analytics cache lookups: hit, miss, or error (computed without the cache).",
    ["outcome"],
    registry=REGISTRY,
)
ANALYTICS_EXPORTS = Counter(
    "fleetpulse_analytics_exports_total",
    "CSV exports: ok, too_large or error.",
    ["report", "outcome"],
    registry=REGISTRY,
)
#: The values of ``ReportKind``, which cannot be imported here.
REPORT_NAMES = (
    "fleet_utilization",
    "driver_performance",
    "shipment_delivery",
    "delay_analysis",
    "route_performance",
)
REPORT_RUNS = Counter(
    "fleetpulse_report_runs_total",
    "Scheduled report attempts: succeeded, retry, failed, skipped (switched off meanwhile) "
    "or lost (lease taken over).",
    ["report", "outcome"],
    registry=REGISTRY,
)
#: From PostgreSQL, so every notification worker reports the same: use max().
REPORT_OLDEST_SECONDS = Gauge(
    "fleetpulse_report_oldest_due_seconds",
    "Age of the oldest scheduled report that is due and not finished.",
    registry=REGISTRY,
)
BACKGROUND_TASK_SECONDS = Histogram(
    "fleetpulse_background_task_seconds",
    "Duration of periodic background work, by task and result.",
    ["task", "outcome"],
    buckets=(0.01, 0.05, 0.1, 0.5, 1.0, 5.0, 15.0, 60.0, 300.0, 900.0),
    registry=REGISTRY,
)


@contextmanager
def observe_task(task: str) -> Iterator[None]:
    """Time one run of a periodic task; an exception counts as ``error``."""
    started = time.perf_counter()
    outcome = "error"
    try:
        yield
        outcome = "ok"
    finally:
        BACKGROUND_TASK_SECONDS.labels(task, outcome).observe(time.perf_counter() - started)


#: Counters behind "it happened at all" alerts, per worker role. Prometheus sees
#: a counter only from its first increment on, and ``increase()`` cannot see a
#: series jump from absent to 1: without an initial 0 the first failure, often
#: the only one, would raise no alert.
_ALERTED_COUNTERS: dict[str, tuple[tuple[Counter, tuple[str, ...]], ...]] = {
    **{
        consumer: (
            (CONSUMER_MESSAGES, (consumer, "error")),
            (CONSUMER_MESSAGES, (consumer, "quarantined")),
            *(
                (DLQ_REGISTRY_DEGRADED, (consumer, stage))
                for stage in ("pending", "failure", "coordinates")
            ),
        )
        for consumer in ("gps", "evaluation")
    },
    "dlq-replay": (
        (DLQ_REPLAYS, ("failed",)),
        (DLQ_REPLAY_PUBLICATION_FAILURES, ("attempts_exhausted",)),
        (DLQ_REPLAY_LEASE_EXPIRATIONS, ("publication",)),
        (DLQ_REPLAY_LEASE_EXPIRATIONS, ("verification",)),
    ),
    "retention": tuple((RETENTION_RUNS, ("failed", mode)) for mode in ("dry_run", "execute")),
    "notification": (
        *(
            (NOTIFICATION_EVENTS, (outcome,))
            for outcome in ("dead", "ownership_mismatch", "no_owner")
        ),
        *(
            (NOTIFICATION_DELIVERIES, ("email", outcome))
            for outcome in ("accepted", "retry", "failed", "dead")
        ),
        *((REPORT_RUNS, (report, "failed")) for report in REPORT_NAMES),
    ),
}


def announce_alerted_counters(role: str) -> None:
    """Export the counters that alerts watch at 0, before anything happened."""
    for counter, labels in _ALERTED_COUNTERS.get(role, ()):
        counter.labels(*labels)


def render_metrics() -> bytes:
    """Serialise the registry in the Prometheus text exposition format."""
    return generate_latest(REGISTRY)


CONTENT_TYPE = "text/plain; version=0.0.4; charset=utf-8"


class _DatabasePoolCollector:
    """Reports the connection pool of each component at scrape time.

    ``fleetpulse_db_pool_connections{component, state}``: ``in_use`` (checked
    out), ``idle`` (checked in), ``overflow`` (opened beyond pool_size) and the
    configured ``capacity`` (pool_size + max_overflow). ``in_use`` approaching
    ``capacity`` means requests are about to queue for a connection (and fail
    with 503 database_timeout after DB_POOL_TIMEOUT_SECONDS).
    """

    def __init__(self) -> None:
        self._pools: dict[str, tuple[weakref.ReferenceType[Any], int]] = {}

    def track(self, component: str, pool: Any, capacity: int) -> None:
        # Latest wins: one series per component even if an app is recreated.
        self._pools[component] = (weakref.ref(pool), capacity)

    def describe(self) -> list[Any]:
        return []

    def collect(self) -> Iterator[GaugeMetricFamily]:
        family = GaugeMetricFamily(
            "fleetpulse_db_pool_connections",
            "Database connection pool state by component.",
            labels=["component", "state"],
        )
        for component, (reference, capacity) in list(self._pools.items()):
            pool = reference()
            if pool is None:
                continue
            try:
                in_use, idle, overflow = pool.checkedout(), pool.checkedin(), pool.overflow()
            except AttributeError:  # pragma: no cover - a pool without counters
                continue
            family.add_metric([component, "in_use"], in_use)
            family.add_metric([component, "idle"], idle)
            family.add_metric([component, "overflow"], max(0, overflow))
            family.add_metric([component, "capacity"], capacity)
        yield family


DB_POOL = _DatabasePoolCollector()
REGISTRY.register(DB_POOL)
