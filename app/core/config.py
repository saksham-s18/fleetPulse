"""Application configuration loaded from environment variables."""

import ipaddress
import re
import secrets
from functools import lru_cache
from typing import Literal
from uuid import UUID

from pydantic import Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from app.infrastructure.kafka_security import (
    KafkaSaslMechanism,
    KafkaSecurity,
    KafkaSecurityError,
    KafkaSecurityProtocol,
    KafkaTlsMinimumVersion,
    security_from_settings,
)

AppEnvironment = Literal["development", "staging", "production", "test"]
LogLevel = Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]
LogFormat = Literal["text", "json"]
JwtAlgorithm = Literal["HS256", "HS384", "HS512"]

#: Development-only signing key. It is generated once per process, so tokens do
#: not survive a restart and are not shared between processes. Staging and
#: production must configure AUTH_JWT_SECRET explicitly (validated below).
_EPHEMERAL_JWT_SECRET = SecretStr(secrets.token_urlsafe(48))
#: Lower bounds for non-zero retention periods (days). They stop a typo such as
#: ``RETENTION_GPS_TELEMETRY_DAYS=1`` from deleting recent history. Telemetry is
#: kept at least a week so Kafka redelivery (default broker retention 7 days)
#: cannot routinely re-insert rows that retention already removed.
RETENTION_MINIMUM_DAYS: dict[str, int] = {
    "retention_gps_telemetry_days": 7,
    "retention_alerts_days": 7,
    "retention_audit_events_days": 30,
    "retention_dlq_messages_days": 1,
    "retention_job_history_days": 1,
    "retention_notifications_days": 7,
}
_INSECURE_SECRET_MARKERS = (
    "change-me",
    "changeme",
    "replace-me",
    "example-secret",
    "development-secret",
    "test-secret",
    "secret-key",
)
_EMAIL_ADDRESS = re.compile(r"[^\s@<>,;:\"\\()\[\]]{1,64}@[A-Za-z0-9.-]{1,250}\.[A-Za-z0-9-]{2,63}")


def is_email_address(value: str) -> bool:
    """Whether ``value`` can be used as an envelope address as it stands."""
    return value.isascii() and _EMAIL_ADDRESS.fullmatch(value) is not None


class Settings(BaseSettings):
    """Runtime settings for FleetPulse.

    Values are read from environment variables (for example ``APP_NAME``) or
    from a local ``.env`` file. Environment variables take precedence.
    """

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
        # A validation error must never echo the raw input: it contains
        # DATABASE_URL, AUTH_JWT_SECRET, KAFKA_SASL_PASSWORD, ... and startup
        # failures end up in container logs.
        hide_input_in_errors=True,
    )

    app_name: str = Field(default="FleetPulse API", min_length=1)
    app_version: str = Field(default="0.12.0", min_length=1)
    app_env: AppEnvironment = "development"
    log_level: LogLevel = "INFO"
    # "text" is a readable single line; "json" emits one object per line.
    log_format: LogFormat = "text"

    # Prometheus. The API serves GET /metrics when enabled. Workers expose
    # /metrics and /health/* on WORKER_METRICS_PORT (or --metrics-port); port 0
    # disables the worker endpoint. Workers bind to loopback by default.
    metrics_enabled: bool = True
    worker_metrics_host: str = Field(default="127.0.0.1", min_length=1)
    worker_metrics_port: int = Field(default=0, ge=0, le=65535)
    # A worker whose main loop made no progress for this long is wedged: its
    # liveness probe fails so the orchestrator restarts it. Retrying an
    # unavailable dependency counts as progress. Must exceed the slowest single
    # step (one message with all its retries, one batch of a job).
    worker_stall_seconds: int = Field(default=300, ge=30, le=86_400)
    # After SIGTERM a consumer gets this long to finish and commit the message in
    # flight; then it is abandoned and redelivered. Keep it below the
    # orchestrator's grace period.
    worker_shutdown_grace_seconds: float = Field(default=45.0, gt=0, le=3600)

    # SecretStr keeps the DSN (and its password) out of reprs and log output.
    # The local default has no password; set DATABASE_URL in `.env` for Docker.
    database_url: SecretStr = SecretStr("postgresql+asyncpg://fleetpulse@localhost:5432/fleetpulse")
    db_pool_size: int = Field(default=5, ge=1, le=50)
    db_max_overflow: int = Field(default=10, ge=0, le=100)
    db_pool_timeout_seconds: float = Field(default=30.0, gt=0)
    db_connect_timeout_seconds: float = Field(default=5.0, gt=0)
    # Applied to the API's connections only (workers run long, deliberately
    # bounded batch statements of their own). A statement over the limit is
    # cancelled by PostgreSQL and answered with 503 ``database_timeout``.
    # 0 disables the limit.
    api_db_statement_timeout_ms: int = Field(default=15_000, ge=0, le=600_000)
    # Ends an API session that sits idle inside an open transaction (a leaked
    # transaction would otherwise hold row locks indefinitely). 0 disables.
    api_db_idle_in_transaction_timeout_ms: int = Field(default=60_000, ge=0, le=3_600_000)

    # Kafka is used for publishing validated GPS events and for the standalone
    # consumer worker. When enabled it is required: API startup fails if the
    # broker is unreachable. Set KAFKA_ENABLED=false to run the API without a
    # broker (unit tests); the consumer worker always requires it.
    kafka_enabled: bool = True
    kafka_bootstrap_servers: str = Field(default="localhost:9092", min_length=1)
    kafka_gps_topic: str = Field(default="gps.events", min_length=1, max_length=249)
    kafka_gps_partitions: int = Field(default=3, ge=1, le=1000)
    kafka_gps_replication_factor: int = Field(default=1, ge=1, le=1000)
    # Upper bound for waiting on broker acknowledgement. aiokafka retries
    # retriable errors indefinitely and has no delivery timeout, so the
    # publisher caps the total wait at this value (and uses it as the
    # per-request timeout); exceeding it fails the publication with 503.
    kafka_delivery_timeout_seconds: float = Field(default=30.0, gt=0)

    # Kafka transport security, shared by every producer, consumer and admin
    # client of every process (see app.infrastructure.kafka_security and the
    # README, "Kafka security"). PLAINTEXT is the local development default;
    # staging/production refuse it unless KAFKA_ALLOW_PLAINTEXT=true (e.g. a
    # broker reachable only through a mesh that already encrypts traffic).
    kafka_security_protocol: KafkaSecurityProtocol = "PLAINTEXT"
    kafka_sasl_mechanism: KafkaSaslMechanism | None = None
    kafka_sasl_username: str | None = Field(default=None, min_length=1, max_length=255)
    # Secrets: Kubernetes Secret / .env only, never ConfigMaps or Helm values.
    kafka_sasl_password: SecretStr | None = None
    # PEM files (mounted from a Secret). Without a CA file the system trust
    # store verifies the broker; certificate + key enable mutual TLS.
    kafka_ssl_cafile: str | None = None
    kafka_ssl_certfile: str | None = None
    kafka_ssl_keyfile: str | None = None
    kafka_ssl_key_password: SecretStr | None = None
    # Certificate verification is always on; only the hostname check can be
    # disabled, and only in development/test.
    kafka_ssl_check_hostname: bool = True
    kafka_ssl_minimum_version: KafkaTlsMinimumVersion = "TLSv1.3"
    kafka_allow_plaintext: bool = False

    # Topic durability, applied to the GPS topic and both dead-letter topics
    # (see app.infrastructure.kafka_topics). Producers always use acks=all, so
    # a write is acknowledged only once min.insync.replicas replicas have it;
    # with fewer in-sync replicas the broker refuses the write (503 / retry)
    # instead of acknowledging it. Production: replication 3, min ISR 2.
    kafka_min_insync_replicas: int = Field(default=1, ge=1, le=1000)
    # 7 days. Also the redelivery/rebuild horizon (see RETENTION_MINIMUM_DAYS).
    kafka_gps_retention_ms: int = Field(default=604_800_000, ge=3_600_000)
    # 30 days: quarantined envelopes must outlive triage and DLQ replay.
    kafka_dlq_retention_ms: int = Field(default=2_592_000_000, ge=86_400_000)
    # reconcile: fix drifted min.insync.replicas/retention.ms at startup.
    # verify: refuse to start on drift (topics owned by an operator/GitOps).
    kafka_topic_config_mode: Literal["reconcile", "verify"] = "reconcile"

    # Event-time integrity (see app.services.event_time). An observation whose
    # device ``recorded_at`` is later than the trusted server receive time plus
    # this skew is rejected everywhere (API, both consumers, DLQ replay, Redis
    # and every PostgreSQL reader). The ceiling of one hour matches the
    # database constraint ``ck_gps_telemetry_recorded_at_not_future``.
    gps_max_future_skew_seconds: int = Field(default=300, ge=0, le=3_600)
    # Physically implausible speeds are rejected with the same paths.
    gps_max_speed_kmh: float = Field(default=400.0, gt=0, le=2_000)

    # Standalone GPS consumer worker (``python -m app.workers.gps_worker``).
    kafka_consumer_group_id: str = Field(
        default="fleetpulse-gps-processors", min_length=1, max_length=249
    )
    kafka_gps_dlq_topic: str = Field(default="gps.events.dlq", min_length=1, max_length=249)
    kafka_max_processing_attempts: int = Field(default=3, ge=1, le=10)
    kafka_retry_delay_seconds: float = Field(default=1.0, ge=0)
    kafka_consumer_poll_timeout_seconds: float = Field(default=1.0, gt=0)

    # The evaluation worker (geofences, route deviation) reads the same topic
    # as the persistence worker but in its own consumer group, so each group
    # receives every event and a slow evaluator never delays persistence.
    kafka_evaluation_consumer_group_id: str = Field(
        default="fleetpulse-evaluation", min_length=1, max_length=249
    )
    # Events the evaluator cannot process go to their own dead-letter topic so
    # they are never mixed up with persistence failures.
    kafka_evaluation_dlq_topic: str = Field(
        default="gps.events.evaluation.dlq", min_length=1, max_length=249
    )

    # Redis stores the live vehicle-location projection (latest location plus
    # a GEO index). The URL is a SecretStr so a password never appears in
    # reprs or logs. The API and the standalone GPS worker each own one client
    # lifecycle; the worker requires Redis and fails startup without it.
    redis_enabled: bool = True
    # Compose publishes the Redis container's 6379 on host port 6380 so it does
    # not collide with a Redis already running on the developer machine. The
    # default therefore points at the *host* mapping; a deployment that maps a
    # different port only has to set REDIS_URL.
    redis_url: SecretStr = SecretStr("redis://localhost:6380/0")
    redis_connect_timeout_seconds: float = Field(default=2.0, gt=0)
    redis_socket_timeout_seconds: float = Field(default=2.0, gt=0)
    redis_max_connections: int = Field(default=20, ge=1, le=1000)
    redis_key_prefix: str = Field(default="fleetpulse", min_length=1, max_length=64)
    # A location is stale when ``now - recorded_at`` exceeds this threshold.
    # This is deliberately not a Redis key TTL: the last known position stays
    # queryable and is marked stale instead of disappearing.
    redis_location_stale_after_seconds: int = Field(default=60, ge=1)
    # Read-API limits. The route layer also applies hard upper bounds so a
    # misconfigured deployment can never request an unbounded Redis scan.
    # Minimums keep the route defaults (20 and 50) valid for every deployment.
    redis_location_max_page_size: int = Field(default=100, ge=20, le=500)
    redis_location_nearby_max_radius_km: float = Field(default=100.0, gt=0)
    redis_location_nearby_max_limit: int = Field(default=500, ge=50, le=500)

    # Managed replay jobs (``python -m app.workers.replay_worker``). A running
    # job holds a lease that every checkpoint extends; when a worker dies the
    # lease expires and another worker resumes from the persisted cursor.
    replay_job_lease_seconds: int = Field(default=60, ge=5, le=3600)
    replay_job_poll_interval_seconds: float = Field(default=2.0, gt=0)
    replay_job_max_attempts: int = Field(default=3, ge=1, le=20)
    replay_job_retry_backoff_seconds: float = Field(default=5.0, ge=0)
    # Rebuild: rows received within this margin before the rebuild watermark
    # are replayed again during catch-up, and the superseded Redis namespace
    # is kept for the grace period so in-flight readers finish before it is
    # deleted.
    projection_catchup_margin_seconds: int = Field(default=300, ge=0)
    projection_cleanup_grace_seconds: float = Field(default=30.0, ge=0)

    # Durable dead-letter registry (``python -m app.workers.dlq_replay_worker``).
    # The registry keeps metadata and a bounded payload copy; larger payloads
    # stay only in Kafka and are read back by their DLQ coordinates. Payload
    # bytes are purged after the retention period while metadata is kept.
    dlq_registry_enabled: bool = True
    dlq_payload_max_bytes: int = Field(default=262_144, ge=1_024, le=16_777_216)
    dlq_payload_retention_days: int = Field(default=30, ge=1, le=3650)
    dlq_replay_lease_seconds: int = Field(default=60, ge=5, le=3600)
    dlq_replay_poll_interval_seconds: float = Field(default=2.0, gt=0)
    dlq_replay_max_attempts: int = Field(default=5, ge=1, le=50)
    dlq_replay_backoff_seconds: float = Field(default=2.0, ge=0)
    dlq_replay_backoff_max_seconds: float = Field(default=60.0, ge=0)
    dlq_replay_confirmation_interval_seconds: float = Field(default=5.0, gt=0)
    dlq_replay_confirmation_timeout_seconds: int = Field(default=300, ge=1)

    # ------------------------------------------------------------------
    # Distributed tracing (OpenTelemetry, OTLP/HTTP). Off by default; when
    # enabled, every process exports spans to the collector endpoint.
    # OTEL_SERVICE_NAME overrides the per-process default service name.
    # ------------------------------------------------------------------
    tracing_enabled: bool = False
    otel_service_name: str | None = Field(default=None, min_length=1, max_length=100)
    otel_exporter_otlp_endpoint: str = Field(default="http://localhost:4318", min_length=1)
    otel_traces_sampler_ratio: float = Field(default=1.0, ge=0.0, le=1.0)
    otel_exporter_timeout_seconds: float = Field(default=5.0, gt=0, le=60)

    # ------------------------------------------------------------------
    # Data lifecycle / retention (``python -m app.workers.retention_worker``).
    # Disabled by default: deleting history is an explicit operator decision.
    # Every period is in days; 0 keeps that data forever (policy disabled).
    # Dry runs and previews work regardless of RETENTION_ENABLED.
    # ------------------------------------------------------------------
    retention_enabled: bool = False
    retention_interval_seconds: int = Field(default=86_400, ge=300, le=2_592_000)
    retention_batch_size: int = Field(default=1_000, ge=1, le=10_000)
    retention_batch_pause_seconds: float = Field(default=0.05, ge=0, le=60)
    retention_max_batches_per_policy: int = Field(default=10_000, ge=1, le=1_000_000)
    retention_lease_seconds: int = Field(default=120, ge=10, le=3_600)
    retention_poll_interval_seconds: float = Field(default=5.0, gt=0)
    retention_gps_telemetry_days: int = Field(default=90, ge=0, le=36_500)
    retention_gps_telemetry_keep_latest_per_vehicle: bool = True
    retention_gps_telemetry_action: Literal["delete", "archive"] = "delete"
    retention_alerts_days: int = Field(default=180, ge=0, le=36_500)
    retention_audit_events_days: int = Field(default=365, ge=0, le=36_500)
    retention_dlq_messages_days: int = Field(default=90, ge=0, le=36_500)
    retention_job_history_days: int = Field(default=30, ge=0, le=36_500)
    retention_notifications_days: int = Field(default=90, ge=0, le=36_500)

    # Operational alerts. A vehicle is inactive when its newest telemetry is at
    # least this old. Route deviation compares a position with the straight
    # great-circle corridor between shipment origin and destination.
    alert_inactivity_threshold_seconds: int = Field(default=900, ge=60)
    alert_monitor_interval_seconds: float = Field(default=60.0, ge=1)
    # Safe-by-default scanning. The monitor refuses to start unless it is told what
    # to watch: an explicit list of vehicle ids (comma separated) *or* the whole
    # fleet. Old test data and decommissioned vehicles in a shared database would
    # otherwise all raise alerts on the first run.
    alert_monitor_vehicle_ids: str = ""
    alert_monitor_fleet_scope: bool = False
    # Vehicles silent for longer than this are dormant, not "newly inactive", and
    # are never alerted (historical data, retired vehicles). Must exceed the threshold.
    alert_inactivity_max_age_seconds: int = Field(default=86_400, ge=120, le=31_536_000)
    # A freshly started monitor raises no new alerts for this long, giving a
    # recovering ingestion pipeline time to persist its backlog (silence measured
    # while the pipeline was down says nothing about the vehicles). Resolving
    # continues. Not applied to ``--once``.
    alert_monitor_startup_grace_seconds: int = Field(default=300, ge=0, le=86_400)
    route_deviation_enabled: bool = True
    route_deviation_threshold_meters: float = Field(default=2000.0, gt=0, le=100_000)
    route_deviation_min_consecutive_events: int = Field(default=3, ge=1, le=100)
    # A deviation alert is auto-resolved once the vehicle is within
    # ``threshold * clear_ratio`` of the route (hysteresis against flapping).
    route_deviation_clear_ratio: float = Field(default=0.8, gt=0, le=1)
    # How long geofence/shipment definitions are cached by the evaluation worker.
    # A new or changed geofence takes effect within this time; 0 disables caching.
    evaluation_cache_ttl_seconds: float = Field(default=5.0, ge=0, le=3600)

    # Shipment intelligence (ETA, delivery-window delay, trips and stops). Runs in
    # the evaluation worker on every GPS event and, for vehicles that have gone
    # quiet, in the alert monitor's periodic sweep. All thresholds are documented
    # in docs/intelligence.md; the cross-field rules are enforced at startup.
    intelligence_enabled: bool = True
    # Route plans: straight-line planned duration, and the default ETA speed.
    intelligence_planning_speed_kmph: float = Field(default=50.0, gt=0, le=200)
    intelligence_eta_min_speed_kmph: float = Field(default=10.0, gt=0, le=200)
    intelligence_eta_max_speed_kmph: float = Field(default=110.0, gt=0, le=300)
    # GPS younger than ``fresh`` gives full confidence; older than ``stale``, low.
    intelligence_eta_fresh_seconds: int = Field(default=300, ge=10, le=86_400)
    intelligence_eta_stale_seconds: int = Field(default=1800, ge=20, le=604_800)
    # ``shipment.eta.updated`` is emitted when the ETA moves at least this much.
    intelligence_eta_change_event_seconds: int = Field(default=300, ge=0, le=86_400)
    # Delay classification against the delivery deadline.
    intelligence_at_risk_margin_seconds: int = Field(default=900, ge=0, le=86_400)
    intelligence_severe_delay_seconds: int = Field(default=3600, ge=1, le=604_800)
    intelligence_delay_hysteresis_seconds: int = Field(default=300, ge=0, le=86_400)
    # Raise SHIPMENT_DELAY alerts already at "at risk" (default: delayed and worse).
    intelligence_at_risk_alerts_enabled: bool = False
    # Trip and stop detection.
    intelligence_moving_speed_kmph: float = Field(default=5.0, gt=0, le=50)
    intelligence_stationary_radius_meters: float = Field(default=75.0, gt=0, le=5000)
    intelligence_stop_min_seconds: int = Field(default=180, ge=10, le=86_400)
    intelligence_prolonged_stop_seconds: int = Field(default=1200, ge=20, le=604_800)
    intelligence_trip_end_stop_seconds: int = Field(default=3600, ge=30, le=604_800)
    intelligence_max_gap_seconds: int = Field(default=900, ge=10, le=86_400)
    intelligence_arrival_radius_meters: float = Field(default=250.0, gt=0, le=10_000)
    # Re-evaluate ETA freshness and deadlines of quiet shipments in each alert
    # monitor cycle (a vehicle that stops reporting still becomes "delayed").
    intelligence_sweep_enabled: bool = True
    intelligence_sweep_batch_size: int = Field(default=500, ge=1, le=10_000)

    # Host header allow-list (comma separated). ``*`` allows any host and is
    # rejected for staging/production, where Host-header attacks matter.
    allowed_hosts: str = Field(default="*", min_length=1)

    # Largest accepted request body. Larger bodies are refused with 413 before
    # they are read (declared Content-Length) or as soon as the streamed size
    # exceeds it (chunked uploads). The largest legitimate body is a geofence
    # polygon, far below the 1 MiB default.
    max_request_body_bytes: int = Field(default=1_048_576, ge=1_024, le=67_108_864)

    # Reverse proxies (load balancer / ingress controller) allowed to report
    # the client address through X-Forwarded-For and the scheme through
    # X-Forwarded-Proto: comma separated IP addresses or CIDR ranges. Empty
    # (the default) trusts no proxy, so the client is the TCP peer. Set it to
    # the ingress controller's pod/node range only; a broader range lets any
    # client in it forge its address and evade per-client rate limits.
    # Wildcards and catch-all ranges are refused.
    trusted_proxy_cidrs: str = Field(default="", max_length=4096)

    # How long an Idempotency-Key is remembered (geofence creation, device
    # credential issuance). A retry after this is treated as a new request.
    idempotency_key_ttl_hours: int = Field(default=24, ge=1, le=720)

    # ------------------------------------------------------------------
    # Authentication and authorization.
    #
    # Access tokens are short-lived HS256 JWTs. Refresh tokens are opaque
    # random strings whose SHA-256 hash is stored server-side, so they can be
    # rotated and revoked. ``auth_enabled`` defaults to true; staging and
    # production must configure a real signing secret (see the model
    # validator). The ephemeral development secret is never persisted and a
    # restart invalidates every issued token.
    # ------------------------------------------------------------------
    auth_enabled: bool = True
    auth_jwt_secret: SecretStr = Field(default_factory=lambda: _EPHEMERAL_JWT_SECRET)
    auth_jwt_algorithm: JwtAlgorithm = "HS256"
    auth_jwt_issuer: str = Field(default="fleetpulse", min_length=1, max_length=100)
    auth_jwt_audience: str = Field(default="fleetpulse-api", min_length=1, max_length=100)
    auth_access_token_ttl_seconds: int = Field(default=900, ge=60, le=86_400)
    auth_refresh_token_ttl_seconds: int = Field(default=604_800, ge=300, le=31_536_000)
    # The web application's session cookie (``/auth/session``). Browsers accept
    # Secure cookies on http://localhost, so this stays on in development too;
    # it is only needed off for plain HTTP under another host name.
    auth_session_cookie_secure: bool = True
    auth_password_min_length: int = Field(default=12, ge=8, le=128)
    # Failed-login limiter. With Redis enabled the budget is shared by every
    # API replica (Redis keys under ``<REDIS_KEY_PREFIX>:ratelimit:``); if
    # Redis is unreachable each process falls back to its own in-memory
    # window, so brute force stays bounded per replica instead of unbounded.
    auth_login_rate_limit_enabled: bool = True
    auth_login_rate_limit_attempts: int = Field(default=5, ge=1, le=100)
    auth_login_rate_limit_window_seconds: float = Field(default=60.0, gt=0, le=3600)
    # Public self-registration only ever creates a viewer. Administrators
    # provision users (and grant roles) through the user-management API.
    auth_allow_public_registration: bool = False

    # Organizations. Self-registration creates an organization together with
    # its owner account; while it is off only a platform operator can create
    # organizations. Both budgets are per client address, across replicas.
    organization_self_registration_enabled: bool = False
    organization_registration_rate_limit_per_hour: int = Field(default=10, ge=1, le=10_000)
    #: Failed invitation look-ups (unknown, used or expired token).
    invitation_failure_limit_attempts: int = Field(default=10, ge=1, le=1000)
    invitation_failure_limit_window_seconds: float = Field(default=60.0, gt=0, le=3600)
    # Optional automated bootstrap: when both values are set and the users
    # table is empty, the application creates one fleet_admin at startup.
    auth_bootstrap_admin_email: str | None = None
    auth_bootstrap_admin_password: SecretStr | None = None
    # Long-lived token used by trusted machine clients (for example a
    # telematics gateway) through the X-Service-Token header. It grants only
    # the service permission set, never user administration.
    internal_service_token: SecretStr | None = None
    # Optional bearer token for Prometheus. When unset the scrape endpoints
    # remain unauthenticated (bind them to the monitoring network only).
    metrics_auth_token: SecretStr | None = None

    # ------------------------------------------------------------------
    # Device identity and ingestion protection.
    #
    # Each telematics device authenticates with its own credential
    # (``X-Device-Token: fpd_<key id>.<secret>``) bound to exactly one
    # vehicle; only the SHA-256 digest of the secret is stored. Once a
    # vehicle has an active device credential, no shared credential (service
    # token or human user) may ingest GPS for it. ``GPS_INGEST_REQUIRE_DEVICE_
    # CREDENTIALS=true`` goes further and accepts GPS only from devices.
    # ------------------------------------------------------------------
    gps_ingest_require_device_credentials: bool = False
    device_credential_default_ttl_days: int = Field(default=90, ge=1, le=3650)
    device_credential_max_ttl_days: int = Field(default=365, ge=1, le=3650)
    # Two lets an operator rotate with overlap; one forbids any overlap.
    device_credential_max_active_per_vehicle: int = Field(default=2, ge=1, le=10)
    # Longest time a rotated credential may keep working after its successor
    # is issued (the request chooses within this bound; 0 = immediate).
    device_credential_rotation_max_grace_seconds: int = Field(default=86_400, ge=0, le=604_800)
    # ``last_used_at`` is written at most this often per credential, so
    # authentication does not turn every GPS event into a database write.
    device_credential_last_used_resolution_seconds: int = Field(default=300, ge=1, le=86_400)
    # Per-vehicle GPS ingestion budget for device principals (GCRA in Redis,
    # shared by every API replica): sustained rate plus an instantaneous burst.
    device_ingest_rate_limit_enabled: bool = True
    device_ingest_rate_limit_per_minute: int = Field(default=120, ge=1, le=60_000)
    device_ingest_rate_limit_burst: int = Field(default=20, ge=1, le=10_000)
    # Failed device authentications per presented key id (or client address
    # when the token is malformed) before answering 429.
    device_auth_failure_limit_attempts: int = Field(default=10, ge=1, le=1000)
    device_auth_failure_limit_window_seconds: float = Field(default=60.0, gt=0, le=3600)
    # Redis-backed duplicate guard for GPS ingestion: a repeated event id with
    # the same payload is acknowledged without being published again; the
    # same event id with a different payload is refused (409). 0 disables.
    gps_ingest_dedupe_ttl_seconds: int = Field(default=600, ge=0, le=86_400)
    # How long a GPS event id stays claimed while its first submission is
    # being published to Kafka. Bounds how long a crashed request can block a
    # resend of the same event; must exceed the Kafka delivery timeout.
    gps_ingest_dedupe_claim_seconds: int = Field(default=60, ge=5, le=3_600)

    # Notifications. Events are queued in PostgreSQL with the change they
    # describe; `python -m app.workers.notification_worker` turns them into
    # in-app notifications and e-mails. false stops queueing (API and workers).
    notifications_enabled: bool = True
    notification_poll_interval_seconds: float = Field(default=2.0, gt=0, le=60)
    notification_batch_size: int = Field(default=100, ge=1, le=1_000)
    # An event that could not be processed for this long (worker down) is no
    # longer news: it creates no notification, and its e-mail is not sent.
    notification_max_age_hours: int = Field(default=24, ge=1, le=720)
    # Attempts to turn one event into notifications before it is set aside.
    notification_event_max_attempts: int = Field(default=5, ge=1, le=50)
    # How often maintenance dates, licences and devices are checked.
    notification_sweep_interval_seconds: float = Field(default=300.0, ge=10, le=86_400)
    notification_maintenance_due_days: int = Field(default=3, ge=0, le=90)

    # E-mail delivery. "disabled" queues no e-mail; "capture" writes messages to
    # EMAIL_CAPTURE_DIR and sends nothing (development and test only); "smtp"
    # sends through SMTP_HOST. Credentials come from the environment only.
    email_provider: Literal["disabled", "capture", "smtp"] = "disabled"
    email_from_address: str | None = Field(default=None, max_length=320)
    email_from_name: str = Field(default="FleetPulse", min_length=1, max_length=100)
    email_capture_dir: str | None = None
    smtp_host: str | None = Field(default=None, max_length=255)
    smtp_port: int = Field(default=587, ge=1, le=65535)
    # starttls: upgrade a plain connection (587); tls: encrypted from the start
    # (465); none: unencrypted, refused in staging/production.
    smtp_security: Literal["starttls", "tls", "none"] = "starttls"
    smtp_username: str | None = Field(default=None, max_length=320)
    smtp_password: SecretStr | None = None
    smtp_timeout_seconds: float = Field(default=15.0, gt=0, le=120)
    # Messages sent at the same time (one connection each).
    email_concurrency: int = Field(default=4, ge=1, le=50)
    email_max_attempts: int = Field(default=12, ge=1, le=50)
    email_retry_backoff_seconds: float = Field(default=30.0, gt=0, le=3_600)
    email_retry_backoff_max_seconds: float = Field(default=3_600.0, gt=0, le=86_400)
    # A delivery whose worker died is taken over after this long.
    email_lease_seconds: int = Field(default=120, ge=10, le=3_600)
    # Per recipient; the excess stays in the inbox and is not e-mailed.
    email_max_per_recipient_per_hour: int = Field(default=30, ge=1, le=10_000)
    # Invitations one organization may have e-mailed in 24 hours.
    email_max_invitations_per_day: int = Field(default=100, ge=1, le=100_000)
    # Shown in e-mails as the place to sign in; never carries a token.
    app_public_url: str | None = Field(default=None, max_length=500)

    # Analytics. Every report covers at most this many days.
    analytics_max_range_days: int = Field(default=366, ge=1, le=1_100)
    # One analytics statement; replaces API_DB_STATEMENT_TIMEOUT_MS for these
    # queries. Over it the request is answered with 503 ``database_timeout``.
    analytics_statement_timeout_ms: int = Field(default=10_000, ge=100, le=600_000)
    # Reports computed at the same time in one API process. The others wait
    # without a database connection, so analytics never starves the rest.
    analytics_max_concurrent: int = Field(default=3, ge=1, le=50)
    analytics_queue_timeout_seconds: float = Field(default=10.0, gt=0, le=120)
    # How long an answer is reused (Redis, per organization). 0 disables it.
    analytics_cache_ttl_seconds: int = Field(default=60, ge=0, le=3_600)
    # Drivers and routes with fewer measured deliveries get counts but no rate.
    analytics_min_sample_size: int = Field(default=5, ge=1, le=1_000)
    # A larger export is refused, never cut off.
    analytics_export_max_rows: int = Field(default=50_000, ge=1, le=500_000)

    # Scheduled reports, produced by the notification worker.
    report_max_schedules_per_organization: int = Field(default=20, ge=1, le=1_000)
    report_max_attempts: int = Field(default=5, ge=1, le=50)
    report_retry_backoff_seconds: float = Field(default=60.0, gt=0, le=3_600)
    # A report whose worker died is taken over after this long.
    report_lease_seconds: int = Field(default=300, ge=10, le=3_600)
    # Finished reports are deleted with their files after this many days.
    report_retention_days: int = Field(default=90, ge=1, le=3_650)

    # Degraded mode for the shared (Redis) rate limits. When Redis is
    # unavailable each API process enforces a local budget equal to the
    # configured limit divided by this number, so the fleet-wide total stays
    # near the configured limit while every replica is healthy. Set it to the
    # maximum number of API processes (replicas x workers per pod, including
    # rolling-update surge). 1 keeps the full budget per process.
    rate_limit_fallback_replicas: int = Field(default=1, ge=1, le=1_000)

    @field_validator("alert_monitor_vehicle_ids", mode="before")
    @classmethod
    def _validate_monitor_vehicle_ids(cls, value: object) -> object:
        if not isinstance(value, str):
            return value
        cleaned = ",".join(part.strip() for part in value.split(",") if part.strip())
        for part in cleaned.split(",") if cleaned else []:
            try:
                UUID(part)
            except ValueError as exc:
                raise ValueError(
                    "ALERT_MONITOR_VEHICLE_IDS must be a comma-separated list of UUIDs"
                ) from exc
        return cleaned

    @property
    def monitor_vehicle_ids(self) -> list[UUID]:
        """The configured inactivity-monitor scope as UUIDs (empty when unset)."""
        return [UUID(part) for part in self.alert_monitor_vehicle_ids.split(",") if part]

    @property
    def allowed_host_list(self) -> list[str]:
        return [part.strip() for part in self.allowed_hosts.split(",") if part.strip()]

    @property
    def trusted_proxy_list(self) -> list[str]:
        return [part.strip() for part in self.trusted_proxy_cidrs.split(",") if part.strip()]

    @model_validator(mode="after")
    def _validate_consistency(self) -> "Settings":
        """Reject combinations that would silently misbehave at runtime."""
        if self.kafka_evaluation_consumer_group_id == self.kafka_consumer_group_id:
            raise ValueError(
                "KAFKA_EVALUATION_CONSUMER_GROUP_ID must differ from KAFKA_CONSUMER_GROUP_ID: "
                "a shared group would split events between the two workers"
            )
        if self.kafka_evaluation_dlq_topic in (self.kafka_gps_topic, self.kafka_gps_dlq_topic):
            raise ValueError(
                "KAFKA_EVALUATION_DLQ_TOPIC must differ from the GPS and GPS dead-letter topics"
            )
        if self.replay_job_poll_interval_seconds >= self.replay_job_lease_seconds:
            raise ValueError(
                "REPLAY_JOB_POLL_INTERVAL_SECONDS must be shorter than REPLAY_JOB_LEASE_SECONDS"
            )
        if self.dlq_replay_poll_interval_seconds >= self.dlq_replay_lease_seconds:
            raise ValueError(
                "DLQ_REPLAY_POLL_INTERVAL_SECONDS must be shorter than DLQ_REPLAY_LEASE_SECONDS"
            )
        if self.dlq_replay_backoff_max_seconds < self.dlq_replay_backoff_seconds:
            raise ValueError(
                "DLQ_REPLAY_BACKOFF_MAX_SECONDS must not be shorter than DLQ_REPLAY_BACKOFF_SECONDS"
            )
        if (
            self.dlq_replay_confirmation_interval_seconds
            >= self.dlq_replay_confirmation_timeout_seconds
        ):
            raise ValueError(
                "DLQ_REPLAY_CONFIRMATION_INTERVAL_SECONDS must be shorter than "
                "DLQ_REPLAY_CONFIRMATION_TIMEOUT_SECONDS"
            )
        if self.dlq_payload_max_bytes > 16_777_216:  # pragma: no cover - Field bound
            raise ValueError("DLQ_PAYLOAD_MAX_BYTES is too large")
        if self.retention_poll_interval_seconds >= self.retention_lease_seconds:
            raise ValueError(
                "RETENTION_POLL_INTERVAL_SECONDS must be shorter than RETENTION_LEASE_SECONDS"
            )
        for name, minimum in RETENTION_MINIMUM_DAYS.items():
            days = int(getattr(self, name))
            if 0 < days < minimum:
                raise ValueError(
                    f"{name.upper()} must be 0 (keep forever) or at least {minimum} days"
                )
        if (
            self.retention_dlq_messages_days
            and self.retention_dlq_messages_days < self.dlq_payload_retention_days
        ):
            raise ValueError(
                "RETENTION_DLQ_MESSAGES_DAYS must not be shorter than DLQ_PAYLOAD_RETENTION_DAYS: "
                "metadata must outlive the replayable payload copy"
            )
        if self.otel_exporter_otlp_endpoint and not self.otel_exporter_otlp_endpoint.startswith(
            ("http://", "https://")
        ):
            raise ValueError("OTEL_EXPORTER_OTLP_ENDPOINT must be an http(s) URL")
        if self.alert_inactivity_max_age_seconds <= self.alert_inactivity_threshold_seconds:
            raise ValueError(
                "ALERT_INACTIVITY_MAX_AGE_SECONDS must exceed ALERT_INACTIVITY_THRESHOLD_SECONDS"
            )
        if self.alert_monitor_interval_seconds >= self.alert_inactivity_threshold_seconds:
            raise ValueError(
                "ALERT_MONITOR_INTERVAL_SECONDS must be shorter than "
                "ALERT_INACTIVITY_THRESHOLD_SECONDS"
            )
        self._validate_intelligence()
        self._validate_email()
        if self.monitor_vehicle_ids and self.alert_monitor_fleet_scope:
            raise ValueError(
                "ALERT_MONITOR_VEHICLE_IDS and ALERT_MONITOR_FLEET_SCOPE are mutually exclusive"
            )
        if self.app_env in ("staging", "production") and "*" in self.allowed_host_list:
            raise ValueError(
                "ALLOWED_HOSTS must list explicit hosts (no '*') in staging/production"
            )
        secret = self.auth_jwt_secret.get_secret_value()
        if len(secret) < 32:
            raise ValueError("AUTH_JWT_SECRET must be at least 32 characters")
        lowered = secret.lower()
        if any(marker in lowered for marker in _INSECURE_SECRET_MARKERS):
            raise ValueError("AUTH_JWT_SECRET must not use a documented placeholder value")
        if self.app_env in ("staging", "production"):
            if not self.auth_enabled:
                raise ValueError(
                    "AUTH_ENABLED must be true in staging/production: "
                    "authentication cannot be disabled outside development and test"
                )
            if self.auth_jwt_secret.get_secret_value() == _EPHEMERAL_JWT_SECRET.get_secret_value():
                raise ValueError(
                    "AUTH_JWT_SECRET must be configured in staging/production; "
                    "the ephemeral development secret is not persisted"
                )
            if not self.auth_session_cookie_secure:
                raise ValueError("AUTH_SESSION_COOKIE_SECURE must be true in staging/production")
        if self.auth_access_token_ttl_seconds >= self.auth_refresh_token_ttl_seconds:
            raise ValueError(
                "AUTH_ACCESS_TOKEN_TTL_SECONDS must be shorter than AUTH_REFRESH_TOKEN_TTL_SECONDS"
            )
        if (self.auth_bootstrap_admin_email is None) != (
            self.auth_bootstrap_admin_password is None
        ):
            raise ValueError(
                "AUTH_BOOTSTRAP_ADMIN_EMAIL and AUTH_BOOTSTRAP_ADMIN_PASSWORD "
                "must be configured together"
            )
        if self.auth_bootstrap_admin_password is not None:
            bootstrap_password = self.auth_bootstrap_admin_password.get_secret_value()
            if len(bootstrap_password) < self.auth_password_min_length:
                raise ValueError(
                    "AUTH_BOOTSTRAP_ADMIN_PASSWORD is shorter than AUTH_PASSWORD_MIN_LENGTH"
                )
        if (
            self.internal_service_token is not None
            and len(self.internal_service_token.get_secret_value()) < 32
        ):
            raise ValueError("INTERNAL_SERVICE_TOKEN must be at least 32 characters")
        if (
            self.metrics_auth_token is not None
            and len(self.metrics_auth_token.get_secret_value()) < 16
        ):
            raise ValueError("METRICS_AUTH_TOKEN must be at least 16 characters")
        if self.device_credential_default_ttl_days > self.device_credential_max_ttl_days:
            raise ValueError(
                "DEVICE_CREDENTIAL_DEFAULT_TTL_DAYS must not exceed DEVICE_CREDENTIAL_MAX_TTL_DAYS"
            )
        self._validate_trusted_proxies()
        if self.gps_ingest_dedupe_claim_seconds <= self.kafka_delivery_timeout_seconds:
            raise ValueError(
                "GPS_INGEST_DEDUPE_CLAIM_SECONDS must exceed KAFKA_DELIVERY_TIMEOUT_SECONDS: "
                "a claim that expires mid-publish would let a resend publish twice"
            )
        if self.gps_ingest_dedupe_claim_seconds > self.gps_ingest_dedupe_ttl_seconds > 0:
            raise ValueError(
                "GPS_INGEST_DEDUPE_CLAIM_SECONDS must not exceed GPS_INGEST_DEDUPE_TTL_SECONDS"
            )
        if self.gps_ingest_require_device_credentials and not self.auth_enabled:
            raise ValueError(
                "GPS_INGEST_REQUIRE_DEVICE_CREDENTIALS needs AUTH_ENABLED=true: "
                "device identity cannot be enforced with authentication disabled"
            )
        self._validate_kafka()
        return self

    def _validate_intelligence(self) -> None:
        # Builds the engine's own configuration objects, which own the rules
        # (speed ordering, fresh < stale, stop < prolonged < trip end ...).
        from app.services.intelligence.config import IntelligenceConfig

        try:
            IntelligenceConfig.from_settings(self)
        except ValueError as exc:
            raise ValueError(f"invalid INTELLIGENCE_* settings: {exc}") from exc

    def _validate_email(self) -> None:
        deployed = self.app_env in ("staging", "production")
        if (self.smtp_username is None) != (self.smtp_password is None):
            raise ValueError("SMTP_USERNAME and SMTP_PASSWORD must be configured together")
        if self.email_retry_backoff_max_seconds < self.email_retry_backoff_seconds:
            raise ValueError(
                "EMAIL_RETRY_BACKOFF_MAX_SECONDS must not be shorter than "
                "EMAIL_RETRY_BACKOFF_SECONDS"
            )
        if self.email_lease_seconds <= 2 * self.smtp_timeout_seconds:
            raise ValueError(
                "EMAIL_LEASE_SECONDS must exceed twice SMTP_TIMEOUT_SECONDS: a lease that "
                "expires while a message is being sent would send it twice"
            )
        if self.app_public_url is not None and not self.app_public_url.startswith(
            ("https://",) if deployed else ("http://", "https://")
        ):
            raise ValueError("APP_PUBLIC_URL must be an https URL (http only in development)")
        if self.email_provider == "disabled":
            return
        if self.email_from_address is None or not is_email_address(self.email_from_address):
            raise ValueError(
                f"EMAIL_PROVIDER={self.email_provider} needs a valid EMAIL_FROM_ADDRESS"
            )
        if self.email_provider == "capture":
            if deployed:
                raise ValueError(
                    "EMAIL_PROVIDER=capture sends nothing and stores messages in plain text: "
                    "it is refused in staging/production"
                )
            if not self.email_capture_dir:
                raise ValueError("EMAIL_PROVIDER=capture needs EMAIL_CAPTURE_DIR")
            return
        if self.smtp_host is None:
            raise ValueError("EMAIL_PROVIDER=smtp needs SMTP_HOST")
        if self.smtp_security == "none" and (deployed or self.smtp_username is not None):
            raise ValueError(
                "SMTP_SECURITY=none sends messages and credentials unencrypted: use starttls "
                "or tls in staging/production and whenever SMTP_USERNAME is set"
            )

    def _validate_trusted_proxies(self) -> None:
        """Refuse proxy trust that would let any client choose its address."""
        for entry in self.trusted_proxy_list:
            if entry == "*":
                raise ValueError("TRUSTED_PROXY_CIDRS must list explicit proxies, not '*'")
            try:
                network = ipaddress.ip_network(entry, strict=False)
            except ValueError as exc:
                raise ValueError(
                    f"TRUSTED_PROXY_CIDRS entry {entry!r} is not an IP address or CIDR range"
                ) from exc
            if network.prefixlen == 0:
                raise ValueError(
                    "TRUSTED_PROXY_CIDRS must not trust every address "
                    f"({entry!r}); list the ingress controller range"
                )

    @field_validator(
        "kafka_sasl_mechanism",
        "kafka_sasl_username",
        "kafka_sasl_password",
        "kafka_ssl_cafile",
        "kafka_ssl_certfile",
        "kafka_ssl_keyfile",
        "kafka_ssl_key_password",
        "email_from_address",
        "email_capture_dir",
        "smtp_host",
        "smtp_username",
        "smtp_password",
        "app_public_url",
        mode="before",
    )
    @classmethod
    def _empty_option_is_unset(cls, value: object) -> object:
        # KAFKA_SASL_USERNAME= in an env file means "not configured".
        if isinstance(value, str) and not value.strip():
            return None
        if isinstance(value, SecretStr) and not value.get_secret_value():
            return None
        return value

    @field_validator("kafka_security_protocol", "kafka_sasl_mechanism", mode="before")
    @classmethod
    def _normalise_kafka_enums(cls, value: object) -> object:
        return value.strip().upper() if isinstance(value, str) else value

    def kafka_security(self) -> KafkaSecurity:
        """The validated transport-security options of every Kafka client."""
        return security_from_settings(self)

    def _validate_kafka(self) -> None:
        # Structure only. The SASL password itself is required when a Kafka
        # client is built (security_from_settings), so processes that never
        # touch Kafka (alert monitor, retention, replay, migrations) do not
        # need the Kafka credential Secret mounted - least privilege.
        structural = (
            self
            if self.kafka_sasl_password is not None
            or self.kafka_security_protocol not in ("SASL_SSL", "SASL_PLAINTEXT")
            else self.model_copy(update={"kafka_sasl_password": SecretStr("<checked-at-use>")})
        )
        try:
            security = security_from_settings(structural)
        except KafkaSecurityError as exc:
            raise ValueError(f"Kafka security settings are invalid: {exc}") from exc
        production_like = self.app_env in ("staging", "production")
        if production_like and security.protocol == "PLAINTEXT" and not self.kafka_allow_plaintext:
            raise ValueError(
                "KAFKA_SECURITY_PROTOCOL=PLAINTEXT is refused in staging/production: use "
                "SASL_SSL (or SSL), or set KAFKA_ALLOW_PLAINTEXT=true for a network that "
                "already encrypts and authenticates broker traffic"
            )
        if production_like and not self.kafka_ssl_check_hostname:
            raise ValueError("KAFKA_SSL_CHECK_HOSTNAME=false is refused in staging/production")
        if self.kafka_min_insync_replicas > self.kafka_gps_replication_factor:
            raise ValueError(
                "KAFKA_MIN_INSYNC_REPLICAS cannot exceed KAFKA_GPS_REPLICATION_FACTOR: every "
                "acks=all write would be refused"
            )

    @field_validator("auth_bootstrap_admin_email", mode="before")
    @classmethod
    def _normalise_bootstrap_email(cls, value: object) -> object:
        if isinstance(value, str):
            cleaned = value.strip().lower()
            return cleaned or None
        return value

    @field_validator("log_format", mode="before")
    @classmethod
    def _normalise_log_format(cls, value: object) -> object:
        return value.strip().lower() if isinstance(value, str) else value

    @field_validator("app_env", mode="before")
    @classmethod
    def _normalise_environment(cls, value: object) -> object:
        """Accept environment names in any casing, e.g. ``Development``."""
        return value.strip().lower() if isinstance(value, str) else value

    @field_validator("log_level", mode="before")
    @classmethod
    def _normalise_log_level(cls, value: object) -> object:
        """Accept log levels in any casing, e.g. ``info``."""
        return value.strip().upper() if isinstance(value, str) else value

    @field_validator("redis_key_prefix", mode="before")
    @classmethod
    def _normalise_redis_key_prefix(cls, value: object) -> object:
        """Strip whitespace and surrounding separators from the key prefix."""
        if not isinstance(value, str):
            return value
        prefix = value.strip().strip(":")
        if not prefix or any(character.isspace() for character in prefix):
            raise ValueError("redis_key_prefix must be a non-empty token without whitespace")
        return prefix

    @property
    def is_development(self) -> bool:
        """Return ``True`` when interactive API documentation should be enabled."""
        return self.app_env == "development"


@lru_cache
def get_settings() -> Settings:
    """Return the process-wide settings instance, creating it on first use."""
    return Settings()
