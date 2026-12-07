"""Application configuration loaded from environment variables."""

from functools import lru_cache
from typing import Literal
from uuid import UUID

from pydantic import Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

AppEnvironment = Literal["development", "staging", "production", "test"]
LogLevel = Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]
LogFormat = Literal["text", "json"]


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
    )

    app_name: str = Field(default="FleetPulse API", min_length=1)
    app_version: str = Field(default="0.1.0", min_length=1)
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

    # SecretStr keeps the DSN (and its password) out of reprs and log output.
    # The local default has no password; set DATABASE_URL in `.env` for Docker.
    database_url: SecretStr = SecretStr("postgresql+asyncpg://fleetpulse@localhost:5432/fleetpulse")
    db_pool_size: int = Field(default=5, ge=1, le=50)
    db_max_overflow: int = Field(default=10, ge=0, le=100)
    db_pool_timeout_seconds: float = Field(default=30.0, gt=0)
    db_connect_timeout_seconds: float = Field(default=5.0, gt=0)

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
    redis_url: SecretStr = SecretStr("redis://localhost:6379/0")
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

    # Host header allow-list (comma separated). ``*`` allows any host and is
    # rejected for staging/production, where Host-header attacks matter.
    allowed_hosts: str = Field(default="*", min_length=1)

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
        if self.alert_inactivity_max_age_seconds <= self.alert_inactivity_threshold_seconds:
            raise ValueError(
                "ALERT_INACTIVITY_MAX_AGE_SECONDS must exceed ALERT_INACTIVITY_THRESHOLD_SECONDS"
            )
        if self.alert_monitor_interval_seconds >= self.alert_inactivity_threshold_seconds:
            raise ValueError(
                "ALERT_MONITOR_INTERVAL_SECONDS must be shorter than "
                "ALERT_INACTIVITY_THRESHOLD_SECONDS"
            )
        if self.monitor_vehicle_ids and self.alert_monitor_fleet_scope:
            raise ValueError(
                "ALERT_MONITOR_VEHICLE_IDS and ALERT_MONITOR_FLEET_SCOPE are mutually exclusive"
            )
        if self.app_env in ("staging", "production") and "*" in self.allowed_host_list:
            raise ValueError(
                "ALLOWED_HOSTS must list explicit hosts (no '*') in staging/production"
            )
        return self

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
