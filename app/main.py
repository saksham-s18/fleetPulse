"""FastAPI application entry point."""

import asyncio
import contextlib
import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI
from redis.asyncio import Redis
from starlette.middleware.trustedhost import TrustedHostMiddleware
from uvicorn.middleware.proxy_headers import ProxyHeadersMiddleware

from app.api.errors import register_exception_handlers
from app.api.request_guards import RequestGuardMiddleware
from app.api.routes import (
    alerts,
    analytics,
    assignments,
    audit,
    auth,
    browser_session,
    device_credentials,
    devices,
    dlq,
    drivers,
    fleet,
    geofences,
    health,
    intelligence,
    invitations,
    locations,
    metrics,
    notifications,
    organizations,
    platform,
    replay_jobs,
    reports,
    retention,
    root,
    route_plans,
    shipments,
    users,
    vehicles,
)
from app.core.config import Settings, get_settings
from app.core.logging import configure_logging
from app.infrastructure.database import check_database, create_engine, create_session_factory
from app.infrastructure.kafka import KafkaGpsEventPublisher
from app.infrastructure.kafka_security import kafka_security_problem
from app.infrastructure.kafka_topics import gps_topic_policy
from app.infrastructure.redis import RedisClient, RedisUnavailableError, check_redis
from app.observability.dependencies import DependencyCheck, DependencyMonitor
from app.observability.http import ObservabilityMiddleware
from app.observability.tracing import configure_tracing, shutdown_tracing
from app.security.rate_limit import RedisFailureLimiter, RedisRequestLimiter
from app.services.analytics.service import AnalyticsGate
from app.services.bootstrap import bootstrap_administrator
from app.services.gps_publisher import (
    GpsEventPublisher,
    GpsPublishError,
    UnavailableGpsEventPublisher,
)

logger = logging.getLogger(__name__)

API_DESCRIPTION = (
    "FleetPulse is a real-time fleet and delivery intelligence platform. "
    "It provides REST APIs for organizations and their members, vehicles, "
    "drivers, devices, maintenance, shipments and vehicle assignments, plus read "
    "APIs for the Redis live-location projection. All fleet data belongs to one "
    "organization; send X-Organization-ID to choose one if you belong to several. "
    "GPS devices authenticate with per-device credentials (X-Device-Token) "
    "bound to one vehicle; see the devices endpoints."
)


def create_app(settings: Settings | None = None) -> FastAPI:
    """Build and configure the FastAPI application."""
    resolved_settings = settings or get_settings()
    configure_logging(resolved_settings.log_level)

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        tracer_provider = configure_tracing(resolved_settings, service_name="fleetpulse-api")
        engine = create_engine(resolved_settings, api=True)
        app.state.db_engine = engine
        session_factory = create_session_factory(engine)
        app.state.db_session_factory = session_factory
        logger.info("Database engine initialized")

        if resolved_settings.auth_enabled:
            try:
                await bootstrap_administrator(session_factory, resolved_settings)
            except Exception:
                # Never log the configured credentials; a failed bootstrap must
                # stop startup rather than run with a half-provisioned identity.
                await engine.dispose()
                logger.error("Administrator bootstrap failed")
                raise

        publisher: GpsEventPublisher
        kafka_check: DependencyCheck | None = None
        if resolved_settings.kafka_enabled:
            if (problem := kafka_security_problem(resolved_settings)) is not None:
                await engine.dispose()
                logger.error("%s", problem)
                raise RuntimeError("Kafka is required but its security configuration is unusable.")
            kafka_publisher = KafkaGpsEventPublisher(
                bootstrap_servers=resolved_settings.kafka_bootstrap_servers,
                topic=resolved_settings.kafka_gps_topic,
                partitions=resolved_settings.kafka_gps_partitions,
                replication_factor=resolved_settings.kafka_gps_replication_factor,
                delivery_timeout_seconds=resolved_settings.kafka_delivery_timeout_seconds,
                security=resolved_settings.kafka_security(),
                topic_policy=gps_topic_policy(resolved_settings),
            )
            try:
                await kafka_publisher.start()
            except GpsPublishError as exc:
                # Kafka is required here: fail startup loudly but without
                # leaking connection details into the message.
                await engine.dispose()
                logger.error(
                    "Kafka GPS producer startup failed (%s); "
                    "verify KAFKA_BOOTSTRAP_SERVERS and 'docker compose up -d kafka'",
                    type(exc).__name__,
                )
                raise RuntimeError(
                    "Kafka is required but the GPS producer failed to start."
                ) from exc
            publisher = kafka_publisher
            kafka_check = kafka_publisher.is_reachable
        else:
            publisher = UnavailableGpsEventPublisher()
            logger.info("Kafka disabled: GPS ingestion will answer 503")
        app.state.gps_publisher = publisher

        # Redis is a rebuildable live-state projection. The client is created
        # once per process and shared; no connection is opened per request.
        # When disabled (unit tests), no readiness check is attempted but the
        # lazily connecting client still exists for dependency injection.
        redis = RedisClient(resolved_settings)
        app.state.redis_client = redis.client
        if resolved_settings.redis_enabled:
            try:
                await redis.start()
            except RedisUnavailableError as exc:
                await redis.close()
                await publisher.close()
                await engine.dispose()
                logger.error(
                    "Redis startup failed (%s); verify REDIS_URL and 'docker compose up -d redis'",
                    type(exc).__name__,
                )
                raise RuntimeError(
                    "Redis is required but the live-location client failed to start."
                ) from exc
        else:
            logger.info("Redis disabled: live-location startup check skipped")

        dependencies = DependencyMonitor(
            {
                "database": lambda: check_database(engine),
                "redis": (lambda: check_redis(redis.client))
                if resolved_settings.redis_enabled
                else None,
                "kafka": kafka_check,
            }
        )
        app.state.dependencies = dependencies
        monitoring = asyncio.create_task(dependencies.run(), name="dependency-monitor")

        try:
            yield
        finally:
            monitoring.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await monitoring
            await redis.close()
            await publisher.close()
            await engine.dispose()
            logger.info("Database engine disposed")
            shutdown_tracing(tracer_provider)

    app = FastAPI(
        title=resolved_settings.app_name,
        description=API_DESCRIPTION,
        version=resolved_settings.app_version,
        docs_url="/docs" if resolved_settings.is_development else None,
        redoc_url="/redoc" if resolved_settings.is_development else None,
        openapi_url="/openapi.json" if resolved_settings.is_development else None,
        lifespan=lifespan,
    )

    register_exception_handlers(app)
    # Settings and the login limiter are created once per process and exposed
    # through app.state so the reusable dependencies read this exact instance.
    app.state.settings = resolved_settings

    # Limiters share their state through Redis (one budget across replicas).
    # They read the client lazily: it is created by the lifespan, and without
    # Redis (disabled, not started, or failing) they fall back to per-process
    # state rather than failing requests.
    def shared_redis() -> Redis | None:
        if not resolved_settings.redis_enabled:
            return None
        client: Redis | None = getattr(app.state, "redis_client", None)
        return client

    prefix = resolved_settings.redis_key_prefix
    app.state.login_rate_limiter = RedisFailureLimiter(
        shared_redis,
        name="login",
        key_prefix=prefix,
        attempts=resolved_settings.auth_login_rate_limit_attempts,
        window_seconds=resolved_settings.auth_login_rate_limit_window_seconds,
        enabled=resolved_settings.auth_login_rate_limit_enabled,
        fallback_replicas=resolved_settings.rate_limit_fallback_replicas,
    )
    app.state.device_auth_limiter = RedisFailureLimiter(
        shared_redis,
        name="device_auth",
        key_prefix=prefix,
        attempts=resolved_settings.device_auth_failure_limit_attempts,
        window_seconds=resolved_settings.device_auth_failure_limit_window_seconds,
        fallback_replicas=resolved_settings.rate_limit_fallback_replicas,
    )
    app.state.organization_registration_limiter = RedisFailureLimiter(
        shared_redis,
        name="organization_registration",
        key_prefix=prefix,
        attempts=resolved_settings.organization_registration_rate_limit_per_hour,
        window_seconds=3600,
        fallback_replicas=resolved_settings.rate_limit_fallback_replicas,
    )
    app.state.invitation_limiter = RedisFailureLimiter(
        shared_redis,
        name="invitation",
        key_prefix=prefix,
        attempts=resolved_settings.invitation_failure_limit_attempts,
        window_seconds=resolved_settings.invitation_failure_limit_window_seconds,
        fallback_replicas=resolved_settings.rate_limit_fallback_replicas,
    )
    app.state.device_ingest_limiter = RedisRequestLimiter(
        shared_redis,
        name="device_ingest",
        key_prefix=prefix,
        per_minute=resolved_settings.device_ingest_rate_limit_per_minute,
        burst=resolved_settings.device_ingest_rate_limit_burst,
        enabled=resolved_settings.device_ingest_rate_limit_enabled,
        fallback_replicas=resolved_settings.rate_limit_fallback_replicas,
    )
    app.state.shared_redis = shared_redis
    # Bounds the connections and the CPU that reports can take from the fleet.
    app.state.analytics_gate = AnalyticsGate(
        resolved_settings.analytics_max_concurrent,
        resolved_settings.analytics_queue_timeout_seconds,
    )
    # Middleware runs outermost-first in reverse order of registration:
    # proxy headers -> trusted host -> observability -> request guards -> app.
    app.add_middleware(
        RequestGuardMiddleware, max_body_bytes=resolved_settings.max_request_body_bytes
    )
    # Correlation ids are always on; request metrics and the scrape endpoint
    # follow METRICS_ENABLED.
    app.add_middleware(ObservabilityMiddleware)
    if "*" not in resolved_settings.allowed_host_list:
        # A request for an unexpected host is refused before any application
        # code (or metric label) sees it.
        app.add_middleware(TrustedHostMiddleware, allowed_hosts=resolved_settings.allowed_host_list)
    if resolved_settings.trusted_proxy_list:
        # Outermost: rate limits, audit and metrics all see the client address
        # this resolves. Forwarded headers from any other peer are ignored.
        app.add_middleware(
            ProxyHeadersMiddleware, trusted_hosts=resolved_settings.trusted_proxy_list
        )

    app.include_router(root.router)
    app.include_router(health.router)
    app.include_router(auth.router, prefix="/api/v1")
    app.include_router(browser_session.router, prefix="/api/v1")
    app.include_router(users.router, prefix="/api/v1")
    app.include_router(organizations.router, prefix="/api/v1")
    app.include_router(invitations.router, prefix="/api/v1")
    app.include_router(platform.router, prefix="/api/v1")
    app.include_router(audit.router, prefix="/api/v1")
    app.include_router(vehicles.router, prefix="/api/v1")
    app.include_router(device_credentials.router, prefix="/api/v1")
    app.include_router(devices.router, prefix="/api/v1")
    app.include_router(drivers.router, prefix="/api/v1")
    app.include_router(fleet.vehicles, prefix="/api/v1")
    app.include_router(fleet.drivers, prefix="/api/v1")
    app.include_router(fleet.maintenance, prefix="/api/v1")
    app.include_router(shipments.router, prefix="/api/v1")
    app.include_router(assignments.router, prefix="/api/v1")
    app.include_router(locations.router, prefix="/api/v1")
    app.include_router(alerts.router, prefix="/api/v1")
    app.include_router(geofences.router, prefix="/api/v1")
    app.include_router(route_plans.router, prefix="/api/v1")
    app.include_router(intelligence.router, prefix="/api/v1")
    app.include_router(notifications.router, prefix="/api/v1")
    app.include_router(analytics.router, prefix="/api/v1")
    app.include_router(reports.router, prefix="/api/v1")
    app.include_router(replay_jobs.router, prefix="/api/v1")
    app.include_router(dlq.router, prefix="/api/v1")
    app.include_router(retention.router, prefix="/api/v1")
    if resolved_settings.metrics_enabled:
        app.include_router(metrics.router)

    return app


app = create_app()
