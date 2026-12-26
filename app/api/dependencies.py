"""FastAPI dependencies for request-scoped sessions and services."""

from typing import Annotated
from uuid import UUID

from fastapi import Depends, Request
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.security import CurrentPrincipalDep, session_factory
from app.core.config import Settings, get_settings
from app.infrastructure.database import get_db_session
from app.infrastructure.kafka_dlq import KafkaDlqPayloadReader
from app.repositories.live_location import LiveLocationRepository
from app.repositories.vehicle import VehicleRepository
from app.security.rate_limit import FailureLimiter, RequestLimiter
from app.security.tenancy import DEFAULT_ORGANIZATION_ID, NO_ORGANIZATION_ID
from app.services.alert import AlertService
from app.services.analytics.cache import AnalyticsCache
from app.services.analytics.exports import ReportExporter
from app.services.analytics.schedules import ReportScheduleService
from app.services.analytics.service import AnalyticsService
from app.services.assignment import AssignmentService
from app.services.audit import AuditService
from app.services.auth import AuthService
from app.services.device_credentials import DeviceCredentialService, IngestAuthorizer
from app.services.devices import DeviceService
from app.services.dlq_inspection import DlqInspectionService
from app.services.dlq_replay import DlqReplayService
from app.services.driver import DriverService
from app.services.driver_pairing import DriverPairingService
from app.services.fleet_overview import FleetOverviewService
from app.services.geofence import GeofenceService
from app.services.gps import GpsIngestService
from app.services.gps_dedupe import GpsDuplicateGuard
from app.services.gps_history import GpsHistoryService
from app.services.gps_publisher import GpsEventPublisher
from app.services.idempotency import IdempotencyService
from app.services.intelligence_query import IntelligenceQueryService
from app.services.invitations import InvitationService
from app.services.live_location import LiveLocationService
from app.services.maintenance import MaintenanceService
from app.services.notifications.inbox import NotificationInbox
from app.services.notifications.outbox_admin import DeliveryAdministration
from app.services.organizations import OrganizationService
from app.services.replay_jobs import ReplayJobService
from app.services.retention import RetentionService
from app.services.route import RouteService
from app.services.shipment import ShipmentService
from app.services.users import UserService
from app.services.vehicle import VehicleService

#: Vehicle ids, or ``None`` for no restriction.
LiveFleet = frozenset[UUID] | None

SessionDep = Annotated[AsyncSession, Depends(get_db_session)]


def get_app_settings(request: Request) -> Settings:
    """Return the settings instance the application was created with."""
    settings: Settings = request.app.state.settings
    return settings


def get_login_rate_limiter(request: Request) -> FailureLimiter:
    limiter: FailureLimiter = request.app.state.login_rate_limiter
    return limiter


def get_auth_service(
    session: SessionDep,
    settings: Annotated[Settings, Depends(get_app_settings)],
    limiter: Annotated[FailureLimiter, Depends(get_login_rate_limiter)],
) -> AuthService:
    return AuthService(session, settings, limiter)


def get_device_credential_service(
    session: SessionDep,
    settings: Annotated[Settings, Depends(get_app_settings)],
) -> DeviceCredentialService:
    return DeviceCredentialService(session, settings)


def get_ingest_authorizer(
    session: SessionDep,
    settings: Annotated[Settings, Depends(get_app_settings)],
) -> IngestAuthorizer:
    return IngestAuthorizer(session, settings)


def get_device_ingest_limiter(request: Request) -> RequestLimiter:
    limiter: RequestLimiter = request.app.state.device_ingest_limiter
    return limiter


def get_gps_duplicate_guard(
    request: Request,
    settings: Annotated[Settings, Depends(get_app_settings)],
) -> GpsDuplicateGuard:
    """The guard shares the application Redis client (``None`` without Redis)."""
    return GpsDuplicateGuard(
        request.app.state.shared_redis(),
        key_prefix=settings.redis_key_prefix,
        ttl_seconds=settings.gps_ingest_dedupe_ttl_seconds,
        claim_seconds=settings.gps_ingest_dedupe_claim_seconds,
    )


def get_user_service(
    session: SessionDep,
    settings: Annotated[Settings, Depends(get_app_settings)],
) -> UserService:
    return UserService(session, settings)


def get_audit_service(session: SessionDep) -> AuditService:
    return AuditService(session)


def get_organization_service(
    session: SessionDep,
    settings: Annotated[Settings, Depends(get_app_settings)],
) -> OrganizationService:
    return OrganizationService(session, settings)


def get_invitation_service(
    session: SessionDep,
    settings: Annotated[Settings, Depends(get_app_settings)],
) -> InvitationService:
    return InvitationService(session, settings)


def get_notification_inbox(
    session: SessionDep,
    settings: Annotated[Settings, Depends(get_app_settings)],
    principal: CurrentPrincipalDep,
) -> NotificationInbox:
    return NotificationInbox(session, settings, principal)


def get_analytics_service(
    request: Request,
    session: SessionDep,
    settings: Annotated[Settings, Depends(get_app_settings)],
    principal: CurrentPrincipalDep,
) -> AnalyticsService:
    """Bound to the caller's organization; there is no way to name another one."""
    return AnalyticsService(
        session,
        settings,
        principal.organization_id or NO_ORGANIZATION_ID,
        cache=AnalyticsCache(
            request.app.state.shared_redis(),
            prefix=settings.redis_key_prefix,
            ttl_seconds=settings.analytics_cache_ttl_seconds,
        ),
        gate=request.app.state.analytics_gate,
    )


def get_delivery_administration(session: SessionDep) -> DeliveryAdministration:
    return DeliveryAdministration(session)


def get_organization_registration_limiter(request: Request) -> FailureLimiter:
    limiter: FailureLimiter = request.app.state.organization_registration_limiter
    return limiter


def get_invitation_limiter(request: Request) -> FailureLimiter:
    limiter: FailureLimiter = request.app.state.invitation_limiter
    return limiter


def get_device_service(
    session: SessionDep,
    settings: Annotated[Settings, Depends(get_app_settings)],
) -> DeviceService:
    return DeviceService(session, settings)


def get_driver_pairing_service(session: SessionDep) -> DriverPairingService:
    return DriverPairingService(session)


def get_maintenance_service(
    session: SessionDep,
    settings: Annotated[Settings, Depends(get_app_settings)],
) -> MaintenanceService:
    return MaintenanceService(session, due_within_days=settings.notification_maintenance_due_days)


def get_fleet_overview_service(session: SessionDep) -> FleetOverviewService:
    return FleetOverviewService(session)


def get_vehicle_service(session: SessionDep) -> VehicleService:
    return VehicleService(session)


def get_driver_service(session: SessionDep) -> DriverService:
    return DriverService(session)


def get_shipment_service(session: SessionDep) -> ShipmentService:
    return ShipmentService(session)


def get_assignment_service(session: SessionDep) -> AssignmentService:
    return AssignmentService(session)


def get_gps_history_service(session: SessionDep) -> GpsHistoryService:
    return GpsHistoryService(session)


def get_alert_service(session: SessionDep) -> AlertService:
    return AlertService(session)


def get_geofence_service(session: SessionDep) -> GeofenceService:
    return GeofenceService(session)


def get_route_service(
    session: SessionDep,
    settings: Annotated[Settings, Depends(get_app_settings)],
) -> RouteService:
    return RouteService(session, planning_speed_kmph=settings.intelligence_planning_speed_kmph)


def get_intelligence_query_service(session: SessionDep) -> IntelligenceQueryService:
    return IntelligenceQueryService(session)


def get_idempotency_service(
    session: SessionDep,
    settings: Annotated[Settings, Depends(get_app_settings)],
) -> IdempotencyService:
    """Shares the request session, so the key commits with the operation."""
    return IdempotencyService(session, settings)


def get_replay_job_service(session: SessionDep) -> ReplayJobService:
    return ReplayJobService(session)


def get_retention_service(
    session: SessionDep,
    settings: Annotated[Settings, Depends(get_app_settings)],
) -> RetentionService:
    return RetentionService(session, settings=settings)


def get_dlq_payload_reader(
    settings: Annotated[Settings, Depends(get_app_settings)],
) -> KafkaDlqPayloadReader | None:
    """Build a group-less DLQ reader; no connection is opened until a fetch."""
    if not settings.kafka_enabled:
        return None
    return KafkaDlqPayloadReader(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        timeout_seconds=settings.kafka_consumer_poll_timeout_seconds * 10,
        security=settings.kafka_security(),
    )


def get_dlq_inspection_service(
    session: SessionDep,
    reader: Annotated[KafkaDlqPayloadReader | None, Depends(get_dlq_payload_reader)],
) -> DlqInspectionService:
    return DlqInspectionService(session, payload_reader=reader)


def get_dlq_replay_service(
    session: SessionDep,
    inspection: Annotated[DlqInspectionService, Depends(get_dlq_inspection_service)],
    settings: Annotated[Settings, Depends(get_app_settings)],
) -> DlqReplayService:
    return DlqReplayService(
        session,
        inspection=inspection,
        max_attempts=settings.dlq_replay_max_attempts,
    )


def get_gps_publisher(request: Request) -> GpsEventPublisher:
    """Return the application-scoped publisher created during lifespan startup."""
    publisher: GpsEventPublisher = request.app.state.gps_publisher
    return publisher


def get_gps_ingest_service(
    session: SessionDep,
    publisher: Annotated[GpsEventPublisher, Depends(get_gps_publisher)],
) -> GpsIngestService:
    return GpsIngestService(session, publisher)


def get_redis_client(request: Request) -> Redis:
    """Return the application-scoped Redis client created during lifespan.

    The client owns one connection pool for the whole process; dependencies
    must never create a new Redis connection per request.
    """
    client: Redis = request.app.state.redis_client
    return client


async def get_live_fleet(
    request: Request, principal: CurrentPrincipalDep, vehicle_id: UUID | None = None
) -> LiveFleet:
    """Which vehicles of the shared Redis projection the caller may see.

    Only without authentication (development) and without a selected
    organization is the projection read as a whole, without PostgreSQL. A
    request about one ``vehicle_id`` (path or query) checks only that vehicle.
    """
    if not principal.is_authenticated and principal.organization_id == DEFAULT_ORGANIZATION_ID:
        return None
    async with session_factory(request)() as session:
        return await VehicleRepository(session).ids(only=vehicle_id)


def get_live_location_service(
    client: Annotated[Redis, Depends(get_redis_client)],
) -> LiveLocationService:
    """Build the live-location service around the shared Redis client."""
    settings = get_settings()
    repository = LiveLocationRepository(client, prefix=settings.redis_key_prefix)
    return LiveLocationService(
        repository,
        stale_after_seconds=settings.redis_location_stale_after_seconds,
        max_page_size=settings.redis_location_max_page_size,
        max_nearby_radius_km=settings.redis_location_nearby_max_radius_km,
        max_nearby_limit=settings.redis_location_nearby_max_limit,
    )


VehicleServiceDep = Annotated[VehicleService, Depends(get_vehicle_service)]
DeviceServiceDep = Annotated[DeviceService, Depends(get_device_service)]
DriverPairingServiceDep = Annotated[DriverPairingService, Depends(get_driver_pairing_service)]
MaintenanceServiceDep = Annotated[MaintenanceService, Depends(get_maintenance_service)]
FleetOverviewServiceDep = Annotated[FleetOverviewService, Depends(get_fleet_overview_service)]
AnalyticsServiceDep = Annotated[AnalyticsService, Depends(get_analytics_service)]


def get_report_exporter(
    session: SessionDep,
    settings: Annotated[Settings, Depends(get_app_settings)],
    analytics: AnalyticsServiceDep,
) -> ReportExporter:
    return ReportExporter(session, settings, analytics)


def get_report_schedule_service(
    session: SessionDep,
    settings: Annotated[Settings, Depends(get_app_settings)],
    principal: CurrentPrincipalDep,
) -> ReportScheduleService:
    return ReportScheduleService(
        session,
        settings,
        principal.organization_id or NO_ORGANIZATION_ID,
        principal.user_id,
        principal.permissions,
    )


ReportExporterDep = Annotated[ReportExporter, Depends(get_report_exporter)]
ReportScheduleServiceDep = Annotated[ReportScheduleService, Depends(get_report_schedule_service)]
DriverServiceDep = Annotated[DriverService, Depends(get_driver_service)]
ShipmentServiceDep = Annotated[ShipmentService, Depends(get_shipment_service)]
AssignmentServiceDep = Annotated[AssignmentService, Depends(get_assignment_service)]
GpsHistoryServiceDep = Annotated[GpsHistoryService, Depends(get_gps_history_service)]
AlertServiceDep = Annotated[AlertService, Depends(get_alert_service)]
GeofenceServiceDep = Annotated[GeofenceService, Depends(get_geofence_service)]
IdempotencyServiceDep = Annotated[IdempotencyService, Depends(get_idempotency_service)]
ReplayJobServiceDep = Annotated[ReplayJobService, Depends(get_replay_job_service)]
RetentionServiceDep = Annotated[RetentionService, Depends(get_retention_service)]
DlqInspectionServiceDep = Annotated[DlqInspectionService, Depends(get_dlq_inspection_service)]
DlqReplayServiceDep = Annotated[DlqReplayService, Depends(get_dlq_replay_service)]
GpsEventPublisherDep = Annotated[GpsEventPublisher, Depends(get_gps_publisher)]
GpsIngestServiceDep = Annotated[GpsIngestService, Depends(get_gps_ingest_service)]
RedisClientDep = Annotated[Redis, Depends(get_redis_client)]
LiveFleetDep = Annotated[LiveFleet, Depends(get_live_fleet)]
LiveLocationServiceDep = Annotated[LiveLocationService, Depends(get_live_location_service)]
AuthServiceDep = Annotated[AuthService, Depends(get_auth_service)]
OrganizationServiceDep = Annotated[OrganizationService, Depends(get_organization_service)]
InvitationServiceDep = Annotated[InvitationService, Depends(get_invitation_service)]
NotificationInboxDep = Annotated[NotificationInbox, Depends(get_notification_inbox)]
DeliveryAdministrationDep = Annotated[DeliveryAdministration, Depends(get_delivery_administration)]
OrganizationRegistrationLimiterDep = Annotated[
    FailureLimiter, Depends(get_organization_registration_limiter)
]
InvitationLimiterDep = Annotated[FailureLimiter, Depends(get_invitation_limiter)]
UserServiceDep = Annotated[UserService, Depends(get_user_service)]
AuditServiceDep = Annotated[AuditService, Depends(get_audit_service)]
DeviceCredentialServiceDep = Annotated[
    DeviceCredentialService, Depends(get_device_credential_service)
]
IngestAuthorizerDep = Annotated[IngestAuthorizer, Depends(get_ingest_authorizer)]
DeviceIngestLimiterDep = Annotated[RequestLimiter, Depends(get_device_ingest_limiter)]
GpsDuplicateGuardDep = Annotated[GpsDuplicateGuard, Depends(get_gps_duplicate_guard)]
RouteServiceDep = Annotated[RouteService, Depends(get_route_service)]
IntelligenceQueryServiceDep = Annotated[
    IntelligenceQueryService, Depends(get_intelligence_query_service)
]
