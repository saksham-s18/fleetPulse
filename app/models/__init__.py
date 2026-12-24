"""Central registration point for all SQLAlchemy ORM models.

Importing this package registers every model on ``Base.metadata`` so Alembic
can autogenerate migrations. Add new model modules to the imports below.
"""

from app.infrastructure.database import Base
from app.models.alert import Alert, AlertTransition
from app.models.device_credential import DeviceCredential
from app.models.dlq import DlqMessage, DlqReplay
from app.models.driver import Driver
from app.models.enums import (
    AlertSeverity,
    AlertStatus,
    AlertType,
    DeliveryStatus,
    DeviceStatus,
    DlqFailureCategory,
    DlqMessageStatus,
    DlqReplayStatus,
    DriverAvailability,
    DriverStatus,
    FuelType,
    GeofenceShape,
    InvitationStatus,
    MaintenanceKind,
    MaintenanceStatus,
    MembershipStatus,
    NotificationCategory,
    NotificationChannel,
    OrganizationStatus,
    ReplayJobKind,
    ReplayJobStatus,
    ReportFrequency,
    ReportKind,
    ReportRunStatus,
    RetentionPolicyName,
    RetentionPolicyStatus,
    RetentionRunStatus,
    RetentionTrigger,
    ShipmentStatus,
    VehicleStatus,
    ZoneState,
)
from app.models.fleet import Device, DriverVehicleAssignment, MaintenanceRecord
from app.models.geofence import Geofence, GeofenceVehicleState
from app.models.gps_telemetry import GpsTelemetry
from app.models.idempotency import IdempotencyKey
from app.models.intelligence import (
    IntelligenceEvent,
    ShipmentIntelligence,
    VehicleMovement,
    VehicleStop,
    VehicleTrip,
)
from app.models.notification import (
    Notification,
    NotificationDelivery,
    NotificationPreference,
)
from app.models.organization import (
    Organization,
    OrganizationInvitation,
    OrganizationMembership,
)
from app.models.replay_job import ReplayJob
from app.models.report import ReportRecipient, ReportRun, ReportSchedule
from app.models.retention import GpsTelemetryArchive, RetentionRun, RetentionRunPolicy
from app.models.route import Route, RouteRevision, ShipmentRouteAssignment
from app.models.shipment import Shipment
from app.models.status_change import StatusChange
from app.models.telemetry_quarantine import GpsTelemetryQuarantine, TelemetryRemediationRun
from app.models.user import AuditEvent, RefreshToken, User, UserRole
from app.models.vehicle import Vehicle
from app.models.vehicle_assignment import VehicleAssignment

__all__ = [
    "Alert",
    "AlertSeverity",
    "AlertStatus",
    "AlertTransition",
    "AlertType",
    "AuditEvent",
    "Base",
    "DeliveryStatus",
    "Device",
    "DeviceCredential",
    "DeviceStatus",
    "DlqFailureCategory",
    "DlqMessage",
    "DlqMessageStatus",
    "DlqReplay",
    "DlqReplayStatus",
    "Driver",
    "DriverAvailability",
    "DriverStatus",
    "DriverVehicleAssignment",
    "FuelType",
    "Geofence",
    "GeofenceShape",
    "GeofenceVehicleState",
    "GpsTelemetry",
    "GpsTelemetryArchive",
    "GpsTelemetryQuarantine",
    "IdempotencyKey",
    "IntelligenceEvent",
    "InvitationStatus",
    "MaintenanceKind",
    "MaintenanceRecord",
    "MaintenanceStatus",
    "MembershipStatus",
    "Notification",
    "NotificationCategory",
    "NotificationChannel",
    "NotificationDelivery",
    "NotificationPreference",
    "Organization",
    "OrganizationInvitation",
    "OrganizationMembership",
    "OrganizationStatus",
    "RefreshToken",
    "ReplayJob",
    "ReplayJobKind",
    "ReplayJobStatus",
    "ReportFrequency",
    "ReportKind",
    "ReportRecipient",
    "ReportRun",
    "ReportRunStatus",
    "ReportSchedule",
    "RetentionPolicyName",
    "RetentionPolicyStatus",
    "RetentionRun",
    "RetentionRunPolicy",
    "RetentionRunStatus",
    "RetentionTrigger",
    "Route",
    "RouteRevision",
    "Shipment",
    "ShipmentIntelligence",
    "ShipmentRouteAssignment",
    "ShipmentStatus",
    "StatusChange",
    "TelemetryRemediationRun",
    "User",
    "UserRole",
    "Vehicle",
    "VehicleAssignment",
    "VehicleMovement",
    "VehicleStatus",
    "VehicleStop",
    "VehicleTrip",
    "ZoneState",
]
