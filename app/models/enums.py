"""Domain enumerations persisted as constrained strings in PostgreSQL."""

from enum import Enum, StrEnum


class VehicleStatus(StrEnum):
    """Lifecycle states for a vehicle."""

    ACTIVE = "active"
    INACTIVE = "inactive"
    MAINTENANCE = "maintenance"


class DriverStatus(StrEnum):
    """Availability states for a driver."""

    ACTIVE = "active"
    INACTIVE = "inactive"


class ShipmentStatus(StrEnum):
    """Lifecycle states for a shipment."""

    CREATED = "created"
    ASSIGNED = "assigned"
    IN_TRANSIT = "in_transit"
    DELIVERED = "delivered"
    CANCELLED = "cancelled"


class ReplayJobKind(StrEnum):
    """What a replay job does to Redis."""

    INCREMENTAL = "incremental"
    REBUILD = "rebuild"


class ReplayJobStatus(StrEnum):
    """Lifecycle states for a replay job."""

    QUEUED = "queued"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"

    @property
    def is_terminal(self) -> bool:
        return self in {
            ReplayJobStatus.COMPLETED,
            ReplayJobStatus.FAILED,
            ReplayJobStatus.CANCELLED,
        }


class DlqMessageStatus(StrEnum):
    """Operational state of one durable dead-letter record."""

    REGISTERED = "registered"
    REPLAY_REQUESTED = "replay_requested"
    REPLAYING = "replaying"
    REPLAYED = "replayed"
    REPLAY_FAILED = "replay_failed"
    DISCARDED = "discarded"


class DlqFailureCategory(StrEnum):
    """Coarse, low-cardinality reason a message was quarantined."""

    INVALID_MESSAGE = "invalid_message"
    SCHEMA_VALIDATION = "schema_validation"
    DATABASE = "database"
    REDIS = "redis"
    HANDLER = "handler"
    EVALUATION = "evaluation"
    UNKNOWN = "unknown"


class DlqReplayStatus(StrEnum):
    """Lifecycle of one controlled re-publication."""

    REQUESTED = "requested"
    PUBLISHING = "publishing"
    PUBLISHED = "published"
    PROCESSING = "processing"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"

    @property
    def is_terminal(self) -> bool:
        return self in {
            DlqReplayStatus.PUBLISHED,
            DlqReplayStatus.COMPLETED,
            DlqReplayStatus.FAILED,
            DlqReplayStatus.CANCELLED,
        }

    @property
    def is_active(self) -> bool:
        return self in {
            DlqReplayStatus.REQUESTED,
            DlqReplayStatus.PUBLISHING,
            DlqReplayStatus.PROCESSING,
        }


class RetentionRunStatus(StrEnum):
    """Lifecycle of one retention run (scheduled or manual, dry or real)."""

    QUEUED = "queued"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    CANCELLED = "cancelled"

    @property
    def is_terminal(self) -> bool:
        return self in {
            RetentionRunStatus.SUCCEEDED,
            RetentionRunStatus.FAILED,
            RetentionRunStatus.CANCELLED,
        }


class RetentionTrigger(StrEnum):
    """Who asked for a retention run."""

    SCHEDULED = "scheduled"
    MANUAL = "manual"


class RetentionPolicyName(StrEnum):
    """Data sets governed by retention. Order is the execution order."""

    GPS_TELEMETRY = "gps_telemetry"
    ALERTS = "alerts"
    AUDIT_EVENTS = "audit_events"
    DLQ_MESSAGES = "dlq_messages"
    REPLAY_JOBS = "replay_jobs"
    RETENTION_RUNS = "retention_runs"
    NOTIFICATIONS = "notifications"


class RetentionPolicyStatus(StrEnum):
    """Progress of one policy inside one run."""

    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    #: The per-run batch limit was reached; the next run continues.
    TRUNCATED = "truncated"
    #: Skipped on purpose (an active replay still needs the data).
    DEFERRED = "deferred"
    FAILED = "failed"
    CANCELLED = "cancelled"

    @property
    def is_final(self) -> bool:
        return self not in {RetentionPolicyStatus.PENDING, RetentionPolicyStatus.RUNNING}


class GeofenceShape(StrEnum):
    """Geometry kinds a geofence can have."""

    CIRCLE = "circle"
    POLYGON = "polygon"


class ZoneState(StrEnum):
    """Where a vehicle is relative to one geofence."""

    INSIDE = "inside"
    OUTSIDE = "outside"


class AlertType(StrEnum):
    """Kinds of operational alerts."""

    GEOFENCE_ENTER = "GEOFENCE_ENTER"
    GEOFENCE_EXIT = "GEOFENCE_EXIT"
    VEHICLE_INACTIVE = "VEHICLE_INACTIVE"
    ROUTE_DEVIATION = "ROUTE_DEVIATION"
    #: The shipment is (or will be) late for its delivery window.
    SHIPMENT_DELAY = "SHIPMENT_DELAY"
    #: A vehicle on a trip has been stopped for longer than the threshold.
    PROLONGED_STOP = "PROLONGED_STOP"


class AlertSeverity(StrEnum):
    """How urgent an alert is."""

    INFO = "info"
    WARNING = "warning"
    CRITICAL = "critical"


class NotificationCategory(StrEnum):
    """What a notification is about; the unit of notification preferences."""

    SHIPMENT = "shipment"
    VEHICLE = "vehicle"
    DEVICE = "device"
    MAINTENANCE = "maintenance"
    DRIVER = "driver"
    SECURITY = "security"
    REPORT = "report"


class NotificationChannel(StrEnum):
    """Asynchronous channels. In-app needs none: the stored row is the delivery."""

    EMAIL = "email"


class DeliveryStatus(StrEnum):
    """Where one message on one channel is.

    ``accepted`` means that the provider took responsibility for the message,
    not that the recipient received it: SMTP does not report that.
    """

    PENDING = "pending"
    SENDING = "sending"
    ACCEPTED = "accepted"
    #: The provider refused it for good (for example an unknown address).
    FAILED = "failed"
    #: Every retry failed: the dead-letter state, recoverable by an operator.
    DEAD = "dead"
    #: Not sent on purpose; ``last_error`` says why.
    SUPPRESSED = "suppressed"


class AlertStatus(StrEnum):
    """Alert lifecycle: open -> acknowledged -> resolved."""

    OPEN = "open"
    ACKNOWLEDGED = "acknowledged"
    RESOLVED = "resolved"

    @property
    def is_unresolved(self) -> bool:
        return self is not AlertStatus.RESOLVED


class MovementState(StrEnum):
    """Confirmed movement state of a vehicle (see app.services.intelligence.movement)."""

    UNKNOWN = "unknown"
    MOVING = "moving"
    STOPPED = "stopped"


class TripStatus(StrEnum):
    ACTIVE = "active"
    COMPLETED = "completed"


class StopStatus(StrEnum):
    ACTIVE = "active"
    COMPLETED = "completed"


class EtaConfidence(StrEnum):
    """How far an ETA can be trusted."""

    HIGH = "high"
    MEDIUM = "medium"
    LOW = "low"
    UNKNOWN = "unknown"


class EtaBasis(StrEnum):
    """Which rule produced an ETA."""

    ARRIVED = "arrived"
    BLENDED = "blended"
    OBSERVED_SPEED = "observed_speed"
    PLANNED_SPEED = "planned_speed"
    DEFAULT_SPEED = "default_speed"
    PLANNED_SCHEDULE = "planned_schedule"
    NONE = "none"


class DelayStatus(StrEnum):
    """Delivery-window classification of a shipment."""

    ON_TIME = "on_time"
    AT_RISK = "at_risk"
    DELAYED = "delayed"
    SEVERELY_DELAYED = "severely_delayed"
    DELIVERED = "delivered"
    UNKNOWN = "unknown"


class FuelType(StrEnum):
    DIESEL = "diesel"
    PETROL = "petrol"
    ELECTRIC = "electric"
    HYBRID = "hybrid"
    CNG = "cng"
    LPG = "lpg"
    HYDROGEN = "hydrogen"


class DriverAvailability(StrEnum):
    """Whether an active driver can currently be given work."""

    AVAILABLE = "available"
    OFF_DUTY = "off_duty"
    ON_LEAVE = "on_leave"


class LicenseStatus(StrEnum):
    """Derived from the licence's expiry date; never stored."""

    UNKNOWN = "unknown"
    VALID = "valid"
    EXPIRING = "expiring"
    EXPIRED = "expired"


class DeviceStatus(StrEnum):
    ACTIVE = "active"
    #: Temporarily out of use: credentials are revoked, the binding is kept.
    DISABLED = "disabled"
    #: Permanently out of use.
    RETIRED = "retired"


class MaintenanceKind(StrEnum):
    INSPECTION = "inspection"
    SERVICE = "service"
    REPAIR = "repair"
    OTHER = "other"


class MaintenanceStatus(StrEnum):
    SCHEDULED = "scheduled"
    IN_PROGRESS = "in_progress"
    COMPLETED = "completed"
    CANCELLED = "cancelled"


class OrganizationStatus(StrEnum):
    """Organization lifecycle. Only an active organization can be used."""

    ACTIVE = "active"
    #: Blocked by the platform operator; data is kept.
    SUSPENDED = "suspended"
    #: Ended by its owner; data is kept, the platform operator can reactivate.
    CLOSED = "closed"


class MembershipStatus(StrEnum):
    ACTIVE = "active"
    DEACTIVATED = "deactivated"


class InvitationStatus(StrEnum):
    PENDING = "pending"
    ACCEPTED = "accepted"
    REVOKED = "revoked"
    EXPIRED = "expired"


def enum_values(enum_type: type[Enum]) -> list[str]:
    """Return the persisted string values for an enum type."""
    return [str(member.value) for member in enum_type]


class ReportKind(StrEnum):
    """An analytics report that can be exported and scheduled."""

    FLEET_UTILIZATION = "fleet_utilization"
    DRIVER_PERFORMANCE = "driver_performance"
    SHIPMENT_DELIVERY = "shipment_delivery"
    DELAY_ANALYSIS = "delay_analysis"
    ROUTE_PERFORMANCE = "route_performance"


class ReportFrequency(StrEnum):
    """Each covers the last complete day, week (from Monday) or month."""

    DAILY = "daily"
    WEEKLY = "weekly"
    MONTHLY = "monthly"


class ReportRunStatus(StrEnum):
    PENDING = "pending"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    #: Attempts used up, or it can never succeed (``last_error`` says why).
    FAILED = "failed"
