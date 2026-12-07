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


class AlertSeverity(StrEnum):
    """How urgent an alert is."""

    INFO = "info"
    WARNING = "warning"
    CRITICAL = "critical"


class AlertStatus(StrEnum):
    """Alert lifecycle: open -> acknowledged -> resolved."""

    OPEN = "open"
    ACKNOWLEDGED = "acknowledged"
    RESOLVED = "resolved"

    @property
    def is_unresolved(self) -> bool:
        return self is not AlertStatus.RESOLVED


def enum_values(enum_type: type[Enum]) -> list[str]:
    """Return the persisted string values for an enum type."""
    return [str(member.value) for member in enum_type]
