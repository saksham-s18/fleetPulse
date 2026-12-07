"""Central registration point for all SQLAlchemy ORM models.

Importing this package registers every model on ``Base.metadata`` so Alembic
can autogenerate migrations. Add new model modules to the imports below.
"""

from app.infrastructure.database import Base
from app.models.alert import Alert, AlertTransition
from app.models.driver import Driver
from app.models.enums import (
    AlertSeverity,
    AlertStatus,
    AlertType,
    DriverStatus,
    GeofenceShape,
    ReplayJobKind,
    ReplayJobStatus,
    ShipmentStatus,
    VehicleStatus,
    ZoneState,
)
from app.models.geofence import Geofence, GeofenceVehicleState
from app.models.gps_telemetry import GpsTelemetry
from app.models.replay_job import ReplayJob
from app.models.shipment import Shipment
from app.models.vehicle import Vehicle
from app.models.vehicle_assignment import VehicleAssignment

__all__ = [
    "Alert",
    "AlertSeverity",
    "AlertStatus",
    "AlertTransition",
    "AlertType",
    "Base",
    "Driver",
    "DriverStatus",
    "Geofence",
    "GeofenceShape",
    "GeofenceVehicleState",
    "GpsTelemetry",
    "ReplayJob",
    "ReplayJobKind",
    "ReplayJobStatus",
    "Shipment",
    "ShipmentStatus",
    "Vehicle",
    "VehicleAssignment",
    "VehicleStatus",
    "ZoneState",
]
