"""Device registry contracts. Only provisioning and issuing return a token, once."""

from datetime import datetime
from enum import StrEnum
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field

from app.models.enums import DeviceStatus
from app.schemas.common import RequestModel
from app.schemas.device_credential import DeviceCredentialIssue, DeviceCredentialIssued


class DeviceCreate(RequestModel):
    serial_number: str = Field(min_length=1, max_length=100)
    label: str | None = Field(default=None, min_length=1, max_length=100)
    model: str | None = Field(default=None, min_length=1, max_length=100)
    firmware_version: str | None = Field(default=None, min_length=1, max_length=50)


class DeviceUpdate(RequestModel):
    """The serial number identifies the unit and cannot be changed."""

    label: str | None = Field(default=None, min_length=1, max_length=100)
    model: str | None = Field(default=None, min_length=1, max_length=100)
    firmware_version: str | None = Field(default=None, min_length=1, max_length=50)


class DeviceBind(RequestModel):
    vehicle_id: UUID


class DeviceProvision(DeviceCredentialIssue):
    vehicle_id: UUID


class DeviceDisable(RequestModel):
    reason: str = Field(min_length=3, max_length=200)


class DeviceRead(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    serial_number: str
    label: str | None
    model: str | None
    firmware_version: str | None
    status: DeviceStatus
    vehicle_id: UUID | None
    bound_at: datetime | None
    created_at: datetime
    updated_at: datetime


class DeviceProvisioned(BaseModel):
    device: DeviceRead
    credential: DeviceCredentialIssued


class Connectivity(StrEnum):
    UNBOUND = "unbound"
    NEVER_CONNECTED = "never_connected"
    ONLINE = "online"
    #: Silent for longer than ``gps_stale_after_seconds``.
    STALE = "stale"
    #: Silent for longer than ``device_offline_after_seconds``.
    OFFLINE = "offline"


class DeviceGps(BaseModel):
    """Freshness of the newest position since the device was fitted."""

    model_config = ConfigDict(from_attributes=True)

    latitude: float
    longitude: float
    recorded_at: datetime
    received_at: datetime
    age_seconds: float
    is_stale: bool


class DeviceHealth(BaseModel):
    device_id: UUID
    status: DeviceStatus
    vehicle_id: UUID | None
    connectivity: Connectivity
    last_communication_at: datetime | None = Field(
        description="Last accepted authentication or stored position, whichever is later. "
        "Authentication times are recorded at most once per "
        "DEVICE_CREDENTIAL_LAST_USED_RESOLUTION_SECONDS."
    )
    last_gps: DeviceGps | None
    active_credentials: int
    credentials_valid_until: datetime | None = Field(
        description="When the last usable credential expires; null without one."
    )
    suspicious: bool
    suspicious_events_24h: int


class SuspiciousDevice(BaseModel):
    """A credential that was refused unusually often in the last 24 hours."""

    key_id: str
    credential_id: UUID
    device_id: UUID | None
    vehicle_id: UUID
    event_count: int
    reasons: dict[str, int]
    first_seen_at: datetime
    last_seen_at: datetime
