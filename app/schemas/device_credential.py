"""Device credential request and response contracts.

No response model ever contains the secret digest. The plaintext token is
returned exactly once, by the issue and rotate operations
(:class:`DeviceCredentialIssued`); it cannot be retrieved again.
"""

from datetime import datetime
from enum import StrEnum
from uuid import UUID

from pydantic import BaseModel, Field

from app.models.device_credential import DeviceCredential
from app.schemas.common import RequestModel


class DeviceCredentialStatus(StrEnum):
    ACTIVE = "active"
    #: Superseded by a rotation but still inside its grace period.
    ROTATING = "rotating"
    EXPIRED = "expired"
    REVOKED = "revoked"


class DeviceCredentialIssue(RequestModel):
    label: str | None = Field(default=None, min_length=1, max_length=100)
    expires_in_days: int | None = Field(
        default=None,
        ge=1,
        description="Lifetime in days; defaults to DEVICE_CREDENTIAL_DEFAULT_TTL_DAYS and "
        "may not exceed DEVICE_CREDENTIAL_MAX_TTL_DAYS.",
    )


class DeviceCredentialRotate(RequestModel):
    grace_seconds: int = Field(
        default=0,
        ge=0,
        description="How long the old credential keeps working (0 revokes it at once). "
        "Bounded by DEVICE_CREDENTIAL_ROTATION_MAX_GRACE_SECONDS.",
    )
    label: str | None = Field(default=None, min_length=1, max_length=100)
    expires_in_days: int | None = Field(default=None, ge=1)


class DeviceCredentialRevoke(RequestModel):
    reason: str = Field(min_length=3, max_length=200)


class DeviceCredentialRead(BaseModel):
    id: UUID
    vehicle_id: UUID
    device_id: UUID | None = None
    key_id: str
    label: str | None
    status: DeviceCredentialStatus
    created_at: datetime
    created_by_user_id: UUID | None
    expires_at: datetime
    last_used_at: datetime | None
    revoked_at: datetime | None
    revocation_reason: str | None
    replaced_by_id: UUID | None

    @classmethod
    def from_credential(cls, credential: DeviceCredential, now: datetime) -> "DeviceCredentialRead":
        return cls(
            id=credential.id,
            vehicle_id=credential.vehicle_id,
            device_id=credential.device_id,
            key_id=credential.key_id,
            label=credential.label,
            status=credential_status(credential, now),
            created_at=credential.created_at,
            created_by_user_id=credential.created_by_user_id,
            expires_at=credential.expires_at,
            last_used_at=credential.last_used_at,
            revoked_at=credential.revoked_at,
            revocation_reason=credential.revocation_reason,
            replaced_by_id=credential.replaced_by_id,
        )


class DeviceCredentialIssued(DeviceCredentialRead):
    token: str = Field(
        description="Send as the X-Device-Token header. Shown only in this response; "
        "FleetPulse stores only a digest and cannot display it again."
    )


def credential_status(credential: DeviceCredential, now: datetime) -> DeviceCredentialStatus:
    if credential.revoked_at is not None:
        return DeviceCredentialStatus.REVOKED
    if credential.expires_at <= now:
        return DeviceCredentialStatus.EXPIRED
    if credential.replaced_by_id is not None:
        return DeviceCredentialStatus.ROTATING
    return DeviceCredentialStatus.ACTIVE
