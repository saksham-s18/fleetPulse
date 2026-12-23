"""Device credential lifecycle, device authentication and ingest authorization.

Lifecycle operations (issue, rotate, revoke) lock the vehicle row, so two
administrators cannot race past the per-vehicle credential limit, and each
writes its audit event in the same transaction as the change.

Authentication is a database lookup by public key id on every request, so a
revocation takes effect for the very next request on every replica; there is
no credential cache to invalidate.

Ingest authorization is the anti-impersonation rule:

- a device may report GPS only for the vehicle its credential is bound to;
- once a vehicle has a usable device credential, shared credentials (the
  service token, human users) may no longer report GPS for it;
- with ``GPS_INGEST_REQUIRE_DEVICE_CREDENTIALS=true`` only devices may report.
"""

import logging
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import Settings
from app.core.exceptions import (
    AuthenticationError,
    AuthorizationError,
    BadRequestError,
    ConflictError,
    NotFoundError,
)
from app.models.device_credential import DeviceCredential
from app.observability.metrics import DEVICE_AUTHENTICATIONS, DEVICE_CREDENTIAL_EVENTS, GPS_INGEST
from app.repositories.device_credential import DeviceCredentialRepository
from app.repositories.vehicle import VehicleRepository
from app.schemas.device_credential import (
    DeviceCredentialIssue,
    DeviceCredentialIssued,
    DeviceCredentialRead,
    DeviceCredentialRevoke,
    DeviceCredentialRotate,
)
from app.schemas.gps import GpsEvent
from app.security.context import current_actor_user_id
from app.security.device_tokens import ParsedDeviceToken, new_device_token, secret_matches
from app.security.permissions import DEVICE_PERMISSIONS
from app.security.principal import Principal
from app.services.audit import AuditAction, AuditService
from app.services.transactions import commit_session, flush_session

logger = logging.getLogger(__name__)

INVALID_DEVICE_CREDENTIAL = "Invalid device credential."
INGEST_FORBIDDEN = "This credential may not report GPS for this vehicle."


def _utc_now() -> datetime:
    return datetime.now(UTC)


class DeviceCredentialService:
    def __init__(self, session: AsyncSession, settings: Settings) -> None:
        self._session = session
        self._settings = settings
        self._credentials = DeviceCredentialRepository(session)
        self._audit = AuditService(session)

    # -- lifecycle ---------------------------------------------------------

    async def issue(
        self,
        vehicle_id: UUID,
        data: DeviceCredentialIssue,
        *,
        credential_id: UUID | None = None,
    ) -> DeviceCredentialIssued:
        now = _utc_now()
        expires_at = now + timedelta(days=self._lifetime_days(data.expires_in_days))
        vehicle = await self._credentials.lock_vehicle(vehicle_id)
        if vehicle is None:
            raise NotFoundError("Vehicle not found.")
        await self._ensure_capacity(vehicle_id, now)
        credential, token = self._new_credential(
            vehicle_id, data.label, expires_at, credential_id=credential_id
        )
        self._audit.record(
            AuditAction.DEVICE_CREDENTIAL_ISSUE,
            resource_type="device_credential",
            resource_id=credential.id,
            details={
                "vehicle_id": str(vehicle_id),
                "key_id": credential.key_id,
                "expires_at": expires_at.isoformat(),
            },
        )
        await commit_session(self._session)
        await self._session.refresh(credential)
        DEVICE_CREDENTIAL_EVENTS.labels("issue").inc()
        return self._issued(credential, token, now)

    async def rotate(
        self, credential_id: UUID, data: DeviceCredentialRotate
    ) -> DeviceCredentialIssued:
        now = _utc_now()
        if data.grace_seconds > self._settings.device_credential_rotation_max_grace_seconds:
            raise BadRequestError(
                "grace_seconds may not exceed "
                f"{self._settings.device_credential_rotation_max_grace_seconds}."
            )
        expires_at = now + timedelta(days=self._lifetime_days(data.expires_in_days))
        existing = await self._credentials.get(credential_id)
        if existing is None:
            raise NotFoundError("Device credential not found.")
        # Lock order everywhere: vehicle first, then the credential.
        await self._credentials.lock_vehicle(existing.vehicle_id)
        old = await self._credentials.get(credential_id, for_update=True)
        if old is None:
            raise NotFoundError("Device credential not found.")
        if old.replaced_by_id is not None:
            raise ConflictError("This credential has already been rotated.")
        if not old.is_usable(now):
            raise ConflictError(
                "Only an active credential can be rotated; issue a new credential instead."
            )
        # The predecessor stops counting toward the limit once superseded.
        await self._ensure_capacity(old.vehicle_id, now, excluding_one=True)
        new, token = self._new_credential(old.vehicle_id, data.label or old.label, expires_at)
        # Insert the successor before pointing at it: within one flush the
        # unit of work emits this table's UPDATEs before its INSERTs.
        await flush_session(self._session)
        old.replaced_by_id = new.id
        if data.grace_seconds == 0:
            old.revoked_at = now
            old.revoked_by_user_id = current_actor_user_id()
            old.revocation_reason = "rotated"
        else:
            old.expires_at = min(old.expires_at, now + timedelta(seconds=data.grace_seconds))
        self._audit.record(
            AuditAction.DEVICE_CREDENTIAL_ROTATE,
            resource_type="device_credential",
            resource_id=old.id,
            details={
                "vehicle_id": str(old.vehicle_id),
                "key_id": old.key_id,
                "successor_id": str(new.id),
                "successor_key_id": new.key_id,
                "grace_seconds": data.grace_seconds,
            },
        )
        await commit_session(self._session)
        await self._session.refresh(new)
        DEVICE_CREDENTIAL_EVENTS.labels("rotate").inc()
        return self._issued(new, token, now)

    async def revoke(
        self, credential_id: UUID, data: DeviceCredentialRevoke
    ) -> DeviceCredentialRead:
        now = _utc_now()
        credential = await self._credentials.get(credential_id, for_update=True)
        if credential is None:
            raise NotFoundError("Device credential not found.")
        if credential.revoked_at is not None:
            raise ConflictError("This credential is already revoked.")
        credential.revoked_at = now
        credential.revoked_by_user_id = current_actor_user_id()
        credential.revocation_reason = data.reason
        self._audit.record(
            AuditAction.DEVICE_CREDENTIAL_REVOKE,
            resource_type="device_credential",
            resource_id=credential.id,
            details={
                "vehicle_id": str(credential.vehicle_id),
                "key_id": credential.key_id,
                "reason": data.reason,
            },
        )
        await commit_session(self._session)
        await self._session.refresh(credential)
        DEVICE_CREDENTIAL_EVENTS.labels("revoke").inc()
        return DeviceCredentialRead.from_credential(credential, now)

    async def get(self, credential_id: UUID) -> DeviceCredentialRead:
        credential = await self._credentials.get(credential_id)
        if credential is None:
            raise NotFoundError("Device credential not found.")
        return DeviceCredentialRead.from_credential(credential, _utc_now())

    async def list_for_vehicle(self, vehicle_id: UUID) -> list[DeviceCredentialRead]:
        if await VehicleRepository(self._session).get(vehicle_id) is None:
            raise NotFoundError("Vehicle not found.")
        now = _utc_now()
        return [
            DeviceCredentialRead.from_credential(item, now)
            for item in await self._credentials.list_for_vehicle(vehicle_id)
        ]

    # -- authentication ------------------------------------------------------

    async def authenticate(self, token: ParsedDeviceToken) -> Principal:
        """Return the device principal, or raise a generic 401."""
        now = _utc_now()
        credential = await self._credentials.get_by_key_id(token.key_id)
        stored = credential.secret_hash if credential is not None else None
        if not secret_matches(token.secret, stored) or credential is None:
            await self._reject(credential, token.key_id, "unknown_or_mismatch")
            raise AuthenticationError(INVALID_DEVICE_CREDENTIAL)
        if credential.revoked_at is not None:
            await self._reject(credential, token.key_id, "revoked")
            raise AuthenticationError(INVALID_DEVICE_CREDENTIAL)
        if credential.expires_at <= now:
            await self._reject(credential, token.key_id, "expired")
            raise AuthenticationError(INVALID_DEVICE_CREDENTIAL)
        if await self._credentials.touch(
            credential.id, now, self._settings.device_credential_last_used_resolution_seconds
        ):
            await commit_session(self._session)
        DEVICE_AUTHENTICATIONS.labels("success").inc()
        return Principal.device(
            DEVICE_PERMISSIONS, vehicle_id=credential.vehicle_id, key_id=credential.key_id
        )

    async def _reject(self, credential: DeviceCredential | None, key_id: str, reason: str) -> None:
        DEVICE_AUTHENTICATIONS.labels(reason).inc()
        if credential is None:
            # Unknown key ids are metrics-only: auditing them would let an
            # unauthenticated client write arbitrary rows.
            return
        self._audit.record(
            AuditAction.DEVICE_AUTH_FAILED,
            resource_type="device_credential",
            resource_id=credential.id,
            outcome="failure",
            details={"reason": reason, "key_id": key_id},
            actor_label=f"device:{key_id}",
        )
        await commit_session(self._session)

    # -- helpers -----------------------------------------------------------

    def _lifetime_days(self, requested: int | None) -> int:
        days = requested or self._settings.device_credential_default_ttl_days
        if days > self._settings.device_credential_max_ttl_days:
            raise BadRequestError(
                f"expires_in_days may not exceed {self._settings.device_credential_max_ttl_days}."
            )
        return days

    async def _ensure_capacity(
        self, vehicle_id: UUID, now: datetime, *, excluding_one: bool = False
    ) -> None:
        current = await self._credentials.count_current(vehicle_id, now)
        if excluding_one:
            current -= 1
        if current >= self._settings.device_credential_max_active_per_vehicle:
            raise ConflictError(
                "The vehicle already has the maximum number of active device credentials; "
                "rotate or revoke one first."
            )

    def _new_credential(
        self,
        vehicle_id: UUID,
        label: str | None,
        expires_at: datetime,
        *,
        credential_id: UUID | None = None,
    ) -> tuple[DeviceCredential, str]:
        generated = new_device_token()
        credential = DeviceCredential(
            # Assigned now (not at flush): rotation links and audit rows use it.
            id=credential_id or uuid4(),
            vehicle_id=vehicle_id,
            key_id=generated.key_id,
            secret_hash=generated.secret_hash,
            label=label,
            expires_at=expires_at,
            created_by_user_id=current_actor_user_id(),
        )
        self._credentials.add(credential)
        return credential, generated.token

    @staticmethod
    def _issued(credential: DeviceCredential, token: str, now: datetime) -> DeviceCredentialIssued:
        read = DeviceCredentialRead.from_credential(credential, now)
        return DeviceCredentialIssued(**read.model_dump(), token=token)


class IngestAuthorizer:
    """Decide whether ``principal`` may report GPS for ``event.vehicle_id``."""

    def __init__(self, session: AsyncSession, settings: Settings) -> None:
        self._session = session
        self._settings = settings
        self._credentials = DeviceCredentialRepository(session)
        self._audit = AuditService(session)

    async def authorize(self, principal: Principal, event: GpsEvent) -> None:
        if principal.is_device:
            if event.vehicle_id != principal.device_vehicle_id:
                await self._deny(event, "vehicle_mismatch")
            return
        if not self._settings.auth_enabled:
            return
        if self._settings.gps_ingest_require_device_credentials:
            await self._deny(event, "device_credential_required")
        if await self._credentials.vehicle_has_usable_credential(event.vehicle_id, _utc_now()):
            await self._deny(event, "vehicle_has_device_identity")

    async def record_conflict(self, event: GpsEvent) -> None:
        """Audit a device reusing an event id with a different payload."""
        GPS_INGEST.labels("conflict").inc()
        self._audit.record(
            AuditAction.GPS_INGEST_CONFLICT,
            resource_type="vehicle",
            resource_id=event.vehicle_id,
            outcome="denied",
            details={"reason": "event_id_reused", "event_id": str(event.event_id)},
        )
        await commit_session(self._session)

    async def _deny(self, event: GpsEvent, reason: str) -> None:
        GPS_INGEST.labels("forbidden").inc()
        logger.warning("GPS ingest for vehicle %s refused (%s)", event.vehicle_id, reason)
        self._audit.record(
            AuditAction.GPS_INGEST_DENIED,
            resource_type="vehicle",
            resource_id=event.vehicle_id,
            outcome="denied",
            details={"reason": reason, "event_id": str(event.event_id)},
        )
        await commit_session(self._session)
        raise AuthorizationError(INGEST_FORBIDDEN)
