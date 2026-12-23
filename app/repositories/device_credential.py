"""Persistence queries for device credentials."""

from datetime import datetime, timedelta
from uuid import UUID

from sqlalchemy import exists, func, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.device_credential import DeviceCredential
from app.models.enums import OrganizationStatus
from app.models.organization import Organization
from app.models.vehicle import Vehicle


class DeviceCredentialRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    def add(self, credential: DeviceCredential) -> None:
        self._session.add(credential)

    async def get(
        self, credential_id: UUID, *, for_update: bool = False
    ) -> DeviceCredential | None:
        statement = select(DeviceCredential).where(DeviceCredential.id == credential_id)
        if for_update:
            # populate_existing: a row already in the identity map (read before
            # the lock) must be refreshed from the locked version, or a
            # concurrent rotation could be missed.
            statement = statement.with_for_update().execution_options(populate_existing=True)
        return (await self._session.execute(statement)).scalar_one_or_none()

    async def get_for_authentication(
        self, key_id: str
    ) -> tuple[DeviceCredential, OrganizationStatus] | None:
        """The credential with its organization's status, in one round trip."""
        row = (
            await self._session.execute(
                select(DeviceCredential, Organization.status)
                .join(Organization, Organization.id == DeviceCredential.organization_id)
                .where(DeviceCredential.key_id == key_id)
            )
        ).one_or_none()
        return None if row is None else (row[0], row[1])

    async def lock_vehicle(self, vehicle_id: UUID) -> Vehicle | None:
        """Lock the vehicle row: serialises issue/rotate for one vehicle."""
        statement = select(Vehicle).where(Vehicle.id == vehicle_id).with_for_update()
        return (await self._session.execute(statement)).scalar_one_or_none()

    async def list_for_vehicle(self, vehicle_id: UUID) -> list[DeviceCredential]:
        rows = await self._session.execute(
            select(DeviceCredential)
            .where(DeviceCredential.vehicle_id == vehicle_id)
            .order_by(DeviceCredential.created_at.desc(), DeviceCredential.id)
        )
        return list(rows.scalars())

    async def list_for_device(self, device_id: UUID) -> list[DeviceCredential]:
        rows = await self._session.execute(
            select(DeviceCredential)
            .where(DeviceCredential.device_id == device_id)
            .order_by(DeviceCredential.created_at.desc(), DeviceCredential.id)
        )
        return list(rows.scalars())

    async def lock_usable_for_device(
        self, device_id: UUID, now: datetime
    ) -> list[DeviceCredential]:
        rows = await self._session.execute(
            select(DeviceCredential)
            .where(
                DeviceCredential.device_id == device_id,
                DeviceCredential.revoked_at.is_(None),
                DeviceCredential.expires_at > now,
            )
            .order_by(DeviceCredential.id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        return list(rows.scalars())

    async def by_key_ids(self, key_ids: list[str]) -> list[DeviceCredential]:
        if not key_ids:
            return []
        rows = await self._session.execute(
            select(DeviceCredential).where(DeviceCredential.key_id.in_(key_ids))
        )
        return list(rows.scalars())

    async def count_current(self, vehicle_id: UUID, now: datetime) -> int:
        """Usable credentials that have not been superseded by a rotation."""
        total = await self._session.scalar(
            select(func.count())
            .select_from(DeviceCredential)
            .where(
                DeviceCredential.vehicle_id == vehicle_id,
                DeviceCredential.revoked_at.is_(None),
                DeviceCredential.expires_at > now,
                DeviceCredential.replaced_by_id.is_(None),
            )
        )
        return int(total or 0)

    async def vehicle_has_usable_credential(self, vehicle_id: UUID, now: datetime) -> bool:
        statement = select(
            exists().where(
                DeviceCredential.vehicle_id == vehicle_id,
                DeviceCredential.revoked_at.is_(None),
                DeviceCredential.expires_at > now,
            )
        )
        return bool(await self._session.scalar(statement))

    async def touch(self, credential_id: UUID, now: datetime, resolution_seconds: int) -> bool:
        """Record use at most once per ``resolution_seconds``; return if written."""
        result = await self._session.execute(
            update(DeviceCredential)
            .where(
                DeviceCredential.id == credential_id,
                or_(
                    DeviceCredential.last_used_at.is_(None),
                    DeviceCredential.last_used_at < now - timedelta(seconds=resolution_seconds),
                ),
            )
            .values(last_used_at=now)
            .execution_options(synchronize_session=False)
        )
        return bool(getattr(result, "rowcount", 0))
