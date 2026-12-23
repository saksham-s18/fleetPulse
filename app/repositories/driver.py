"""Driver persistence queries."""

from uuid import UUID

from sqlalchemy import func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql.elements import ColumnElement

from app.models.driver import Driver
from app.models.enums import DriverAvailability, DriverStatus


class DriverRepository:
    """Reusable database queries for drivers."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get(self, driver_id: UUID) -> Driver | None:
        return await self._session.get(Driver, driver_id)

    async def lock(self, driver_id: UUID) -> Driver | None:
        """The current row, locked against other changes of the driver."""
        statement = (
            select(Driver)
            .where(Driver.id == driver_id)
            .with_for_update(key_share=True)
            .execution_options(populate_existing=True)
        )
        return (await self._session.execute(statement)).scalar_one_or_none()

    async def lock_shared(self, driver_id: UUID) -> Driver | None:
        """The current row, which stays as it is until the transaction ends."""
        statement = (
            select(Driver)
            .where(Driver.id == driver_id)
            .with_for_update(read=True)
            .execution_options(populate_existing=True)
        )
        return (await self._session.execute(statement)).scalar_one_or_none()

    async def get_by_license_number(self, license_number: str) -> Driver | None:
        result = await self._session.execute(
            select(Driver).where(Driver.license_number == license_number)
        )
        return result.scalar_one_or_none()

    async def get_by_phone(self, phone: str) -> Driver | None:
        result = await self._session.execute(select(Driver).where(Driver.phone == phone))
        return result.scalar_one_or_none()

    async def list(
        self,
        *,
        status: DriverStatus | None,
        availability: DriverAvailability | None = None,
        license_filter: ColumnElement[bool] | None = None,
        search: str | None = None,
        offset: int,
        limit: int,
    ) -> tuple[list[Driver], int]:
        filters: list[ColumnElement[bool]] = []
        if status is not None:
            filters.append(Driver.status == status)
        if availability is not None:
            filters.append(Driver.availability == availability)
        if license_filter is not None:
            filters.append(license_filter)
        if search is not None:
            filters.append(
                or_(
                    Driver.full_name.icontains(search, autoescape=True),
                    Driver.license_number.icontains(search, autoescape=True),
                    Driver.email.icontains(search, autoescape=True),
                )
            )

        total = await self._session.scalar(select(func.count()).select_from(Driver).where(*filters))
        result = await self._session.execute(
            select(Driver)
            .where(*filters)
            .order_by(Driver.created_at.desc(), Driver.id)
            .offset(offset)
            .limit(limit)
        )
        return list(result.scalars().all()), int(total or 0)

    def add(self, driver: Driver) -> None:
        self._session.add(driver)
