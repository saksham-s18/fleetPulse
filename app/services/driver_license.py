"""When a driver's licence counts as valid, expiring or expired.

Dates are compared in UTC. A licence is valid through its expiry date.
"""

from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta

from sqlalchemy import ColumnElement
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.driver import Driver
from app.models.enums import LicenseStatus
from app.security.tenancy import insert_organization_id
from app.services.organizations import organization_settings


def utc_today() -> date:
    return datetime.now(UTC).date()


def is_expired(driver: Driver) -> bool:
    return driver.license_expires_on is not None and driver.license_expires_on < utc_today()


@dataclass(frozen=True, slots=True)
class LicensePolicy:
    today: date
    warning_days: int

    @classmethod
    async def current(cls, session: AsyncSession) -> "LicensePolicy":
        """The policy of the organization the request acts in."""
        settings = await organization_settings(session, insert_organization_id())
        return cls(utc_today(), settings.license_expiry_warning_days)

    @property
    def _warn_until(self) -> date:
        return self.today + timedelta(days=self.warning_days)

    def status(self, expires_on: date | None) -> LicenseStatus:
        if expires_on is None:
            return LicenseStatus.UNKNOWN
        if expires_on < self.today:
            return LicenseStatus.EXPIRED
        return LicenseStatus.EXPIRING if expires_on <= self._warn_until else LicenseStatus.VALID

    def clause(self, status: LicenseStatus) -> ColumnElement[bool]:
        """The same rule as :meth:`status`, as a filter."""
        column = Driver.license_expires_on
        match status:
            case LicenseStatus.UNKNOWN:
                return column.is_(None)
            case LicenseStatus.EXPIRED:
                return column < self.today
            case LicenseStatus.EXPIRING:
                return column.between(self.today, self._warn_until)
            case LicenseStatus.VALID:
                return column > self._warn_until
