"""Driver request and response schemas."""

from datetime import date, datetime
from typing import Self
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator

from app.models.driver import Driver
from app.models.enums import DriverAvailability, DriverStatus, LicenseStatus
from app.schemas.common import RequestModel
from app.security.email import InvalidEmailError, normalize_email

_PHONE_PATTERN = r"^[0-9+()\-\s]+$"


def _blank_to_none(value: object) -> object:
    """Treat an empty optional string as an omitted value."""
    if isinstance(value, str) and not value.strip():
        return None
    return value


def _validate_phone(value: str | None) -> str | None:
    """Require a plausible phone number with at least three digits."""
    if value is not None and sum(character.isdigit() for character in value) < 3:
        raise ValueError("phone must contain at least three digits")
    return value


def _email(value: object) -> object:
    value = _blank_to_none(value)
    if isinstance(value, str):
        try:
            return normalize_email(value)
        except InvalidEmailError as exc:
            raise ValueError(str(exc)) from exc
    return value


class DriverCreate(RequestModel):
    """Payload for creating a driver."""

    full_name: str = Field(min_length=1, max_length=200)
    phone: str | None = Field(default=None, min_length=3, max_length=32, pattern=_PHONE_PATTERN)
    license_number: str = Field(min_length=1, max_length=64)
    status: DriverStatus = DriverStatus.ACTIVE
    availability: DriverAvailability = DriverAvailability.AVAILABLE
    email: str | None = Field(default=None, max_length=320)
    license_class: str | None = Field(default=None, min_length=1, max_length=32)
    license_issuing_country: str | None = Field(
        default=None, pattern=r"^[A-Z]{2}$", description="ISO 3166-1 alpha-2."
    )
    license_expires_on: date | None = Field(
        default=None, description="Last day on which the license is valid."
    )

    _normalise_phone = field_validator("phone", mode="before")(_blank_to_none)
    _check_phone = field_validator("phone")(_validate_phone)
    _normalise_email = field_validator("email", mode="before")(_email)


class DriverUpdate(RequestModel):
    """Payload for partially updating a driver."""

    full_name: str | None = Field(default=None, min_length=1, max_length=200)
    phone: str | None = Field(default=None, min_length=3, max_length=32, pattern=_PHONE_PATTERN)
    license_number: str | None = Field(default=None, min_length=1, max_length=64)
    status: DriverStatus | None = None
    availability: DriverAvailability | None = None
    email: str | None = Field(default=None, max_length=320)
    license_class: str | None = Field(default=None, min_length=1, max_length=32)
    license_issuing_country: str | None = Field(
        default=None, pattern=r"^[A-Z]{2}$", description="ISO 3166-1 alpha-2."
    )
    license_expires_on: date | None = Field(
        default=None, description="Last day on which the license is valid."
    )

    _normalise_phone = field_validator("phone", mode="before")(_blank_to_none)
    _check_phone = field_validator("phone")(_validate_phone)
    _normalise_email = field_validator("email", mode="before")(_email)


class DriverStatusUpdate(RequestModel):
    """Payload for changing only a driver's status."""

    status: DriverStatus


class DriverAvailabilityUpdate(RequestModel):
    """Payload for changing only a driver's availability."""

    availability: DriverAvailability


class DriverRead(BaseModel):
    """Public driver representation."""

    model_config = ConfigDict(from_attributes=True)

    id: UUID
    full_name: str
    phone: str | None
    license_number: str
    status: DriverStatus
    availability: DriverAvailability = DriverAvailability.AVAILABLE
    email: str | None = None
    license_class: str | None = None
    license_issuing_country: str | None = None
    license_expires_on: date | None = None
    license_status: LicenseStatus = Field(
        default=LicenseStatus.UNKNOWN,
        description="`expiring` within the organization's `license_expiry_warning_days`.",
    )
    created_at: datetime
    updated_at: datetime

    @classmethod
    def build(cls, driver: Driver, license_status: LicenseStatus) -> Self:
        return cls.model_validate(driver).model_copy(update={"license_status": license_status})
