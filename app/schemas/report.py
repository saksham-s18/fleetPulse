"""Scheduled reports and their runs."""

from datetime import date, datetime
from typing import Annotated, Self
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, model_validator

from app.models.enums import ReportFrequency, ReportKind, ReportRunStatus
from app.schemas.common import RequestModel

_Name = Annotated[str, Field(min_length=1, max_length=120)]
_Hour = Annotated[
    int, Field(ge=0, le=23, description="Local hour in the organization's time zone.")
]
_Recipients = Annotated[
    list[UUID],
    Field(
        max_length=50,
        description="User ids of members who are told that the report is ready. Each must be "
        "allowed to read it, now and again whenever it is produced.",
    ),
]
_Email = Annotated[
    bool,
    Field(
        description="Also tell the recipients by e-mail, if their preferences for the category "
        "`report` allow it. The e-mail contains no figures."
    ),
]


class ReportScheduleCreate(RequestModel):
    name: _Name
    report: ReportKind
    frequency: ReportFrequency
    hour: _Hour = 6
    enabled: bool = False
    email: _Email = False
    recipient_ids: _Recipients = Field(default_factory=list)


class ReportScheduleUpdate(RequestModel):
    """Only what is given changes; nothing can be set to null."""

    name: _Name | None = None
    frequency: ReportFrequency | None = None
    hour: _Hour | None = None
    enabled: bool | None = None
    email: _Email | None = None
    recipient_ids: _Recipients | None = None

    @model_validator(mode="after")
    def _no_nulls(self) -> Self:
        for name in self.model_fields_set:
            if getattr(self, name) is None:
                raise ValueError(f"{name} must not be null")
        return self


class ReportScheduleRead(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    name: str
    report: ReportKind
    frequency: ReportFrequency
    hour: int
    enabled: bool
    email: bool
    #: Null while the schedule is switched off.
    next_run_at: datetime | None
    recipient_ids: list[UUID]
    created_at: datetime
    updated_at: datetime


class ReportRunRead(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    schedule_id: UUID
    report: ReportKind
    first_day: date
    last_day: date
    timezone: str
    status: ReportRunStatus
    attempts: int
    row_count: int | None
    last_error: str | None = Field(
        description="Why the last attempt failed: a short code such as `too_many_rows`."
    )
    created_at: datetime
    finished_at: datetime | None
