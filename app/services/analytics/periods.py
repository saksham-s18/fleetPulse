"""Reporting periods: whole calendar days in one time zone.

Every boundary is computed here, once, as an instant. PostgreSQL only compares
instants, so the same day means the same thing in every query and does not
depend on the time zone data of the database server. A day has 23 or 25 hours
when the clocks change.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from enum import StrEnum
from zoneinfo import ZoneInfo

from app.core.exceptions import InvalidQueryError

DEFAULT_DAYS = 30
#: Nothing in FleetPulse is older; it also keeps date arithmetic in range.
EARLIEST = date(2000, 1, 1)


class Interval(StrEnum):
    DAY = "day"
    WEEK = "week"
    MONTH = "month"


@dataclass(frozen=True, slots=True)
class Bucket:
    """One point of a trend; the first and last may be partial weeks or months."""

    first_day: date
    last_day: date
    start: datetime
    end: datetime


def time_zone(name: str) -> ZoneInfo:
    try:
        return ZoneInfo(name)
    except (KeyError, ValueError, OSError) as exc:
        # Never fall back: a report in another time zone has the wrong days.
        raise InvalidQueryError(f"Unknown time zone '{name[:64]}'.") from exc


def midnight(day: date, zone: ZoneInfo) -> datetime:
    """The instant at which ``day`` begins."""
    return datetime(day.year, day.month, day.day, tzinfo=zone).astimezone(UTC)


@dataclass(frozen=True, slots=True)
class Period:
    first_day: date
    last_day: date
    timezone: str

    @classmethod
    def resolve(
        cls,
        first: date | None,
        last: date | None,
        *,
        timezone: str,
        max_days: int,
        now: datetime,
    ) -> Period:
        """Validate a requested range; without one, the last 30 days."""
        today = now.astimezone(time_zone(timezone)).date()
        last = last or today
        if last > today:
            raise InvalidQueryError("'to' must not be in the future.")
        if last < EARLIEST or (first is not None and first < EARLIEST):
            raise InvalidQueryError("Dates before the year 2000 are not supported.")
        first = first or max(EARLIEST, last - timedelta(days=DEFAULT_DAYS - 1))
        if first > last:
            raise InvalidQueryError("'to' must not be before 'from'.")
        period = cls(first, last, timezone)
        if period.days > max_days:
            raise InvalidQueryError(f"The range may cover at most {max_days} days.")
        return period

    @property
    def days(self) -> int:
        return (self.last_day - self.first_day).days + 1

    @property
    def zone(self) -> ZoneInfo:
        return time_zone(self.timezone)

    @property
    def start(self) -> datetime:
        return midnight(self.first_day, self.zone)

    @property
    def end(self) -> datetime:
        """The first instant after the period."""
        return midnight(self.last_day + timedelta(days=1), self.zone)

    def is_complete(self, now: datetime) -> bool:
        return self.end <= now

    def previous(self) -> Period:
        """The same number of days, immediately before."""
        return Period(
            self.first_day - timedelta(days=self.days),
            self.first_day - timedelta(days=1),
            self.timezone,
        )

    def buckets(self, interval: Interval) -> list[Bucket]:
        starts = [self.first_day]
        while (following := _next(starts[-1], interval)) <= self.last_day:
            starts.append(following)
        ends = [*(day - timedelta(days=1) for day in starts[1:]), self.last_day]
        zone = self.zone
        return [
            Bucket(first, last, midnight(first, zone), midnight(last + timedelta(days=1), zone))
            for first, last in zip(starts, ends, strict=True)
        ]


def _next(day: date, interval: Interval) -> date:
    if interval is Interval.DAY:
        return day + timedelta(days=1)
    if interval is Interval.WEEK:
        return day + timedelta(days=7 - day.weekday())
    return (day.replace(day=1) + timedelta(days=32)).replace(day=1)
