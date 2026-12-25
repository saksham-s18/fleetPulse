"""When scheduled reports run and which period each run covers.

A report is produced at a local hour of the day (daily), of Monday (weekly) or
of the first of the month (monthly), and covers the whole day, week (Monday to
Sunday) or month before.
"""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from zoneinfo import ZoneInfo

from app.models.enums import ReportFrequency


def _at(day: date, hour: int, zone: ZoneInfo) -> datetime:
    # An hour that the clocks skip is the hour after it; one that occurs twice
    # is the first of the two.
    return datetime(day.year, day.month, day.day, hour, tzinfo=zone).astimezone(UTC)


def _run_day(frequency: ReportFrequency, day: date) -> date:
    """The latest day on which the report runs, up to ``day``."""
    if frequency is ReportFrequency.WEEKLY:
        return day - timedelta(days=day.weekday())
    if frequency is ReportFrequency.MONTHLY:
        return day.replace(day=1)
    return day


def latest_run(frequency: ReportFrequency, hour: int, zone: ZoneInfo, now: datetime) -> datetime:
    """The last time, up to ``now``, at which the report was to run."""
    day = _run_day(frequency, now.astimezone(zone).date())
    run = _at(day, hour, zone)
    return run if run <= now else _at(_run_day(frequency, day - timedelta(days=1)), hour, zone)


def next_run(frequency: ReportFrequency, hour: int, zone: ZoneInfo, after: datetime) -> datetime:
    """The first time later than ``after`` at which the report is to run."""
    day = after.astimezone(zone).date()
    for ahead in range(33):
        candidate = day + timedelta(days=ahead)
        if _run_day(frequency, candidate) == candidate:
            run = _at(candidate, hour, zone)
            if run > after:
                return run
    raise AssertionError("every frequency has a run within 33 days")


def period_before(frequency: ReportFrequency, run: datetime, zone: ZoneInfo) -> tuple[date, date]:
    """First and last day of the complete period that a run reports on."""
    last = _run_day(frequency, run.astimezone(zone).date()) - timedelta(days=1)
    return _run_day(frequency, last), last
