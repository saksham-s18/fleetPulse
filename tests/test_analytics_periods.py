"""Reporting periods: whole local days, exact across clock changes."""

import itertools
from datetime import UTC, date, datetime, timedelta

import pytest

from app.core.exceptions import InvalidQueryError
from app.services.analytics.periods import Interval, Period

NOW = datetime(2026, 12, 24, 23, 30, tzinfo=UTC)


def period(first: str, last: str, timezone: str = "UTC", max_days: int = 366) -> Period:
    return Period.resolve(
        date.fromisoformat(first),
        date.fromisoformat(last),
        timezone=timezone,
        max_days=max_days,
        now=NOW,
    )


def test_a_period_is_a_half_open_range_of_local_days() -> None:
    found = period("2026-03-01", "2026-03-02", "Asia/Kolkata")
    assert found.start == datetime(2026, 2, 28, 18, 30, tzinfo=UTC)
    assert found.end == datetime(2026, 3, 2, 18, 30, tzinfo=UTC)
    assert found.days == 2


def test_the_default_is_the_last_30_days_in_the_local_calendar() -> None:
    utc = Period.resolve(None, None, timezone="UTC", max_days=366, now=NOW)
    assert (utc.first_day, utc.last_day) == (date(2026, 11, 25), date(2026, 12, 24))
    # 23:30 UTC is already Christmas in Berlin.
    berlin = Period.resolve(None, None, timezone="Europe/Berlin", max_days=366, now=NOW)
    assert berlin.last_day == date(2026, 12, 25)


def test_one_given_end_completes_the_other() -> None:
    since = Period.resolve(date(2026, 12, 1), None, timezone="UTC", max_days=366, now=NOW)
    assert since.last_day == date(2026, 12, 24)
    until = Period.resolve(None, date(2026, 12, 10), timezone="UTC", max_days=366, now=NOW)
    assert (until.first_day, until.days) == (date(2026, 11, 11), 30)


def test_days_with_a_clock_change_have_23_or_25_hours() -> None:
    spring = period("2026-03-29", "2026-03-29", "Europe/Berlin")
    autumn = period("2026-10-25", "2026-10-25", "Europe/Berlin")
    assert spring.end - spring.start == timedelta(hours=23)
    assert autumn.end - autumn.start == timedelta(hours=25)


@pytest.mark.parametrize("interval", list(Interval))
def test_buckets_cover_the_period_without_gaps_or_overlaps(interval: Interval) -> None:
    whole = period("2026-01-15", "2026-11-10", "Europe/Berlin")
    buckets = whole.buckets(interval)
    assert buckets[0].start == whole.start and buckets[-1].end == whole.end
    for one, following in itertools.pairwise(buckets):
        assert one.end == following.start and one.start < one.end


def test_weeks_start_on_monday_and_months_on_the_first() -> None:
    whole = period("2026-01-15", "2026-03-10")
    assert [bucket.first_day for bucket in whole.buckets(Interval.MONTH)] == [
        date(2026, 1, 15),
        date(2026, 2, 1),
        date(2026, 3, 1),
    ]
    weeks = whole.buckets(Interval.WEEK)
    assert weeks[0].first_day == date(2026, 1, 15)
    assert all(bucket.first_day.weekday() == 0 for bucket in weeks[1:])
    assert weeks[-1].last_day == date(2026, 3, 10)


def test_the_previous_period_has_as_many_days_and_ends_where_this_one_starts() -> None:
    current = period("2026-03-20", "2026-04-02", "Europe/Berlin")
    before = current.previous()
    assert before.end == current.start and before.days == current.days == 14


def test_a_period_that_includes_today_is_not_complete() -> None:
    assert not period("2026-12-01", "2026-12-24").is_complete(NOW)
    assert period("2026-12-01", "2026-12-23").is_complete(NOW)


@pytest.mark.parametrize(
    ("first", "last", "timezone", "message"),
    [
        ("2026-03-02", "2026-03-01", "UTC", "'to' must not be before 'from'"),
        ("2026-12-01", "2026-12-25", "UTC", "future"),
        ("2025-01-01", "2026-12-01", "UTC", "at most 366 days"),
        ("2026-03-01", "2026-03-02", "Mars/Olympus", "time zone"),
        ("2026-03-01", "2026-03-02", "../etc/passwd", "time zone"),
        ("0001-01-01", "0001-01-02", "UTC", "2000"),
    ],
)
def test_impossible_periods_are_refused(first: str, last: str, timezone: str, message: str) -> None:
    with pytest.raises(InvalidQueryError, match=message):
        period(first, last, timezone)
