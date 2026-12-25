"""When a scheduled report runs, and which period it covers."""

from datetime import UTC, date, datetime, timedelta

import pytest

from app.models.enums import ReportFrequency
from app.services.analytics.periods import time_zone
from app.services.analytics.timing import latest_run, next_run, period_before

BERLIN, TOKYO, UTC_ZONE = time_zone("Europe/Berlin"), time_zone("Asia/Tokyo"), time_zone("UTC")
DAILY, WEEKLY, MONTHLY = ReportFrequency


def utc(*when: int) -> datetime:
    return datetime(*when, tzinfo=UTC)  # type: ignore[misc,arg-type]


@pytest.mark.parametrize(
    ("frequency", "zone", "after", "expected"),
    [
        (DAILY, UTC_ZONE, utc(2026, 3, 20, 5, 59), utc(2026, 3, 20, 6)),
        # Strictly later: a run does not schedule itself again.
        (DAILY, UTC_ZONE, utc(2026, 3, 20, 6), utc(2026, 3, 21, 6)),
        (DAILY, BERLIN, utc(2026, 3, 20, 5, 30), utc(2026, 3, 21, 5)),
        # The date is the local one: it is already the 21st in Tokyo.
        (DAILY, TOKYO, utc(2026, 3, 20, 22), utc(2026, 3, 21, 21)),
        (WEEKLY, UTC_ZONE, utc(2026, 3, 20, 12), utc(2026, 3, 23, 6)),
        (WEEKLY, UTC_ZONE, utc(2026, 3, 23, 5), utc(2026, 3, 23, 6)),
        (MONTHLY, UTC_ZONE, utc(2026, 12, 1, 6), utc(2027, 1, 1, 6)),
        (MONTHLY, UTC_ZONE, utc(2026, 1, 31, 12), utc(2026, 2, 1, 6)),
    ],
)
def test_the_next_run(
    frequency: ReportFrequency, zone: object, after: datetime, expected: datetime
) -> None:
    assert next_run(frequency, 6, zone, after) == expected  # type: ignore[arg-type]


@pytest.mark.parametrize("hour", [2, 3])
def test_a_clock_change_neither_skips_nor_repeats_a_run(hour: int) -> None:
    """02:00 does not exist on 29 March and exists twice on 25 October in Berlin."""
    for start in (utc(2026, 3, 26), utc(2026, 10, 22)):
        moment, days = start, []
        for _ in range(7):
            moment = next_run(DAILY, hour, BERLIN, moment)
            days.append(period_before(DAILY, moment, BERLIN)[0])
        assert days == [days[0] + timedelta(days=n) for n in range(7)]


@pytest.mark.parametrize(
    ("frequency", "now", "run", "period"),
    [
        (DAILY, utc(2026, 3, 20, 7), utc(2026, 3, 20, 6), (date(2026, 3, 19),) * 2),
        (DAILY, utc(2026, 3, 20, 5), utc(2026, 3, 19, 6), (date(2026, 3, 18),) * 2),
        (
            WEEKLY,
            utc(2026, 3, 27, 7),
            utc(2026, 3, 23, 6),
            (date(2026, 3, 16), date(2026, 3, 22)),
        ),
        (
            MONTHLY,
            utc(2026, 3, 1, 6),
            utc(2026, 3, 1, 6),
            (date(2026, 2, 1), date(2026, 2, 28)),
        ),
    ],
)
def test_the_latest_run_covers_the_last_complete_period(
    frequency: ReportFrequency, now: datetime, run: datetime, period: tuple[date, date]
) -> None:
    assert latest_run(frequency, 6, UTC_ZONE, now) == run
    assert period_before(frequency, run, UTC_ZONE) == period
