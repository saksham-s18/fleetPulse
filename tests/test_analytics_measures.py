"""A number is only shown when there is data behind it."""

import pytest

from app.schemas.analytics import Change, DataStatus, Distribution, Rate


def test_a_rate_shows_its_numerator_and_denominator() -> None:
    rate = Rate.of(2, 3)
    assert rate.value == 0.6667
    assert (rate.numerator, rate.denominator, rate.status) == (2, 3, DataStatus.OK)


def test_nothing_measured_is_not_zero_percent() -> None:
    rate = Rate.of(0, 0)
    assert rate.value is None and rate.status is DataStatus.INSUFFICIENT_DATA
    assert Rate.of(0, 4).value == 0.0


def test_a_small_sample_gives_counts_but_no_rate() -> None:
    rate = Rate.of(1, 4, minimum=5)
    assert rate.value is None and rate.status is DataStatus.INSUFFICIENT_DATA
    assert (rate.numerator, rate.denominator) == (1, 4)
    assert Rate.of(4, 5, minimum=5).value == 0.8


def test_a_rate_never_exceeds_one() -> None:
    assert Rate.of(25.0, 24.0).value == 1.0


def test_an_empty_distribution_has_no_average() -> None:
    empty = Distribution.of(0, None, None, None)
    assert empty.status is DataStatus.INSUFFICIENT_DATA
    assert empty.mean is empty.median is empty.p90 is None
    known = Distribution.of(3, 10.04, 9.0, 12.0)
    assert (known.mean, known.sample, known.status) == (10.0, 3, DataStatus.OK)


@pytest.mark.parametrize(
    ("current", "previous", "difference", "ratio"),
    [
        (12.0, 10.0, 2.0, 0.2),
        (5.0, 10.0, -5.0, -0.5),
        # Growth from nothing has no percentage, and unknown is not zero.
        (5.0, 0.0, 5.0, None),
        (None, 10.0, None, None),
        (5.0, None, None, None),
    ],
)
def test_a_change_needs_two_known_values(
    current: float | None, previous: float | None, difference: float | None, ratio: float | None
) -> None:
    change = Change.of(current, previous)
    assert (change.change, change.change_ratio) == (difference, ratio)
