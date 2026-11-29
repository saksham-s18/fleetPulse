"""Unit tests for GPS history query validation and response serialisation."""

from datetime import UTC, datetime, timedelta, timezone
from types import SimpleNamespace
from uuid import uuid4

import pytest
from pydantic import ValidationError

from app.schemas.gps_history import (
    DEFAULT_HISTORY_PAGE_SIZE,
    MAX_HISTORY_PAGE_SIZE,
    GpsHistoryQuery,
    GpsHistorySort,
    GpsTelemetryRead,
)


def test_query_defaults_match_the_public_contract() -> None:
    query = GpsHistoryQuery()

    assert query.from_ is None
    assert query.to is None
    assert query.page == 1
    assert query.page_size == DEFAULT_HISTORY_PAGE_SIZE == 50
    assert query.sort is GpsHistorySort.DESC


def test_query_accepts_the_from_alias_and_normalises_to_utc() -> None:
    query = GpsHistoryQuery.model_validate(
        {
            "from": "2026-01-01T02:00:00+02:00",
            "to": "2026-01-01T03:00:00-05:00",
        }
    )

    assert query.from_ == datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    assert query.to == datetime(2026, 1, 1, 8, 0, tzinfo=UTC)
    assert query.from_.tzinfo is UTC
    assert query.to.tzinfo is UTC


def test_query_accepts_explicit_utc_offsets() -> None:
    query = GpsHistoryQuery.model_validate({"from": "2026-01-01T00:00:00+00:00", "sort": "asc"})

    assert query.from_ == datetime(2026, 1, 1, tzinfo=UTC)
    assert query.sort is GpsHistorySort.ASC


@pytest.mark.parametrize("field", ["from", "to"])
def test_query_rejects_naive_timestamps(field: str) -> None:
    with pytest.raises(ValidationError, match="timezone offset"):
        GpsHistoryQuery.model_validate({field: "2026-01-01T00:00:00"})


def test_query_rejects_a_range_where_from_is_after_to() -> None:
    with pytest.raises(ValidationError, match="must not be after"):
        GpsHistoryQuery.model_validate(
            {
                "from": "2026-01-02T00:00:00Z",
                "to": "2026-01-01T00:00:00Z",
            }
        )


def test_query_allows_an_equal_range() -> None:
    query = GpsHistoryQuery.model_validate(
        {"from": "2026-01-01T00:00:00Z", "to": "2026-01-01T00:00:00Z"}
    )

    assert query.from_ == query.to


@pytest.mark.parametrize(
    "payload",
    [
        {"page": 0},
        {"page": -1},
        {"page_size": 0},
        {"page_size": MAX_HISTORY_PAGE_SIZE + 1},
        {"sort": "newest"},
    ],
)
def test_query_rejects_invalid_values(payload: dict[str, object]) -> None:
    with pytest.raises(ValidationError):
        GpsHistoryQuery.model_validate(payload)


def test_query_accepts_the_maximum_page_size() -> None:
    query = GpsHistoryQuery.model_validate({"page_size": MAX_HISTORY_PAGE_SIZE})

    assert query.page_size == 200


def test_query_forbids_unknown_parameters() -> None:
    with pytest.raises(ValidationError):
        GpsHistoryQuery.model_validate({"unknown": "value"})


def test_response_serialises_all_public_fields() -> None:
    event_id = uuid4()
    vehicle_id = uuid4()
    shipment_id = uuid4()
    recorded_at = datetime(2026, 1, 1, 12, 30, tzinfo=UTC)
    received_at = recorded_at + timedelta(seconds=2)
    row = SimpleNamespace(
        event_id=event_id,
        vehicle_id=vehicle_id,
        shipment_id=shipment_id,
        latitude=52.52,
        longitude=13.405,
        speed_kmh=42.5,
        heading=90.0,
        recorded_at=recorded_at,
        received_at=received_at,
        schema_version="2.0",
    )

    model = GpsTelemetryRead.model_validate(row)
    payload = model.model_dump(mode="json")

    assert set(payload) == {
        "event_id",
        "vehicle_id",
        "shipment_id",
        "latitude",
        "longitude",
        "speed_kmh",
        "heading",
        "recorded_at",
        "received_at",
        "schema_version",
    }
    assert payload["event_id"] == str(event_id)
    assert payload["vehicle_id"] == str(vehicle_id)
    assert payload["shipment_id"] == str(shipment_id)
    assert payload["speed_kmh"] == 42.5
    assert payload["recorded_at"] == "2026-01-01T12:30:00Z"
    assert payload["received_at"] == "2026-01-01T12:30:02Z"
    assert payload["schema_version"] == "2.0"


def test_response_allows_a_missing_shipment_and_heading() -> None:
    row = SimpleNamespace(
        event_id=uuid4(),
        vehicle_id=uuid4(),
        shipment_id=None,
        latitude=52.52,
        longitude=13.405,
        speed_kmh=0.0,
        heading=None,
        recorded_at=datetime(2026, 1, 1, tzinfo=timezone(timedelta(hours=2))),
        received_at=datetime(2026, 1, 1, tzinfo=UTC),
        schema_version="1.0",
    )

    payload = GpsTelemetryRead.model_validate(row).model_dump(mode="json")

    assert payload["shipment_id"] is None
    assert payload["heading"] is None
