"""CSV files that a spreadsheet opens without surprises."""

import csv
import io
from datetime import UTC, date, datetime
from typing import Any

import pytest
from fastapi.routing import APIRoute

from app.api.routes.analytics import router
from app.models.enums import ReportKind, VehicleStatus
from app.security.permissions import Permission
from app.services.analytics.exports import EXPORTS, render_csv
from app.services.analytics.periods import time_zone


def cells(*row: Any) -> list[str]:
    content = render_csv(["c"] * len(row), [row], time_zone("Europe/Berlin"))
    return list(csv.reader(io.StringIO(content.decode("utf-8"), newline="")))[1]


def test_text_survives_a_round_trip() -> None:
    awkward = 'Müller, "Söhne"\r\nBerlin; 1/2'
    assert cells(awkward, "plain", "漢字") == [awkward, "plain", "漢字"]


@pytest.mark.parametrize("start", ["=", "+", "-", "@", "\t", "\r", "\n", " =", "\uff1d"])
def test_text_from_users_is_never_a_formula(start: str) -> None:
    """A driver may be called ``=HYPERLINK(...)``; the file must not run it."""
    (cell,) = cells(f"{start}HYPERLINK(1)")
    assert cell == f"'{start}HYPERLINK(1)"


def test_numbers_stay_numbers() -> None:
    assert cells(-15.5, 0, 12, 0.25) == ["-15.5", "0", "12", "0.25"]


def test_missing_values_are_empty_not_zero() -> None:
    assert cells(None, 0, "") == ["", "0", ""]


def test_times_are_local_and_name_their_offset() -> None:
    summer = datetime(2026, 7, 1, 22, 30, 15, 999, tzinfo=UTC)
    winter = datetime(2026, 1, 1, 12, tzinfo=UTC)
    assert cells(summer, winter, date(2026, 7, 1)) == [
        "2026-07-02T00:30:15+02:00",
        "2026-01-01T13:00:00+01:00",
        "2026-07-01",
    ]


def test_enums_booleans_and_line_ends() -> None:
    assert cells(VehicleStatus.ACTIVE, True, False) == ["active", "true", "false"]
    content = render_csv(["a", "b"], [(1, 2)], time_zone("UTC"))
    assert content == b"a,b\r\n1,2\r\n"


@pytest.mark.parametrize(
    ("kind", "path"),
    [
        (ReportKind.FLEET_UTILIZATION, "/analytics/fleet"),
        (ReportKind.DRIVER_PERFORMANCE, "/analytics/drivers"),
        (ReportKind.SHIPMENT_DELIVERY, "/analytics/shipments"),
        (ReportKind.DELAY_ANALYSIS, "/analytics/shipments"),
        (ReportKind.ROUTE_PERFORMANCE, "/analytics/routes"),
    ],
)
def test_a_file_needs_at_least_the_permissions_of_the_same_figures_as_json(
    kind: ReportKind, path: str
) -> None:
    route = next(r for r in router.routes if isinstance(r, APIRoute) and r.path == path)
    shown = {
        cell.cell_contents
        for dependency in route.dependencies
        for cell in getattr(dependency.dependency, "__closure__", None) or ()
        if isinstance(cell.cell_contents, Permission)
    }

    assert Permission.ANALYTICS_READ in shown
    assert shown <= EXPORTS[kind].permissions
