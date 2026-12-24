"""The analytics reports as CSV files.

The figures are the ones of the JSON answers: the same rows, computed by the
same queries. A report that is longer than the limit is refused, never cut off:
a file that silently lacks rows would be worse than none.
"""

from __future__ import annotations

import asyncio
import csv
import io
from collections.abc import Awaitable, Callable, Iterable, Sequence
from dataclasses import asdict, dataclass
from datetime import date, datetime
from enum import Enum
from typing import Any
from uuid import UUID
from zoneinfo import ZoneInfo

from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import Settings
from app.core.exceptions import InvalidQueryError
from app.models.enums import ReportKind
from app.observability.metrics import ANALYTICS_EXPORTS
from app.schemas.analytics import Rate
from app.security.permissions import Permission
from app.services.analytics.periods import Period
from app.services.analytics.service import AnalyticsQuery, AnalyticsService, Context
from app.services.audit import AuditAction, AuditService
from app.services.transactions import commit_session

type Row = Sequence[Any]

#: Spreadsheets run text that starts like this, also in its full-width form.
_FORMULA_STARTS = ("=", "+", "-", "@", "\uff1d", "\uff0b", "\uff0d", "\uff20")


class ExportTooLargeError(InvalidQueryError):
    def __init__(self, limit: int) -> None:
        super().__init__(
            f"The report has more than {limit} rows. Choose a shorter period or a filter."
        )


@dataclass(frozen=True, slots=True)
class Export:
    columns: tuple[str, ...]
    #: All of them are needed: the file shows data of each kind.
    permissions: frozenset[Permission]
    rows: Callable[[AnalyticsService, Context, int], Awaitable[tuple[Sequence[Row], int]]]


@dataclass(frozen=True, slots=True)
class ExportFile:
    kind: ReportKind
    organization_id: UUID
    period: Period
    rows: int
    content: bytes

    @property
    def filename(self) -> str:
        return report_filename(self.kind, self.period.first_day, self.period.last_day)


def report_filename(kind: ReportKind, first_day: date, last_day: date) -> str:
    return f"{kind.value}_{first_day.isoformat()}_{last_day.isoformat()}.csv"


def _cell(value: Any, zone: ZoneInfo) -> Any:
    if isinstance(value, Rate):
        value = value.value
    if value is None:
        return ""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, Enum):
        return value.value
    if isinstance(value, datetime):
        return value.astimezone(zone).isoformat(timespec="seconds")
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, str):
        risky = value[:1] in ("\t", "\r", "\n") or value.lstrip().startswith(_FORMULA_STARTS)
        return f"'{value}" if risky else value
    return value


def render_csv(columns: Sequence[str], rows: Iterable[Row], zone: ZoneInfo) -> bytes:
    """RFC 4180, UTF-8, times in ``zone`` with their UTC offset."""
    buffer = io.StringIO(newline="")
    writer = csv.writer(buffer, lineterminator="\r\n")
    writer.writerow(columns)
    writer.writerows([_cell(value, zone) for value in row] for row in rows)
    return buffer.getvalue().encode("utf-8")


# -- the reports -------------------------------------------------------------------


async def _fleet(
    service: AnalyticsService, context: Context, limit: int
) -> tuple[Sequence[Row], int]:
    found, total = await service.vehicle_rows(context, limit)
    return [
        (
            row.vehicle.registration_number,
            row.vehicle.vehicle_type,
            row.vehicle.status,
            row.in_service_hours,
            row.trips,
            row.active_days,
            row.distance_km,
            row.operating_hours,
            row.stopped_hours,
            row.utilization_rate,
        )
        for row in found
    ], total


async def _drivers(
    service: AnalyticsService, context: Context, limit: int
) -> tuple[Sequence[Row], int]:
    found, total = await service.driver_rows(context, limit)
    return [
        (
            row.driver.full_name,
            row.driver.status,
            row.driver.availability,
            row.driver.license_status,
            row.driver.license_expires_on,
            row.activity.assignments,
            row.activity.deliveries,
            row.activity.on_time,
            row.activity.late,
            row.activity.not_attributable,
            row.activity.on_time_rate,
            row.activity.average_minutes_late,
            row.activity.trips,
            row.activity.distance_km,
            row.activity.operating_hours,
        )
        for row in found
    ], total


async def _shipments(
    service: AnalyticsService, context: Context, limit: int
) -> tuple[Sequence[Row], int]:
    return await service.closed_shipment_rows(context, limit)


async def _delays(
    service: AnalyticsService, context: Context, limit: int
) -> tuple[Sequence[Row], int]:
    return await service.delayed_shipment_rows(context, limit)


async def _routes(
    service: AnalyticsService, context: Context, limit: int
) -> tuple[Sequence[Row], int]:
    found, total = await service.route_rows(context, limit)
    return [
        (
            row.route.name,
            row.route.is_active,
            row.activity.shipments_planned,
            row.activity.deliveries,
            row.activity.on_time,
            row.activity.late,
            row.activity.on_time_rate,
            row.activity.average_minutes_late,
            row.activity.deviations,
            row.activity.shipments_deviated,
            row.activity.average_deviation_meters,
            row.activity.largest_deviation_meters,
            row.activity.planned_trip_hours,
            row.activity.average_trip_hours,
            row.activity.stops_per_trip,
            row.activity.prolonged_stops,
        )
        for row in found
    ], total


_READ_SHIPMENTS = frozenset(
    {
        Permission.ANALYTICS_READ,
        Permission.SHIPMENT_READ,
        Permission.VEHICLE_READ,
        Permission.DRIVER_READ,
        Permission.ROUTE_READ,
    }
)

EXPORTS: dict[ReportKind, Export] = {
    ReportKind.FLEET_UTILIZATION: Export(
        (
            "vehicle",
            "vehicle_type",
            "status_now",
            "in_service_hours",
            "trips",
            "active_days",
            "distance_km",
            "operating_hours",
            "stopped_hours",
            "utilization_rate",
        ),
        frozenset({Permission.ANALYTICS_READ, Permission.VEHICLE_READ}),
        _fleet,
    ),
    ReportKind.DRIVER_PERFORMANCE: Export(
        (
            "driver",
            "status_now",
            "availability_now",
            "license_status",
            "license_expires_on",
            "assignments",
            "deliveries",
            "on_time",
            "late",
            "not_attributable",
            "on_time_rate",
            "average_minutes_late",
            "trips",
            "distance_km",
            "operating_hours",
        ),
        frozenset({Permission.ANALYTICS_READ, Permission.DRIVER_READ, Permission.SHIPMENT_READ}),
        _drivers,
    ),
    ReportKind.SHIPMENT_DELIVERY: Export(
        (
            "shipment",
            "result",
            "created_at",
            "deadline",
            "delivered_at",
            "cancelled_at",
            "minutes_past_deadline",
            "hours_to_delivery",
            "vehicle",
            "driver",
            "route",
        ),
        _READ_SHIPMENTS,
        _shipments,
    ),
    ReportKind.DELAY_ANALYSIS: Export(
        (
            "shipment",
            "status",
            "deadline",
            "delivered_at",
            "minutes_late",
            "became_delayed_at",
            "route_deviations",
            "prolonged_stops",
            "vehicle",
            "driver",
            "route",
        ),
        _READ_SHIPMENTS,
        _delays,
    ),
    ReportKind.ROUTE_PERFORMANCE: Export(
        (
            "route",
            "is_active",
            "shipments_planned",
            "deliveries",
            "on_time",
            "late",
            "on_time_rate",
            "average_minutes_late",
            "deviations",
            "shipments_deviated",
            "average_deviation_meters",
            "largest_deviation_meters",
            "planned_trip_hours",
            "average_trip_hours",
            "stops_per_trip",
            "prolonged_stops",
        ),
        frozenset(
            {
                Permission.ANALYTICS_READ,
                Permission.ROUTE_READ,
                Permission.SHIPMENT_READ,
                Permission.HISTORY_READ,
            }
        ),
        _routes,
    ),
}


class ReportExporter:
    """An export that a person asked for."""

    def __init__(
        self, session: AsyncSession, settings: Settings, analytics: AnalyticsService
    ) -> None:
        self._session = session
        self._settings = settings
        self._analytics = analytics

    async def download(self, kind: ReportKind, query: AnalyticsQuery) -> ExportFile:
        file = await export_report(
            self._analytics, kind, query, max_rows=self._settings.analytics_export_max_rows
        )
        # A file leaves the reach of permissions; who took it must stay known.
        AuditService(self._session).record(
            AuditAction.ANALYTICS_EXPORT,
            resource_type="report",
            resource_id=kind.value,
            details={
                "from": file.period.first_day.isoformat(),
                "to": file.period.last_day.isoformat(),
                "rows": file.rows,
                "filters": {
                    name: str(value)
                    for name, value in asdict(query.filters).items()
                    if value is not None
                },
            },
        )
        await commit_session(self._session)
        return file


async def export_report(
    service: AnalyticsService, kind: ReportKind, query: AnalyticsQuery, *, max_rows: int
) -> ExportFile:
    outcome = "error"
    try:
        context = await service.context(query)
        export = EXPORTS[kind]

        async def compute(context: Context) -> tuple[Sequence[Row], int]:
            return await export.rows(service, context, max_rows)

        rows, total = await service.compute(f"export_{kind.value}", context, compute)
        if total > max_rows:
            outcome = "too_large"
            raise ExportTooLargeError(max_rows)
        content = await asyncio.to_thread(render_csv, export.columns, rows, context.period.zone)
        outcome = "ok"
        return ExportFile(kind, context.organization_id, context.period, total, content)
    finally:
        ANALYTICS_EXPORTS.labels(kind.value, outcome).inc()
