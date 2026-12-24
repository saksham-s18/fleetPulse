"""Analytics on thousands of shipments: exact totals, bounded work.

The expected figures follow from the rule by which ``analytics_load`` makes its
rows. Time is bounded by the statement timeout only, so that a busy machine does
not fail these tests; what grows without need is found by counting statements.
"""

from __future__ import annotations

from collections.abc import AsyncIterator, Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from uuid import UUID

import pytest
import pytest_asyncio
from sqlalchemy import event

from app.core.config import Settings
from app.models.enums import ReportKind
from app.security.tenancy import tenant_scope
from app.services.analytics.exports import ExportTooLargeError, export_report
from app.services.analytics.service import AnalyticsQuery, AnalyticsService
from tests.integration.analytics_load import analyze, load
from tests.integration.tenancy_support import TenancyHarness

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

QUESTIONS = ("overview", "fleet", "shipments", "drivers", "routes", "trends")
MANY, FEW, VEHICLES, DAYS = 6_000, 200, 60, 365
#: Everything that was loaded lies in this period.
YEAR = AnalyticsQuery(date_from=(datetime.now(UTC) - timedelta(days=DAYS)).date(), timezone="UTC")
DELIVERED = [i for i in range(MANY) if i % 50 and DAYS * (1 - i / MANY) >= 2]


@pytest.fixture
def settings(tenants: TenancyHarness) -> Settings:
    return tenants.settings.model_copy(update={"analytics_statement_timeout_ms": 5_000})


@pytest_asyncio.fixture
async def tenants_of_two_sizes(tenants: TenancyHarness) -> AsyncIterator[tuple[UUID, UUID]]:
    large, small = await tenants.organization("Large"), await tenants.organization("Small")
    async with tenants.factory() as session:
        for organization_id, shipments in ((large, MANY), (small, FEW)):
            await load(session, organization_id, shipments=shipments, vehicles=VEHICLES, days=DAYS)
        await session.commit()
        await analyze(session)
        await session.commit()
    yield large, small


@contextmanager
def counted(tenants: TenancyHarness) -> Iterator[list[str]]:
    engine = tenants.factory.kw["bind"].sync_engine
    statements: list[str] = []

    def record(_c: object, _k: object, statement: str, *_: object) -> None:
        statements.append(statement)

    event.listen(engine, "before_cursor_execute", record)
    try:
        yield statements
    finally:
        event.remove(engine, "before_cursor_execute", record)


async def test_totals_are_exact_whatever_other_tenants_have(
    tenants: TenancyHarness, settings: Settings, tenants_of_two_sizes: tuple[UUID, UUID]
) -> None:
    large, _ = tenants_of_two_sizes
    late = [i for i in DELIVERED if i % 11 > 6]
    with tenant_scope(large):
        async with tenants.factory() as session:
            service = AnalyticsService(session, settings, large)
            shipments = (await service.shipments(YEAR)).current
            fleet = (await service.fleet(YEAR)).current
            routes = await service.routes(YEAR)
            trend = (await service.trends(YEAR)).points

    assert (shipments.created, shipments.cancelled) == (MANY, MANY // 50)
    assert (shipments.delivered, shipments.late) == (len(DELIVERED), len(late))
    assert shipments.became_delayed == len(late)
    # Announced last 80 minutes before the arrival, 9 minutes too late.
    assert shipments.eta_accuracy.absolute_error_minutes.sample == len(DELIVERED)
    assert shipments.eta_accuracy.bias_minutes == -9
    assert fleet.trips_completed == len(DELIVERED)
    assert fleet.distance_km == 80 * len(DELIVERED)
    assert fleet.operating_hours == 2 * len(DELIVERED)
    assert fleet.stopped_hours == len(DELIVERED) / 2
    assert fleet.vehicles_in_service == VEHICLES - VEHICLES // 20
    assert routes.current.deviations == len([i for i in DELIVERED if i % 12 == 0])
    assert routes.hotspots
    assert len(trend) == DAYS + 1
    assert sum(point.shipments_delivered for point in trend) == len(DELIVERED)
    assert sum(point.trips for point in trend) == len(DELIVERED)


async def test_the_number_of_statements_does_not_grow_with_the_data(
    tenants: TenancyHarness, settings: Settings, tenants_of_two_sizes: tuple[UUID, UUID]
) -> None:
    counts: list[dict[str, int]] = []
    for organization_id in tenants_of_two_sizes:
        found = {}
        with tenant_scope(organization_id):
            async with tenants.factory() as session:
                service = AnalyticsService(session, settings, organization_id)
                for question in QUESTIONS:
                    with counted(tenants) as statements:
                        await getattr(service, question)(YEAR)
                    found[question] = len(statements)
                for kind in ReportKind:
                    with counted(tenants) as statements:
                        await export_report(service, kind, YEAR, max_rows=MANY)
                    found[kind.value] = len(statements)
        counts.append(found)

    assert counts[0] == counts[1]
    assert max(counts[0].values()) <= 50


async def test_a_file_that_is_too_long_is_refused_before_it_is_read(
    tenants: TenancyHarness, settings: Settings, tenants_of_two_sizes: tuple[UUID, UUID]
) -> None:
    large, _ = tenants_of_two_sizes
    closed = len(DELIVERED) + MANY // 50
    with tenant_scope(large):
        async with tenants.factory() as session:
            service = AnalyticsService(session, settings, large)
            file = await export_report(service, ReportKind.SHIPMENT_DELIVERY, YEAR, max_rows=closed)
            with pytest.raises(ExportTooLargeError), counted(tenants) as statements:
                await export_report(
                    service, ReportKind.SHIPMENT_DELIVERY, YEAR, max_rows=closed - 1
                )

    assert file.rows == closed
    assert file.content.count(b"\r\n") == closed + 1
    listed = [statement for statement in statements if "shipments.reference" in statement]
    assert not listed
