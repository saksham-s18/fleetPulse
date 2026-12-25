"""Analytics over HTTP: permissions, isolation, validation, exports."""

from __future__ import annotations

import csv
import io
from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

import pytest
import pytest_asyncio
from sqlalchemy import select, text

from app.models import AuditEvent, Organization, OrganizationMembership
from app.models.enums import MembershipStatus, OrganizationStatus, ReportKind
from app.security.permissions import (
    ORGANIZATION_ROLE_PERMISSIONS,
    OrganizationRole,
    Permission,
    Role,
)
from app.services.analytics.exports import EXPORTS
from tests.integration.analytics_support import World, build_world
from tests.integration.tenancy_support import API, SERVICE_TOKEN, Actor, TenancyHarness

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

ANALYST = OrganizationRole.ANALYST
WEEK = "from=2026-03-02&to=2026-03-08"
COLLECTIONS = ("overview", "fleet", "shipments", "drivers", "routes", "trends")
#: Routes with a resource id, for the matrix in ``test_tenant_isolation.py``;
#: see test_another_organizations_rows_do_not_exist.
BY_ID = [
    ("GET", "/analytics/vehicles/{vehicle_id}", None),
    ("GET", "/analytics/drivers/{driver_id}", None),
    ("GET", "/analytics/shipments/{shipment_id}", None),
    # The report name is not an id: test_every_export_holds_only_the_callers_rows
    ("GET", "/analytics/exports/{report}", None),
]


@dataclass
class Tenant:
    world: World
    analyst: Actor

    async def answer(self, path: str) -> dict[str, Any]:
        response = await self.analyst.get(f"/analytics/{path}")
        assert response.status_code == 200, response.text
        body: dict[str, Any] = response.json()
        return body

    async def export(self, report: str, query: str = WEEK) -> list[dict[str, str]]:
        response = await self.analyst.get(f"/analytics/exports/{report}?{query}")
        assert response.status_code == 200, response.text
        return list(csv.DictReader(io.StringIO(response.content.decode(), newline="")))


@pytest_asyncio.fixture
async def pair(tenants: TenancyHarness) -> AsyncIterator[tuple[Tenant, Tenant]]:
    """Two organizations with the same fleet; the first has one more vehicle type."""
    found = []
    for _ in range(2):
        organization_id = await tenants.organization()
        world = await build_world(organization_id).save(tenants.factory)
        found.append(Tenant(world, await tenants.member(organization_id, ANALYST)))
    yield found[0], found[1]


async def test_every_report_answers_with_the_figures_of_the_period(
    pair: tuple[Tenant, Tenant],
) -> None:
    mine, _ = pair
    overview = await mine.answer(f"overview?{WEEK}")
    assert overview["kpis"]["shipments_delivered"]["current"] == 4
    assert overview["period"] == {
        "first_day": "2026-03-02",
        "last_day": "2026-03-08",
        "timezone": "UTC",
        "starts_at": "2026-03-02T00:00:00Z",
        "ends_at": "2026-03-09T00:00:00Z",
        "is_complete": True,
    }
    fleet = await mine.answer(f"fleet?{WEEK}&compare=true&sort=-distance&page_size=1")
    assert fleet["current"]["distance_km"] == 350 and fleet["previous"]["distance_km"] == 40
    assert fleet["vehicles"]["total"] == 3
    assert [row["vehicle"]["registration_number"] for row in fleet["vehicles"]["items"]] == ["V2"]
    assert (await mine.answer(f"shipments?{WEEK}"))["current"]["on_time_rate"]["denominator"] == 3
    assert (await mine.answer(f"drivers?{WEEK}"))["drivers"]["total"] == 3
    assert (await mine.answer(f"routes?{WEEK}"))["routes"]["total"] == 2
    assert len((await mine.answer(f"trends?{WEEK}&interval=week"))["points"]) == 1
    for name, reference in (("vehicles", "V1"), ("drivers", "D1")):
        report = await mine.answer(f"{name}/{mine.world[reference]}?{WEEK}")
        assert report["current"]["distance_km"] == 150
    assert (await mine.answer(f"shipments/{mine.world['S2']}"))["minutes_past_deadline"] == 30


async def test_answers_are_not_stored_by_browsers_or_proxies(pair: tuple[Tenant, Tenant]) -> None:
    for path in ("overview", f"exports/fleet_utilization?{WEEK}"):
        response = await pair[0].analyst.get(f"/analytics/{path}")
        assert response.headers["cache-control"] == "no-store"


async def test_another_organizations_rows_do_not_exist(pair: tuple[Tenant, Tenant]) -> None:
    mine, theirs = pair
    for name, reference in (("vehicles", "V1"), ("drivers", "D1"), ("shipments", "S1")):
        foreign = await mine.analyst.get(f"/analytics/{name}/{theirs.world[reference]}")
        unknown = await mine.analyst.get(f"/analytics/{name}/{uuid4()}")
        assert foreign.status_code == unknown.status_code == 404
        assert foreign.json()["error"]["message"] == unknown.json()["error"]["message"]
    # As a filter it matches nothing, like any unknown id.
    vehicle, driver, route = ("vehicle_id", "V1"), ("driver_id", "D1"), ("route_id", "R1")
    for path, filters in (
        ("fleet", (vehicle, driver)),
        ("shipments", (vehicle, driver, route)),
        ("drivers", (driver,)),
        ("routes", (vehicle, driver, route)),
        ("trends", (vehicle, driver)),
    ):
        for name, reference in filters:
            accepted = f"{path}?{WEEK}&{name}={theirs.world[reference]}"
            foreign = await mine.analyst.get(f"/analytics/{accepted}")
            unknown = await mine.analyst.get(f"/analytics/{path}?{WEEK}&{name}={uuid4()}")
            one, other = foreign.json(), unknown.json()
            for body in (one, other):
                body.pop("generated_at", None)
                body.get("now", {}).pop("as_of", None)
            assert one == other, (path, name)
            whole = (await mine.analyst.get(f"/analytics/{path}?{WEEK}")).json()
            assert whole.get("current", whole.get("points")) != one.get(
                "current", one.get("points")
            ), (path, name)


async def test_every_export_holds_only_the_callers_rows(pair: tuple[Tenant, Tenant]) -> None:
    mine, _ = pair
    expected = {
        "fleet_utilization": ["V1", "V2", "V3"],
        "driver_performance": ["Driver D1", "Driver D2", "Driver D3"],
        "shipment_delivery": ["S1", "S2", "S3", "S4", "S5"],
        "delay_analysis": ["S2", "S3", "S6"],
        "route_performance": ["R1", "R2"],
    }
    assert set(expected) == set(ReportKind)
    for report, names in expected.items():
        rows = await mine.export(report)
        assert [next(iter(row.values())) for row in rows] == names, report


async def test_the_content_of_the_exports(pair: tuple[Tenant, Tenant]) -> None:
    mine, _ = pair
    fleet = (await mine.export("fleet_utilization"))[1]
    assert fleet["distance_km"] == "200.0" and fleet["utilization_rate"] == "0.0238"
    drivers = (await mine.export("driver_performance"))[0]
    # Two measured deliveries are too few for a rate; the cell stays empty.
    assert (drivers["deliveries"], drivers["on_time_rate"]) == ("2", "")
    shipments = await mine.export("shipment_delivery", f"{WEEK}&timezone=Europe/Berlin")
    assert shipments[0]["delivered_at"] == "2026-03-02T10:45:00+01:00"
    assert [row["result"] for row in shipments] == [
        "on_time",
        "late",
        "late",
        "no_deadline",
        "cancelled",
    ]
    assert (shipments[2]["vehicle"], shipments[2]["driver"]) == ("V2", "Driver D2")
    assert shipments[2]["route"] == "R2"
    assert shipments[4]["cancelled_at"] == "2026-03-05T10:00:00+01:00"
    delays = await mine.export("delay_analysis")
    assert [row["minutes_late"] for row in delays[:2]] == ["30.0", "120.0"]
    assert (delays[1]["became_delayed_at"], delays[1]["route_deviations"]) == (
        "2026-03-04T09:00:00+00:00",
        "2",
    )
    assert delays[2]["status"] == "in_transit" and float(delays[2]["minutes_late"]) > 0


async def test_an_export_is_a_download_and_leaves_a_trace(
    pair: tuple[Tenant, Tenant], tenants: TenancyHarness
) -> None:
    mine, _ = pair
    response = await mine.analyst.get(f"/analytics/exports/driver_performance?{WEEK}")
    assert response.headers["content-type"] == "text/csv; charset=utf-8"
    assert response.headers["content-disposition"] == (
        'attachment; filename="driver_performance_2026-03-02_2026-03-08.csv"'
    )
    assert response.headers["x-content-type-options"] == "nosniff"
    async with tenants.factory() as session:
        event = await session.scalar(
            select(AuditEvent).where(
                AuditEvent.organization_id == mine.world.organization_id,
                AuditEvent.action == "analytics.export",
            )
        )
    assert event is not None and event.actor_user_id == mine.analyst.user_id
    assert (event.resource_id, event.details["rows"]) == ("driver_performance", 3)


async def test_a_too_large_export_is_refused_not_cut_off(
    pair: tuple[Tenant, Tenant], tenants: TenancyHarness
) -> None:
    mine, _ = pair
    tenants.app.state.settings = tenants.settings.model_copy(
        update={"analytics_export_max_rows": 2}
    )
    refused = await mine.analyst.get(f"/analytics/exports/fleet_utilization?{WEEK}")
    assert refused.status_code == 422 and "2 rows" in refused.json()["error"]["message"]
    exact = await mine.analyst.get(f"/analytics/exports/route_performance?{WEEK}")
    assert exact.status_code == 200


@pytest.mark.parametrize(
    "path",
    [
        "fleet?from=2026-03-08&to=2026-03-02",
        "fleet?from=2020-01-01&to=2026-03-02",
        "fleet?from=yesterday",
        "fleet?timezone=Mars/Olympus",
        "fleet?sort=password",
        "fleet?sort=-name;drop table vehicles",
        "fleet?page_size=101",
        "fleet?page=0",
        "fleet?utilization_below=1.5",
        "drivers?sort=registration",
        "trends?interval=second",
        "shipments?vehicle_id=not-an-id",
        "exports/passwords",
    ],
)
async def test_invalid_questions_are_refused(tenants: TenancyHarness, path: str) -> None:
    analyst = await tenants.member(await tenants.organization(), ANALYST)
    response = await analyst.get(f"/analytics/{path}")
    assert response.status_code == 422, response.text
    assert response.json()["error"]["code"] == "validation_error"


async def test_a_date_in_the_future_is_refused(tenants: TenancyHarness) -> None:
    analyst = await tenants.member(await tenants.organization(), ANALYST)
    ahead = (datetime.now(UTC) + timedelta(days=3)).date()
    assert (await analyst.get(f"/analytics/overview?to={ahead}")).status_code == 422


async def test_who_may_not_read_analytics(pair: tuple[Tenant, Tenant], tenants: Any) -> None:
    mine, theirs = pair
    paths = [f"/analytics/{name}" for name in (*COLLECTIONS, "exports/fleet_utilization")]
    theirs_id = str(theirs.world.organization_id)
    operator = await tenants.user("operator", Role.FLEET_ADMIN)
    for path in paths:
        assert (await tenants.client.get(f"{API}{path}")).status_code == 401
        machine = {"X-Service-Token": SERVICE_TOKEN}
        assert (await tenants.client.get(f"{API}{path}", headers=machine)).status_code == 403
        # Naming an organization one is not a member of.
        header = {"X-Organization-ID": theirs_id}
        assert (await mine.analyst.get(path, headers=header)).status_code in {403, 404}, path
        # Whoever operates the platform is no member of a customer either.
        assert (await operator.get(path, headers=header)).status_code in {403, 404}, path


async def test_each_report_needs_the_permission_of_its_subject() -> None:
    """All roles may read all of it today; a future role may not."""
    analyst = ORGANIZATION_ROLE_PERMISSIONS[ANALYST]
    for kind, export in EXPORTS.items():
        assert Permission.ANALYTICS_READ in export.permissions, kind
        assert len(export.permissions) > 1 and export.permissions <= analyst
    assert Permission.DRIVER_READ in EXPORTS[ReportKind.SHIPMENT_DELIVERY].permissions


async def test_a_member_of_two_organizations_sees_the_chosen_one(
    pair: tuple[Tenant, Tenant], tenants: TenancyHarness
) -> None:
    mine, theirs = pair
    await tenants.join(mine.analyst, theirs.world.organization_id, ANALYST)
    first, second = mine.world.organization_id, theirs.world.organization_id
    assert (await mine.analyst.at(None).get("/analytics/fleet")).status_code == 400
    for organization_id, world, other in (
        (first, mine.world, theirs.world),
        (second, theirs.world, mine.world),
    ):
        actor = mine.analyst.at(organization_id)
        assert (await actor.get(f"/analytics/vehicles/{world['V1']}")).status_code == 200
        assert (await actor.get(f"/analytics/vehicles/{other['V1']}")).status_code == 404


@pytest.mark.parametrize("why", ["removed", "suspended"])
async def test_access_ends_at_once(
    pair: tuple[Tenant, Tenant], tenants: TenancyHarness, why: str
) -> None:
    mine, _ = pair
    path = f"/analytics/overview?{WEEK}"
    assert (await mine.analyst.get(path)).status_code == 200
    async with tenants.factory() as session:
        if why == "suspended":
            organization = await session.get_one(Organization, mine.world.organization_id)
            organization.status = OrganizationStatus.SUSPENDED
        else:
            membership = await session.scalar(
                select(OrganizationMembership).where(
                    OrganizationMembership.user_id == mine.analyst.user_id
                )
            )
            assert membership is not None
            membership.status = MembershipStatus.DEACTIVATED
            membership.deactivated_at = datetime.now(UTC)
        await session.commit()
    assert (await mine.analyst.get(path)).status_code in {403, 404}


async def test_the_organizations_time_zone_is_the_default(
    pair: tuple[Tenant, Tenant], tenants: TenancyHarness
) -> None:
    mine, theirs = pair
    owner = await tenants.member(mine.world.organization_id, OrganizationRole.OWNER)
    path = f"/organizations/{mine.world.organization_id}/settings"
    changed = await owner.patch(path, {"timezone": "Europe/Berlin"})
    assert changed.status_code == 200, changed.text
    berlin = await mine.answer(f"shipments?{WEEK}")
    assert berlin["period"]["starts_at"] == "2026-03-02T00:00:00+01:00"
    assert berlin["current"]["created"] == 5
    assert (await theirs.answer(f"shipments?{WEEK}"))["current"]["created"] == 6


async def test_a_slow_query_ends_with_a_clear_answer(
    pair: tuple[Tenant, Tenant], tenants: TenancyHarness, monkeypatch: pytest.MonkeyPatch
) -> None:
    from app.repositories.analytics.fleet import FleetAnalyticsRepository

    async def slow(self: Any, *_args: Any) -> None:
        await self._session.execute(text("SELECT pg_sleep(5)"))

    monkeypatch.setattr(FleetAnalyticsRepository, "states", slow)
    tenants.app.state.settings = tenants.settings.model_copy(
        update={"analytics_statement_timeout_ms": 100}
    )
    response = await pair[0].analyst.get("/analytics/fleet")
    assert response.status_code == 503
    assert response.json()["error"]["code"] == "database_timeout"


async def test_analytics_cannot_write(pair: tuple[Tenant, Tenant], tenants: TenancyHarness) -> None:
    """The transaction is read-only: a mistake in a query cannot change fleet data."""
    from sqlalchemy.exc import DBAPIError

    from app.services.analytics.service import AnalyticsService

    async with tenants.factory() as session:
        service = AnalyticsService(session, tenants.settings, pair[0].world.organization_id)
        with pytest.raises(DBAPIError, match="read-only"):
            async with service._snapshot():
                await session.execute(text("UPDATE vehicles SET vehicle_type = 'x'"))
