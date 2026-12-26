"""One tenant can never read, change, reference or even detect another tenant's data."""

import re
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any
from uuid import UUID, uuid4

import pytest
import pytest_asyncio
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError

from app.models import (
    Alert,
    Organization,
    Shipment,
    Vehicle,
    VehicleAssignment,
    VehicleTrip,
)
from app.models.enums import (
    AlertSeverity,
    AlertType,
    OrganizationStatus,
    ShipmentStatus,
    TripStatus,
)
from app.models.tenant import TenantIsolationError
from app.repositories.alert import AlertRepository, NewAlert
from app.schemas.gps import GpsEvent
from app.security.permissions import OrganizationRole, Role
from app.security.tenancy import DEFAULT_ORGANIZATION_ID, tenant_scope
from app.services.geofence_evaluation import GeofenceEvaluator
from app.services.route_deviation import (
    DeviationOutcome,
    RouteDeviationConfig,
    RouteDeviationEvaluator,
)
from tests.integration.tenancy_support import (
    API,
    SERVICE_TOKEN,
    Actor,
    TenancyHarness,
    created,
    driver_body,
    shipment_body,
    vehicle_body,
)

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

CIRCLE = {
    "name": "Yard",
    "shape": "circle",
    "center_latitude": 52.52,
    "center_longitude": 13.405,
    "radius_meters": 500,
}
ROUTE = {
    "name": "Morning run",
    "stops": [
        {"latitude": 52.52, "longitude": 13.405},
        {"latitude": 52.60, "longitude": 13.50},
    ],
}


@dataclass
class Fleet:
    """One organization with one of everything, created through the API."""

    owner: Actor
    organization_id: UUID
    vehicle: dict[str, Any]
    driver: dict[str, Any]
    shipment: dict[str, Any]
    assignment: dict[str, Any]
    geofence: dict[str, Any]
    route: dict[str, Any]
    credential: dict[str, Any]
    alert_id: UUID
    trip_id: UUID


async def build_fleet(tenants: TenancyHarness, name: str) -> Fleet:
    organization_id = await tenants.organization(name)
    owner = await tenants.member(organization_id, OrganizationRole.OWNER)
    vehicle = await created(await owner.post("/vehicles", vehicle_body()))
    driver = await created(await owner.post("/drivers", driver_body()))
    shipment = await created(await owner.post("/shipments", shipment_body()))
    assignment = await created(
        await owner.post(
            "/assignments",
            {
                "vehicle_id": vehicle["id"],
                "driver_id": driver["id"],
                "shipment_id": shipment["id"],
            },
        )
    )
    geofence = await created(await owner.post("/geofences", CIRCLE))
    route = await created(await owner.post("/routes", ROUTE))
    credential = await created(
        await owner.post(f"/vehicles/{vehicle['id']}/device-credentials", {"label": "tracker"})
    )
    now = datetime.now(UTC)
    async with tenants.factory() as session:
        alert_id = await AlertRepository(session).create_if_absent(
            NewAlert(
                type=AlertType.VEHICLE_INACTIVE,
                severity=AlertSeverity.WARNING,
                vehicle_id=UUID(vehicle["id"]),
                dedupe_key=f"isolation:{uuid4()}",
                title="Silent",
                message="No GPS.",
                occurred_at=now,
            )
        )
        assert alert_id is not None
        trip = VehicleTrip(
            vehicle_id=UUID(vehicle["id"]),
            status=TripStatus.ACTIVE,
            started_at=now,
            start_latitude=52.52,
            start_longitude=13.405,
        )
        session.add(trip)
        await session.commit()
        trip_id = trip.id
    return Fleet(
        owner,
        organization_id,
        vehicle,
        driver,
        shipment,
        assignment,
        geofence,
        route,
        credential,
        alert_id,
        trip_id,
    )


@pytest_asyncio.fixture
async def fleets(tenants: TenancyHarness) -> tuple[Fleet, Fleet]:
    return await build_fleet(tenants, "Alpha"), await build_fleet(tenants, "Beta")


#: Every route that addresses a tenant-owned resource by id: (method, path, body).
BY_ID: list[tuple[str, str, Any]] = [
    ("GET", "/vehicles/{vehicle_id}", None),
    ("PATCH", "/vehicles/{vehicle_id}", {"vehicle_type": "truck"}),
    ("PATCH", "/vehicles/{vehicle_id}/status", {"status": "inactive"}),
    (
        "GET",
        "/vehicles/{vehicle_id}/locations/history?from=2026-01-01T00:00:00Z&to=2026-01-02T00:00:00Z",
        None,
    ),
    ("GET", "/vehicles/{vehicle_id}/assignments", None),
    ("GET", "/vehicles/{vehicle_id}/device-credentials", None),
    ("POST", "/vehicles/{vehicle_id}/device-credentials", {"label": "stolen"}),
    ("GET", "/vehicles/{vehicle_id}/intelligence", None),
    ("GET", "/vehicles/{vehicle_id}/intelligence/events", None),
    ("GET", "/vehicles/{vehicle_id}/trips", None),
    ("GET", "/vehicles/{vehicle_id}/stops", None),
    ("GET", "/trips/{trip_id}", None),
    ("GET", "/drivers/{driver_id}", None),
    ("PATCH", "/drivers/{driver_id}", {"full_name": "Renamed"}),
    ("PATCH", "/drivers/{driver_id}/status", {"status": "inactive"}),
    ("GET", "/drivers/{driver_id}/assignments", None),
    ("GET", "/shipments/{shipment_id}", None),
    ("PATCH", "/shipments/{shipment_id}", {"reference": "HIJACKED"}),
    ("PATCH", "/shipments/{shipment_id}/status", {"status": "cancelled"}),
    (
        "GET",
        "/shipments/{shipment_id}/locations/history?from=2026-01-01T00:00:00Z&to=2026-01-02T00:00:00Z",
        None,
    ),
    ("GET", "/shipments/{shipment_id}/assignments", None),
    ("GET", "/shipments/{shipment_id}/route", None),
    ("PUT", "/shipments/{shipment_id}/route", {"route_id": "{route_id}"}),
    ("DELETE", "/shipments/{shipment_id}/route", None),
    ("GET", "/shipments/{shipment_id}/route-history", None),
    ("GET", "/shipments/{shipment_id}/intelligence", None),
    ("GET", "/shipments/{shipment_id}/intelligence/events", None),
    ("GET", "/assignments/{assignment_id}", None),
    ("POST", "/assignments/{assignment_id}/end", {}),
    ("GET", "/alerts/{alert_id}", None),
    ("POST", "/alerts/{alert_id}/acknowledge", {}),
    ("POST", "/alerts/{alert_id}/resolve", {}),
    ("GET", "/geofences/{geofence_id}", None),
    ("PATCH", "/geofences/{geofence_id}", {"name": "Mine now"}),
    ("POST", "/geofences/{geofence_id}/deactivate", None),
    ("POST", "/geofences/{geofence_id}/activate", None),
    ("GET", "/geofences/{geofence_id}/vehicles", None),
    ("DELETE", "/geofences/{geofence_id}", None),
    ("GET", "/routes/{route_id}", None),
    ("PATCH", "/routes/{route_id}", {"name": "Mine now"}),
    ("POST", "/routes/{route_id}/revisions", {"stops": ROUTE["stops"]}),
    ("GET", "/routes/{route_id}/revisions/1", None),
    ("GET", "/routes/{route_id}/shipments", None),
    ("DELETE", "/routes/{route_id}", None),
    ("GET", "/device-credentials/{credential_id}", None),
    ("POST", "/device-credentials/{credential_id}/rotate", {}),
    ("POST", "/device-credentials/{credential_id}/revoke", {"reason": "takeover"}),
]
LISTS = {
    "/vehicles": "vehicle",
    "/drivers": "driver",
    "/shipments": "shipment",
    "/assignments": "assignment",
    "/geofences": "geofence",
    "/routes": "route",
}


def _ids(fleet: Fleet) -> dict[str, str]:
    return {
        "vehicle_id": fleet.vehicle["id"],
        "driver_id": fleet.driver["id"],
        "shipment_id": fleet.shipment["id"],
        "assignment_id": fleet.assignment["id"],
        "geofence_id": fleet.geofence["id"],
        "route_id": fleet.route["id"],
        "credential_id": fleet.credential["id"],
        "alert_id": str(fleet.alert_id),
        "trip_id": str(fleet.trip_id),
    }


async def test_every_by_id_route_hides_another_tenants_resource(
    fleets: tuple[Fleet, Fleet],
) -> None:
    alpha, beta = fleets
    ids = _ids(alpha)
    for method, template, body in BY_ID:
        path = template.format(**ids)
        payload = (
            {k: v.format(**ids) if isinstance(v, str) else v for k, v in body.items()}
            if body is not None
            else None
        )
        foreign = await beta.owner.request(method, path, json=payload)
        assert foreign.status_code == 404, f"{method} {template}: {foreign.status_code}"
        # Indistinguishable from an id that does not exist at all.
        unknown = template.format(**{key: str(uuid4()) for key in ids})
        missing = await beta.owner.request(method, unknown, json=payload)
        assert missing.status_code == 404, f"{method} {template}: {missing.text}"
        assert missing.json()["error"]["message"] == foreign.json()["error"]["message"], template

    # Nothing was changed by any of the attempts above.
    for resource, original in (
        ("vehicles", alpha.vehicle),
        ("drivers", alpha.driver),
        ("geofences", alpha.geofence),
        ("routes", alpha.route),
    ):
        now = await alpha.owner.get(f"/{resource}/{original['id']}")
        assert now.json() == original
    assert (await alpha.owner.get(f"/trips/{alpha.trip_id}")).status_code == 200


async def test_the_isolation_matrix_covers_every_route_with_a_resource_id(
    tenants: TenancyHarness,
) -> None:
    """A new by-id route must be added to an isolation matrix or justified here."""
    from tests.integration import (
        test_analytics_api,
        test_fleet_isolation,
        test_notifications_api,
        test_report_schedules,
    )

    platform_or_organization = re.compile(
        r"^/api/v1/(users|dlq|replay-jobs|retention|platform|organizations)\b"
    )

    def normalise(path: str) -> str:
        return re.sub(r"\{[^}]+\}|(?<=revisions/)1$", "{}", path.split("?")[0])

    covered = {
        (method, normalise(f"{API}{path}"))
        for method, path, _body in [
            *BY_ID,
            *test_fleet_isolation.BY_ID,
            *test_notifications_api.BY_ID,
            *test_analytics_api.BY_ID,
            *test_report_schedules.BY_ID,
        ]
    }
    # Live locations are covered by test_live_location_tenancy.py.
    covered.add(("GET", f"{API}/locations/{{}}"))
    declared = {
        (method.upper(), normalise(path))
        for path, operations in tenants.app.openapi()["paths"].items()
        for method in operations
        if "{" in path and not platform_or_organization.match(path)
    }
    assert declared - covered == set()


async def test_lists_and_counts_contain_only_the_callers_organization(
    fleets: tuple[Fleet, Fleet],
) -> None:
    for mine in fleets:
        for path, attribute in LISTS.items():
            page = (await mine.owner.get(path)).json()
            assert [item["id"] for item in page["items"]] == [getattr(mine, attribute)["id"]]
            assert page["total"] == 1, path
        alerts = (await mine.owner.get("/alerts")).json()
        assert [item["id"] for item in alerts["items"]] == [str(mine.alert_id)]
        assert alerts["total"] == 1


async def test_a_foreign_reference_in_a_request_body_is_rejected_as_missing(
    fleets: tuple[Fleet, Fleet],
) -> None:
    alpha, beta = fleets
    shipment = await created(await beta.owner.post("/shipments", shipment_body()))
    vehicle = await created(await beta.owner.post("/vehicles", vehicle_body()))
    driver = await created(await beta.owner.post("/drivers", driver_body()))
    own = {
        "vehicle_id": vehicle["id"],
        "driver_id": driver["id"],
        "shipment_id": shipment["id"],
    }
    foreign = {
        "vehicle_id": alpha.vehicle["id"],
        "driver_id": alpha.driver["id"],
        "shipment_id": alpha.shipment["id"],
    }
    for key, value in foreign.items():
        response = await beta.owner.post("/assignments", {**own, key: value})
        assert response.status_code == 404, f"{key}: {response.text}"
    assert (
        await beta.owner.post("/geofences", {**CIRCLE, "vehicle_id": alpha.vehicle["id"]})
    ).status_code == 404
    assert (
        await beta.owner.put(f"/shipments/{shipment['id']}/route", {"route_id": alpha.route["id"]})
    ).status_code == 404


async def test_business_keys_are_unique_per_organization_only(
    fleets: tuple[Fleet, Fleet],
) -> None:
    alpha, beta = fleets
    registration = alpha.vehicle["registration_number"]
    licence = alpha.driver["license_number"]
    reference = alpha.shipment["reference"]

    # Another tenant can use the same values, so a 409 can never reveal them.
    assert (
        await beta.owner.post("/vehicles", vehicle_body(registration_number=registration))
    ).status_code == 201
    assert (
        await beta.owner.post("/drivers", driver_body(license_number=licence))
    ).status_code == 201
    assert (
        await beta.owner.post("/shipments", shipment_body(reference=reference))
    ).status_code == 201
    # Within one organization they are still unique.
    assert (
        await alpha.owner.post("/vehicles", vehicle_body(registration_number=registration))
    ).status_code == 409
    assert (
        await alpha.owner.post("/drivers", driver_body(license_number=licence))
    ).status_code == 409


async def test_the_database_refuses_cross_tenant_references(
    tenants: TenancyHarness, fleets: tuple[Fleet, Fleet]
) -> None:
    """Defence in depth: even unscoped code cannot link two organizations' rows."""
    alpha, beta = fleets
    async with tenants.factory() as session:
        session.add(
            VehicleAssignment(
                organization_id=beta.organization_id,
                vehicle_id=UUID(alpha.vehicle["id"]),
                driver_id=UUID(beta.driver["id"]),
                shipment_id=UUID(beta.shipment["id"]),
            )
        )
        with pytest.raises(IntegrityError):
            await session.flush()


async def test_a_write_to_another_tenants_row_is_refused_before_it_reaches_the_database(
    tenants: TenancyHarness, fleets: tuple[Fleet, Fleet]
) -> None:
    alpha, beta = fleets
    async with tenants.factory() as session:
        vehicle = await session.get(Vehicle, UUID(alpha.vehicle["id"]))
        assert vehicle is not None
        with tenant_scope(beta.organization_id):
            vehicle.vehicle_type = "hijacked"
            with pytest.raises(TenantIsolationError):
                await session.flush()


async def test_switching_organizations_switches_the_data(tenants: TenancyHarness) -> None:
    """One user in two organizations sees each fleet only through its own context."""
    first, second = await tenants.organization("First"), await tenants.organization("Second")
    user = await tenants.user("both")
    await tenants.join(user, first, OrganizationRole.OWNER)
    await tenants.join(user, second, OrganizationRole.ANALYST)
    vehicle = await created(await user.at(first).post("/vehicles", vehicle_body()))

    ambiguous = await user.get("/vehicles")
    assert ambiguous.status_code == 400
    assert ambiguous.json()["error"]["code"] == "organization_required"

    path = f"/vehicles/{vehicle['id']}"
    assert (await user.at(first).get(path)).status_code == 200
    assert (await user.at(second).get(path)).status_code == 404
    # Permissions follow the organization too: owner in one, analyst in the other.
    assert (await user.at(second).post("/vehicles", vehicle_body())).status_code == 403


async def test_organization_header_is_verified_not_trusted(
    tenants: TenancyHarness, fleets: tuple[Fleet, Fleet]
) -> None:
    alpha, beta = fleets
    intruder = beta.owner.at(alpha.organization_id)
    refused = await intruder.get("/vehicles")
    nonexistent = await beta.owner.at(uuid4()).get("/vehicles")
    assert refused.status_code == nonexistent.status_code == 403
    assert refused.json()["error"]["message"] == nonexistent.json()["error"]["message"]
    malformed = await beta.owner.at(None).get(
        "/vehicles", headers={"X-Organization-ID": "not-a-uuid"}
    )
    assert malformed.status_code == 400
    # A single membership needs no header at all.
    assert (await beta.owner.at(None).get("/vehicles")).json()["total"] == 1


async def test_platform_operator_has_no_access_to_customer_data(
    tenants: TenancyHarness, fleets: tuple[Fleet, Fleet]
) -> None:
    alpha, _beta = fleets
    operator = await tenants.user("operator", Role.FLEET_ADMIN)
    assert (await operator.get(f"/vehicles/{alpha.vehicle['id']}")).status_code == 404
    assert (await operator.at(alpha.organization_id).get("/vehicles")).status_code == 403
    # The default organization stays usable without a membership, as before M6.
    assert (await operator.at(DEFAULT_ORGANIZATION_ID).get("/vehicles")).status_code == 200


async def test_service_token_is_confined_to_the_default_organization(
    tenants: TenancyHarness, fleets: tuple[Fleet, Fleet]
) -> None:
    alpha, _beta = fleets
    headers = {"X-Service-Token": SERVICE_TOKEN}
    listed = await tenants.client.get(f"{API}/vehicles", headers=headers)
    assert listed.status_code == 200
    assert alpha.vehicle["id"] not in listed.text
    hopping = await tenants.client.get(
        f"{API}/vehicles",
        headers={**headers, "X-Organization-ID": str(alpha.organization_id)},
    )
    assert hopping.status_code == 403


def _gps(vehicle_id: str, **values: Any) -> dict[str, Any]:
    return {
        "event_id": str(uuid4()),
        "vehicle_id": vehicle_id,
        "latitude": 52.52,
        "longitude": 13.405,
        "speed_kmph": 30.0,
        "recorded_at": datetime.now(UTC).isoformat(),
        **values,
    }


async def test_device_of_one_tenant_cannot_report_for_another(
    tenants: TenancyHarness, fleets: tuple[Fleet, Fleet]
) -> None:
    alpha, beta = fleets
    headers = {"X-Device-Token": alpha.credential["token"]}

    async def ingest(vehicle_id: str, **values: Any) -> int:
        response = await tenants.client.post(
            f"{API}/locations", headers=headers, json=_gps(vehicle_id, **values)
        )
        return int(response.status_code)

    assert await ingest(alpha.vehicle["id"]) == 202
    assert await ingest(beta.vehicle["id"]) == 403
    # A foreign shipment id must not be attached to this tenant's telemetry.
    assert await ingest(alpha.vehicle["id"], shipment_id=beta.shipment["id"]) in {400, 404}


async def test_devices_and_members_of_a_suspended_organization_are_locked_out(
    tenants: TenancyHarness, fleets: tuple[Fleet, Fleet]
) -> None:
    alpha, beta = fleets
    async with tenants.factory() as session:
        organization = await session.get(Organization, alpha.organization_id)
        assert organization is not None
        organization.status = OrganizationStatus.SUSPENDED
        await session.commit()

    device = await tenants.client.post(
        f"{API}/locations",
        headers={"X-Device-Token": alpha.credential["token"]},
        json=_gps(alpha.vehicle["id"]),
    )
    assert device.status_code == 401
    member = await alpha.owner.get("/vehicles")
    assert member.status_code == 403
    assert member.json()["error"]["code"] == "organization_inactive"
    assert (await beta.owner.get("/vehicles")).status_code == 200


async def test_geofence_worker_never_applies_a_tenants_geofence_to_another_fleet(
    tenants: TenancyHarness, fleets: tuple[Fleet, Fleet]
) -> None:
    """Both fleets have an identical organization-wide geofence around the point."""
    alpha, beta = fleets
    evaluator = GeofenceEvaluator(tenants.factory, cache_ttl_seconds=0)
    event = GpsEvent.model_validate(_gps(alpha.vehicle["id"], shipment_id=beta.shipment["id"]))
    result = await evaluator.evaluate(event)
    assert result.evaluated == 1

    async with tenants.factory() as session:
        alerts = list(
            await session.scalars(
                select(Alert).where(
                    Alert.type == AlertType.GEOFENCE_ENTER,
                    Alert.vehicle_id == UUID(alpha.vehicle["id"]),
                )
            )
        )
        for alert in alerts:
            assert alert.organization_id == alpha.organization_id
            assert str(alert.geofence_id) == alpha.geofence["id"]
            assert alert.shipment_id is None
    states = (await beta.owner.get(f"/geofences/{beta.geofence['id']}/vehicles")).json()
    assert states["total"] == 0


async def test_route_deviation_never_compares_a_vehicle_with_another_tenants_shipment(
    tenants: TenancyHarness, fleets: tuple[Fleet, Fleet]
) -> None:
    """The alert would otherwise show the shipment's origin and destination."""
    alpha, beta = fleets
    async with tenants.factory() as session:
        for fleet in fleets:
            shipment = await session.get(Shipment, UUID(fleet.shipment["id"]))
            assert shipment is not None
            shipment.origin = {"latitude": 10.0, "longitude": 10.0}
            shipment.destination = {"latitude": 11.0, "longitude": 11.0}
            shipment.status = ShipmentStatus.IN_TRANSIT
        await session.commit()
    evaluator = RouteDeviationEvaluator(
        tenants.factory, RouteDeviationConfig(min_consecutive_events=1), cache_ttl_seconds=0
    )

    async def outcome(shipment_id: str) -> DeviationOutcome:
        event = GpsEvent.model_validate(_gps(alpha.vehicle["id"], shipment_id=shipment_id))
        return (await evaluator.evaluate(event)).outcome

    assert await outcome(beta.shipment["id"]) is DeviationOutcome.SKIPPED
    async with tenants.factory() as session:
        foreign = await session.scalars(
            select(Alert).where(
                Alert.type == AlertType.ROUTE_DEVIATION,
                Alert.vehicle_id == UUID(alpha.vehicle["id"]),
            )
        )
        assert list(foreign) == []
    # The same observation does raise an alert for the fleet's own shipment.
    assert await outcome(alpha.shipment["id"]) is DeviationOutcome.ALERT


async def test_worker_alerts_belong_to_the_vehicles_organization(
    tenants: TenancyHarness, fleets: tuple[Fleet, Fleet]
) -> None:
    async with tenants.factory() as session:
        for fleet in fleets:
            alert = await session.get(Alert, fleet.alert_id)
            assert alert is not None
            assert alert.organization_id == fleet.organization_id
            shipment = await session.get(Shipment, UUID(fleet.shipment["id"]))
            assert shipment is not None
            assert shipment.organization_id == fleet.organization_id


async def test_shipment_search_does_not_reach_into_another_organization(
    fleets: tuple[Fleet, Fleet],
) -> None:
    alpha, beta = fleets
    reference = alpha.shipment["reference"]

    own = (await alpha.owner.get("/shipments", params={"q": reference})).json()
    foreign = (await beta.owner.get("/shipments", params={"q": reference})).json()

    assert [item["id"] for item in own["items"]] == [alpha.shipment["id"]]
    assert foreign["items"] == [] and foreign["total"] == 0
