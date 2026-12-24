"""The inbox and preferences API: only one's own, only while entitled."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

import pytest
import pytest_asyncio
from sqlalchemy.exc import IntegrityError

from app.models import NotificationDelivery, Organization, OrganizationMembership
from app.models.enums import (
    DelayStatus,
    MembershipStatus,
    NotificationChannel,
    OrganizationStatus,
)
from app.security.permissions import OrganizationRole, Role
from tests.integration.notification_support import Fleet, build_fleet
from tests.integration.tenancy_support import API, SERVICE_TOKEN, Actor, TenancyHarness

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

OWNER, MANAGER = OrganizationRole.OWNER, OrganizationRole.FLEET_MANAGER
DISPATCHER, ANALYST = OrganizationRole.DISPATCHER, OrganizationRole.ANALYST


@pytest_asyncio.fixture
async def fleet(tenants: TenancyHarness) -> Fleet:
    """Three notifications: a warning, a critical and an info one."""
    fleet = await build_fleet(tenants, (OWNER, MANAGER, DISPATCHER, ANALYST))
    await fleet.deviation(ago=300)
    await fleet.delay(DelayStatus.SEVERELY_DELAYED, ago=200)
    await fleet.delay(DelayStatus.ON_TIME, DelayStatus.SEVERELY_DELAYED, ago=100)
    await fleet.dispatch()
    return fleet


async def listed(actor: Actor, query: str = "") -> list[dict[str, Any]]:
    response = await actor.get(f"/notifications{query}")
    assert response.status_code == 200, response.text
    items: list[dict[str, Any]] = response.json()["items"]
    return items


async def test_read_unread_and_counts(fleet: Fleet) -> None:
    me = fleet[DISPATCHER]
    items = await listed(me)
    assert len(items) == 3 and all(item["read_at"] is None for item in items)
    count = (await me.get("/notifications/unread-count")).json()
    assert count == {"unread": 3, "by_severity": {"info": 1, "warning": 1, "critical": 1}}

    path = f"/notifications/{items[0]['id']}"
    first = (await me.post(f"{path}/read")).json()["read_at"]
    assert first is not None
    # Reading again keeps the first time; the detail view agrees.
    assert (await me.post(f"{path}/read")).json()["read_at"] == first
    assert (await me.get(path)).json()["read_at"] == first
    assert (await me.get("/notifications/unread-count")).json()["unread"] == 2
    assert len(await listed(me, "?read=true")) == 1
    assert len(await listed(me, "?read=false")) == 2
    assert (await me.post(f"{path}/unread")).json()["read_at"] is None
    assert (await me.get("/notifications/unread-count")).json()["unread"] == 3


async def test_mark_all_read_touches_only_my_own(fleet: Fleet) -> None:
    me, colleague = fleet[DISPATCHER], fleet[MANAGER]
    one = await me.post("/notifications/read-all", {"category": "vehicle"})
    assert one.json() == {"updated": 1}
    past = (datetime.now(UTC) - timedelta(days=1)).isoformat()
    assert (await me.post("/notifications/read-all", {"before": past})).json() == {"updated": 0}
    assert (await me.post("/notifications/read-all")).json() == {"updated": 2}
    assert (await me.post("/notifications/read-all")).json() == {"updated": 0}
    assert (await colleague.get("/notifications/unread-count")).json()["unread"] == 3


async def test_filters_and_pages(fleet: Fleet) -> None:
    me = fleet[DISPATCHER]
    assert [item["severity"] for item in await listed(me, "?severity=critical")] == ["critical"]
    assert [item["category"] for item in await listed(me, "?category=vehicle")] == ["vehicle"]
    assert len(await listed(me, "?category=shipment&read=false")) == 2
    pages = [(await me.get(f"/notifications?page_size=2&page={page}")).json() for page in (1, 2, 3)]
    assert [len(page["items"]) for page in pages] == [2, 1, 0]
    assert pages[0]["total"] == 3 and pages[0]["pages"] == 2
    seen = [item["id"] for page in pages for item in page["items"]]
    assert len(set(seen)) == 3

    now = datetime.now(UTC)
    around = {"from": (now - timedelta(hours=1)).isoformat(), "to": now.isoformat()}
    inside = await me.get("/notifications", params=around)
    assert inside.json()["total"] == 3
    older = await me.get("/notifications", params={"to": around["from"]})
    assert older.json()["total"] == 0


@pytest.mark.parametrize(
    "query",
    [
        "from=2026-01-01T00:00:00",
        "from=2026-02-01T00:00:00Z&to=2026-01-01T00:00:00Z",
        "severity=loud",
        "category=weather",
        "page_size=101",
        "page=0",
    ],
)
async def test_invalid_filters_are_rejected(fleet: Fleet, query: str) -> None:
    response = await fleet[DISPATCHER].get(f"/notifications?{query}")
    assert response.status_code == 422
    assert response.json()["error"]["code"] == "validation_error"


#: Routes with a resource id, for the matrix in ``test_tenant_isolation.py``.
#: Each is exercised with foreign ids by the two tests named here.
BY_ID = [
    # test_another_persons_notification_does_not_exist
    ("GET", "/notifications/{notification_id}", None),
    ("POST", "/notifications/{notification_id}/read", None),
    ("POST", "/notifications/{notification_id}/unread", None),
    # test_the_delivery_log_is_for_administrators_of_the_organization
    ("POST", "/notification-deliveries/{delivery_id}/retry", None),
]


async def test_another_persons_notification_does_not_exist(
    fleet: Fleet, tenants: TenancyHarness
) -> None:
    (theirs, *_) = await listed(fleet[MANAGER])
    outsider = (await build_fleet(tenants, (OWNER,)))[OWNER]
    # Not a colleague's, not even for the owner; not another organization's.
    for actor in (fleet[DISPATCHER], fleet[OWNER], outsider):
        for method, suffix in (("GET", ""), ("POST", "/read"), ("POST", "/unread")):
            response = await actor.request(method, f"/notifications/{theirs['id']}{suffix}")
            unknown = await actor.request(method, f"/notifications/{uuid4()}{suffix}")
            assert response.status_code == unknown.status_code == 404
            assert response.json()["error"]["message"] == unknown.json()["error"]["message"]
    assert await listed(outsider) == []
    # Selecting an organization one does not belong to is refused as anywhere.
    assert (await outsider.at(fleet.organization_id).get("/notifications")).status_code == 403


async def test_the_same_person_has_one_inbox_per_organization(
    fleet: Fleet, tenants: TenancyHarness
) -> None:
    other = await build_fleet(tenants, (OWNER,))
    me = fleet[DISPATCHER]
    await tenants.join(me, other.organization_id, DISPATCHER)
    there = me.at(other.organization_id)
    assert len(await listed(me)) == 3 and await listed(there) == []
    await there.put(
        "/notifications/preferences",
        {"preferences": [{"category": "shipment", "in_app": False, "email": False}]},
    )
    here = (await me.get("/notifications/preferences")).json()["preferences"]
    assert not any(item["customized"] for item in here)
    await there.post("/notifications/read-all")
    assert (await me.get("/notifications/unread-count")).json()["unread"] == 3


async def test_access_ends_with_the_membership(fleet: Fleet) -> None:
    me = fleet[DISPATCHER]
    await fleet.change(
        OrganizationMembership,
        OrganizationMembership.user_id == me.user_id,
        status=MembershipStatus.DEACTIVATED,
        deactivated_at=datetime.now(UTC),
    )
    assert (await me.get("/notifications")).status_code == 403
    await fleet.change(
        Organization,
        Organization.id == fleet.organization_id,
        status=OrganizationStatus.SUSPENDED,
    )
    refused = await fleet[MANAGER].get("/notifications")
    assert refused.status_code == 403
    assert refused.json()["error"]["code"] == "organization_inactive"


async def test_a_smaller_role_hides_what_it_may_no_longer_read(fleet: Fleet) -> None:
    me = fleet[MANAGER]
    await fleet.suspicious()
    await fleet.dispatch()
    assert len(await listed(me, "?category=security")) == 1
    await fleet.change(
        OrganizationMembership, OrganizationMembership.user_id == me.user_id, role=ANALYST
    )
    assert await listed(me, "?category=security") == []
    assert (await me.get("/notifications/unread-count")).json()["by_severity"]["critical"] == 1
    categories = {
        item["category"]
        for item in (await me.get("/notifications/preferences")).json()["preferences"]
    }
    assert "security" not in categories
    body = {"preferences": [{"category": "security", "email": True}]}
    assert (await me.put("/notifications/preferences", body)).status_code == 403


async def test_the_event_history_hides_what_a_role_may_not_read(
    fleet: Fleet, tenants: TenancyHarness
) -> None:
    """The older history endpoints show the same rows as the notifications.

    A dispatcher may read a vehicle's history but not its credentials, so the
    record of credential misuse (credential id, reasons) is not shown there.
    """
    await fleet.suspicious()
    path = f"/vehicles/{fleet.vehicle_id}/intelligence/events"
    seen: dict[OrganizationRole, set[str]] = {}
    for role in (MANAGER, DISPATCHER, ANALYST):
        response = await fleet[role].get(path)
        assert response.status_code == 200, response.text
        page = response.json()
        seen[role] = {item["event_type"] for item in page["items"]}
        assert page["total"] == len(page["items"])  # the count tells nothing either
        assert "vehicle.route_deviation" in seen[role]
    assert "device.suspicious_activity" in seen[MANAGER]
    for role in (DISPATCHER, ANALYST):
        assert "device.suspicious_activity" not in seen[role]
        hidden = await fleet[role].get(f"{path}?event_type=device.suspicious_activity")
        assert hidden.json()["total"] == 0


async def test_machines_have_no_inbox(tenants: TenancyHarness, fleet: Fleet) -> None:
    for headers in ({"X-Internal-Service-Token": SERVICE_TOKEN}, {}):
        for path in ("/notifications", "/notifications/preferences", "/notification-deliveries"):
            response = await tenants.client.get(f"{API}{path}", headers=headers)
            assert response.status_code in (401, 403)


async def test_defaults_follow_the_role_and_can_be_restored(fleet: Fleet) -> None:
    path = "/notifications/preferences"

    async def shipment(actor: Actor) -> dict[str, Any]:
        items = (await actor.get(path)).json()["preferences"]
        found: dict[str, Any] = next(item for item in items if item["category"] == "shipment")
        return found

    default = await shipment(fleet[DISPATCHER])
    assert default == {
        "category": "shipment",
        "in_app": True,
        "in_app_min_severity": "info",
        "email": True,
        "email_min_severity": "critical",
        "customized": False,
    }
    # The analyst may read shipments but is not responsible for them.
    assert (await shipment(fleet[ANALYST]))["in_app"] is False

    await fleet.prefer(ANALYST, "shipment", in_app=True, in_app_min_severity="warning")
    chosen = await shipment(fleet[ANALYST])
    assert (chosen["in_app"], chosen["customized"]) == (True, True)
    assert await shipment(fleet[DISPATCHER]) == default
    assert (await fleet[ANALYST].delete(path)).status_code == 200
    assert (await shipment(fleet[ANALYST]))["customized"] is False


@pytest.mark.parametrize(
    "body",
    [
        {"preferences": []},
        {"preferences": [{"category": "shipment", "email": True}] * 2},
        {"preferences": [{"category": "shipment", "email": True, "user_id": str(uuid4())}]},
        {"preferences": [{"category": "shipment"}]},
        {"user_id": str(uuid4()), "preferences": [{"category": "shipment", "email": True}]},
    ],
)
async def test_nobody_can_name_another_user_or_send_nonsense(
    fleet: Fleet, body: dict[str, Any]
) -> None:
    response = await fleet[DISPATCHER].put("/notifications/preferences", body)
    assert response.status_code == 422


async def test_the_delivery_log_is_for_administrators_of_the_organization(
    fleet: Fleet, tenants: TenancyHarness
) -> None:
    other = await build_fleet(tenants, (OWNER,))
    mine = (await fleet[OWNER].get("/notification-deliveries")).json()
    assert mine["total"] == 2
    assert (await other[OWNER].get("/notification-deliveries")).json()["total"] == 0
    delivery_id = mine["items"][0]["id"]
    foreign = await other[OWNER].post(f"/notification-deliveries/{delivery_id}/retry")
    assert foreign.status_code == 404
    for role in (MANAGER, DISPATCHER, ANALYST):
        assert (await fleet[role].get("/notification-deliveries")).status_code == 403


async def test_the_platform_operator_reads_no_customer_notifications(
    fleet: Fleet, tenants: TenancyHarness
) -> None:
    operator = await tenants.user("operator", Role.FLEET_ADMIN)
    (theirs, *_) = await listed(fleet[MANAGER])
    assert (await operator.get(f"/notifications/{theirs['id']}")).status_code == 404
    assert (await operator.at(fleet.organization_id).get("/notifications")).status_code == 403


async def test_the_database_refuses_a_delivery_of_another_organization(
    fleet: Fleet, tenants: TenancyHarness
) -> None:
    other = await build_fleet(tenants, (OWNER,))
    (notification, *_) = await fleet.notifications()
    async with tenants.factory() as session:
        session.add(
            NotificationDelivery(
                organization_id=other.organization_id,
                notification_id=notification.id,
                channel=NotificationChannel.EMAIL,
            )
        )
        with pytest.raises(IntegrityError, match="fk_notification_deliveries_org_notification"):
            await session.commit()
