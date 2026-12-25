"""Organization registration, membership, invitations, ownership and lifecycle."""

import asyncio
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

import pytest
from sqlalchemy import select, text, update

from app.models import OrganizationInvitation, OrganizationMembership, User
from app.models.enums import MembershipStatus
from app.security.permissions import (
    ORGANIZATION_ROLE_PERMISSIONS,
    OrganizationRole,
    Permission,
    Role,
)
from app.security.tenancy import DEFAULT_ORGANIZATION_ID
from tests.integration.tenancy_support import (
    API,
    PASSWORD,
    Actor,
    TenancyHarness,
    created,
    vehicle_body,
)

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

OWNER, ADMIN, MANAGER, DISPATCHER, ANALYST = (
    OrganizationRole.OWNER,
    OrganizationRole.ADMIN,
    OrganizationRole.FLEET_MANAGER,
    OrganizationRole.DISPATCHER,
    OrganizationRole.ANALYST,
)


def register_body(tenants: TenancyHarness, **organization: Any) -> dict[str, Any]:
    return {
        "organization": {"name": f"Acme {tenants.prefix}", "country": "DE", **organization},
        "email": f"{tenants.prefix}-founder-{uuid4().hex[:6]}@example.test",
        "password": PASSWORD,
    }


async def register(tenants: TenancyHarness, body: dict[str, Any]) -> Any:
    return await tenants.client.post(f"{API}/organizations/register", json=body)


async def invite(actor: Actor, organization_id: UUID, email: str, role: OrganizationRole) -> Any:
    return await actor.post(
        f"/organizations/{organization_id}/invitations", {"email": email, "role": role.value}
    )


# -- registration ---------------------------------------------------------------


async def test_registration_creates_organization_and_owner_who_can_work_at_once(
    tenants: TenancyHarness,
) -> None:
    body = register_body(tenants)
    result = await created(await register(tenants, body))
    organization = result["organization"]
    assert organization["status"] == "active"
    assert organization["country"] == "DE"
    assert organization["slug"].startswith("acme-")
    assert PASSWORD not in str(result)

    headers = {"Authorization": f"Bearer {result['tokens']['access_token']}"}
    vehicle = await tenants.client.post(f"{API}/vehicles", headers=headers, json=vehicle_body())
    assert vehicle.status_code == 201
    mine = (await tenants.client.get(f"{API}/organizations", headers=headers)).json()
    assert [(m["organization"]["id"], m["role"]) for m in mine] == [(organization["id"], "owner")]
    # The owner got no platform role: nothing outside this organization.
    assert (await tenants.client.get(f"{API}/users", headers=headers)).status_code == 403
    me = (await tenants.client.get(f"{API}/auth/me", headers=headers)).json()
    assert me["roles"] == []
    events = await tenants.audit_events(UUID(organization["id"]), "organization.register")
    assert len(events) == 1
    assert events[0].actor_user_id == UUID(me["id"])


async def test_registration_is_atomic_and_conflicts_are_reported(tenants: TenancyHarness) -> None:
    slug = f"{tenants.prefix}-taken"
    body = register_body(tenants, slug=slug)
    await created(await register(tenants, body))

    same_slug = register_body(tenants, slug=slug)
    assert (await register(tenants, same_slug)).status_code == 409
    async with tenants.factory() as session:
        assert await session.scalar(select(User).where(User.email == same_slug["email"])) is None
    same_email = {**register_body(tenants), "email": body["email"]}
    assert (await register(tenants, same_email)).status_code == 409
    # Without an explicit slug, equal names are fine: a unique slug is generated.
    assert (await register(tenants, register_body(tenants))).status_code == 201
    assert (await register(tenants, register_body(tenants))).status_code == 201


async def test_registration_validates_input(tenants: TenancyHarness) -> None:
    for organization in (
        {"name": "  "},
        {"country": "Germany"},
        {"slug": "Not A Slug"},
        {"slug": "default-"},
        {"contact_email": "nope"},
        {"status": "active"},
    ):
        response = await register(tenants, register_body(tenants, **organization))
        assert response.status_code == 422, organization
    short = {**register_body(tenants), "password": "short-one"}
    assert (await register(tenants, short)).status_code in {400, 422}


async def test_registration_is_off_unless_enabled(tenants: TenancyHarness) -> None:
    tenants.app.state.settings = tenants.settings.model_copy(
        update={"organization_self_registration_enabled": False}
    )
    assert (await register(tenants, register_body(tenants))).status_code == 403


async def test_registration_is_rate_limited_per_client(tenants: TenancyHarness) -> None:
    codes = [(await register(tenants, {"invalid": True})).status_code for _ in range(3)]
    assert codes == [422, 422, 422]
    statuses = []
    for _ in range(tenants.settings.organization_registration_rate_limit_per_hour + 1):
        response = await register(tenants, {**register_body(tenants), "password": "x" * 8})
        statuses.append(response.status_code)
    assert statuses[-1] == 429
    assert "retry-after" in response.headers


# -- profile and settings ---------------------------------------------------------


async def test_profile_and_settings_can_be_read_and_changed(tenants: TenancyHarness) -> None:
    organization_id = await tenants.organization()
    admin = await tenants.member(organization_id, ADMIN)
    analyst = await tenants.member(organization_id, ANALYST)
    base = f"/organizations/{organization_id}"

    updated = await admin.patch(base, {"name": f"Renamed {tenants.prefix}", "country": "FR"})
    assert updated.status_code == 200
    assert updated.json()["country"] == "FR"
    assert (await analyst.get(base)).json()["name"] == f"Renamed {tenants.prefix}"
    assert (await analyst.patch(base, {"name": "Nope"})).status_code == 403
    assert (await admin.patch(base, {"slug": "other"})).status_code == 422
    assert (await admin.patch(base, {})).status_code == 400

    defaults = (await analyst.get(f"{base}/settings")).json()
    assert defaults["timezone"] == "UTC"
    assert defaults["gps_stale_after_seconds"] == 300
    changed = await admin.patch(
        f"{base}/settings", {"timezone": "Europe/Berlin", "gps_stale_after_seconds": 120}
    )
    assert changed.json() == {
        **defaults,
        "timezone": "Europe/Berlin",
        "gps_stale_after_seconds": 120,
    }
    # A second partial change keeps the first one.
    await admin.patch(f"{base}/settings", {"distance_unit": "mi"})
    assert (await admin.get(f"{base}/settings")).json()["timezone"] == "Europe/Berlin"
    for invalid in (
        {"timezone": "../etc/passwd"},
        {"gps_stale_after_seconds": 0},
        {"device_offline_after_seconds": 30},
        {"unknown": 1},
    ):
        assert (await admin.patch(f"{base}/settings", invalid)).status_code == 422, invalid
    assert len(await tenants.audit_events(organization_id, "organization.settings_update")) == 2


async def test_organization_routes_reject_outsiders_like_a_missing_organization(
    tenants: TenancyHarness,
) -> None:
    organization_id = await tenants.organization()
    owner = await tenants.member(organization_id, OWNER)
    other = await tenants.organization("Other")
    outsider = await tenants.member(other, OWNER)
    membership = await tenants.membership_id(owner, organization_id)
    invitation = await created(
        await invite(owner, organization_id, f"{tenants.prefix}-x@example.test", ANALYST)
    )
    routes: list[tuple[str, str, Any]] = [
        ("GET", "", None),
        ("PATCH", "", {"name": "Stolen"}),
        ("GET", "/settings", None),
        ("PATCH", "/settings", {"distance_unit": "mi"}),
        ("POST", "/close", {"reason": "bye"}),
        ("POST", "/leave", None),
        ("POST", "/ownership-transfer", {"membership_id": str(membership)}),
        ("GET", "/members", None),
        ("GET", f"/members/{membership}", None),
        ("PATCH", f"/members/{membership}", {"role": "analyst"}),
        ("POST", f"/members/{membership}/deactivate", None),
        ("POST", f"/members/{membership}/activate", None),
        ("DELETE", f"/members/{membership}", None),
        ("GET", "/invitations", None),
        ("POST", "/invitations", {"email": "a@example.test", "role": "analyst"}),
        ("POST", f"/invitations/{invitation['id']}/revoke", None),
        ("POST", f"/invitations/{invitation['id']}/resend", None),
        ("GET", "/audit-events", None),
    ]
    declared = {
        path.removeprefix(f"{API}/organizations/{{organization_id}}")
        for path in tenants.app.openapi()["paths"]
        if path.startswith(f"{API}/organizations/{{organization_id}}")
    }
    assert len(declared) == len(
        {
            path.replace(str(membership), "{m}").replace(str(invitation["id"]), "{i}")
            for _method, path, _body in routes
        }
    ), "an organization route is missing from this test"

    for method, path, body in routes:
        foreign = await outsider.at(None).request(
            method, f"/organizations/{organization_id}{path}", json=body
        )
        missing = await outsider.at(None).request(
            method, f"/organizations/{uuid4()}{path}", json=body
        )
        assert foreign.status_code == missing.status_code == 404, (method, path, foreign.text)
        assert foreign.json()["error"]["message"] == missing.json()["error"]["message"]
        # Own organization in the path, foreign member/invitation id: also 404.
        if path.count("/") >= 2:
            crossed = await outsider.request(method, f"/organizations/{other}{path}", json=body)
            assert crossed.status_code == 404, (method, path)
    # Path and header must agree.
    mismatch = await outsider.at(organization_id).get(f"/organizations/{other}")
    assert mismatch.status_code == 400


# -- roles and members ---------------------------------------------------------


async def test_members_can_be_listed_filtered_and_paged(tenants: TenancyHarness) -> None:
    organization_id = await tenants.organization()
    manager = await tenants.member(organization_id, MANAGER)
    await tenants.member(organization_id, OWNER)
    analyst = await tenants.member(organization_id, ANALYST)
    gone = await tenants.user("gone")
    async with tenants.factory() as session:
        session.add(
            OrganizationMembership(
                organization_id=organization_id,
                user_id=gone.user_id,
                role=ANALYST,
                status=MembershipStatus.DEACTIVATED,
                deactivated_at=datetime.now(UTC),
            )
        )
        await session.commit()
    path = f"/organizations/{organization_id}/members"

    everyone = (await manager.get(f"{path}?page_size=3")).json()
    assert (everyone["total"], everyone["pages"], len(everyone["items"])) == (4, 2, 3)
    active_analysts = (await manager.get(f"{path}?role=analyst&status=active")).json()
    assert [item["email"] for item in active_analysts["items"]] == [analyst.email]
    assert "password" not in str(everyone)
    found = (await manager.get(f"{path}?q={analyst.email[:20]}")).json()
    assert analyst.email in {item["email"] for item in found["items"]}
    # Wildcards are literal text, not patterns.
    assert (await manager.get(f"{path}?q=%25%25")).json()["total"] == 0
    assert (await analyst.get(path)).status_code == 403


async def test_role_management_follows_the_hierarchy(tenants: TenancyHarness) -> None:
    organization_id = await tenants.organization()
    owner = await tenants.member(organization_id, OWNER)
    admin = await tenants.member(organization_id, ADMIN)
    other_admin = await tenants.member(organization_id, ADMIN)
    manager = await tenants.member(organization_id, MANAGER)
    analyst = await tenants.member(organization_id, ANALYST)

    async def change(actor: Actor, target: Actor, role: OrganizationRole) -> int:
        membership = await tenants.membership_id(target, organization_id)
        response = await actor.patch(
            f"/organizations/{organization_id}/members/{membership}", {"role": role.value}
        )
        return int(response.status_code)

    assert await change(admin, analyst, DISPATCHER) == 200
    # No escalation: not to admin or owner, not for others and not for oneself.
    assert await change(admin, analyst, ADMIN) == 403
    assert await change(admin, admin, OWNER) == 403
    assert await change(admin, other_admin, ANALYST) == 403
    assert await change(admin, owner, ANALYST) == 403
    assert await change(manager, analyst, ANALYST) == 403
    assert await change(owner, manager, ADMIN) == 200
    # A changed role applies to the very next request of an existing token.
    assert (
        await manager.patch(f"/organizations/{organization_id}", {"country": "PL"})
    ).status_code == 200


async def test_the_last_active_owner_cannot_be_lost(tenants: TenancyHarness) -> None:
    organization_id = await tenants.organization()
    owner = await tenants.member(organization_id, OWNER)
    membership = await tenants.membership_id(owner, organization_id)
    base = f"/organizations/{organization_id}"
    member = f"{base}/members/{membership}"

    assert (await owner.patch(member, {"role": "admin"})).status_code == 409
    assert (await owner.post(f"{member}/deactivate")).status_code == 409
    assert (await owner.delete(member)).status_code == 409
    assert (await owner.post(f"{base}/leave")).status_code == 409

    # An owner whose account is disabled does not count as a remaining owner.
    disabled = await tenants.user("disabled", is_active=False)
    await tenants.join(disabled, organization_id, OWNER)
    assert (await owner.post(f"{base}/leave")).status_code == 409
    second = await tenants.member(organization_id, OWNER)
    assert (await owner.post(f"{base}/leave")).status_code == 204
    assert (await owner.get("/vehicles")).status_code == 403
    assert (await second.get("/vehicles")).status_code == 200


async def test_two_owners_demoting_each_other_concurrently_leave_one(
    tenants: TenancyHarness,
) -> None:
    for _ in range(5):
        organization_id = await tenants.organization()
        first = await tenants.member(organization_id, OWNER)
        second = await tenants.member(organization_id, OWNER)
        paths = [
            f"/organizations/{organization_id}/members/"
            f"{await tenants.membership_id(target, organization_id)}"
            for target in (second, first)
        ]
        results = await asyncio.gather(
            first.patch(paths[0], {"role": "analyst"}),
            second.patch(paths[1], {"role": "analyst"}),
        )
        codes = sorted(response.status_code for response in results)
        # The loser is judged by its role *after* the winner's change.
        assert codes[0] == 200 and codes[1] in {403, 409}, [r.text for r in results]
        async with tenants.factory() as session:
            owners = list(
                await session.scalars(
                    select(OrganizationMembership).where(
                        OrganizationMembership.organization_id == organization_id,
                        OrganizationMembership.role == OWNER,
                    )
                )
            )
        assert len(owners) == 1


async def test_deactivation_blocks_access_at_once_and_is_reversible(
    tenants: TenancyHarness,
) -> None:
    organization_id = await tenants.organization()
    other = await tenants.organization("Other")
    owner = await tenants.member(organization_id, OWNER)
    admin = await tenants.member(organization_id, ADMIN)
    await tenants.join(admin, other, ANALYST)
    pending = await created(
        await invite(admin, organization_id, f"{tenants.prefix}-p@example.test", ANALYST)
    )
    member = (
        f"/organizations/{organization_id}/members/"
        f"{await tenants.membership_id(admin, organization_id)}"
    )

    assert (await owner.post(f"{member}/deactivate")).json()["status"] == "deactivated"
    assert (await owner.post(f"{member}/deactivate")).status_code == 409
    assert (await admin.get("/vehicles")).status_code == 403
    # Only this membership ended; the account and other memberships still work.
    assert (await admin.at(other).get("/vehicles")).status_code == 200
    # An invitation sent by someone who lost the right to invite is void.
    preview = await tenants.client.post(
        f"{API}/invitations/preview", json={"token": pending["token"]}
    )
    assert preview.status_code == 404

    assert (await owner.post(f"{member}/activate")).json()["status"] == "active"
    assert (await admin.get("/vehicles")).status_code == 200
    assert (await owner.delete(member)).status_code == 204
    assert (await admin.get("/vehicles")).status_code == 403
    assert len(await tenants.audit_events(organization_id, "member.remove")) == 1


async def test_ownership_transfer(tenants: TenancyHarness) -> None:
    organization_id = await tenants.organization()
    owner = await tenants.member(organization_id, OWNER)
    admin = await tenants.member(organization_id, ADMIN)
    path = f"/organizations/{organization_id}/ownership-transfer"
    body = {"membership_id": str(await tenants.membership_id(admin, organization_id))}

    assert (await admin.post(path, body)).status_code == 403
    own = {"membership_id": str(await tenants.membership_id(owner, organization_id))}
    assert (await owner.post(path, own)).status_code == 409
    assert (await owner.post(path, body)).status_code == 200
    close = f"/organizations/{organization_id}/close"
    assert (await owner.post(close, {})).status_code == 403  # now an admin
    assert (await admin.post(close, {})).status_code == 200
    assert len(await tenants.audit_events(organization_id, "organization.ownership_transfer")) == 1


# -- invitations ---------------------------------------------------------------


async def test_invitation_onboards_a_new_user(tenants: TenancyHarness) -> None:
    organization_id = await tenants.organization()
    admin = await tenants.member(organization_id, ADMIN)
    email = f"{tenants.prefix}-new@example.test"
    invitation = await created(await invite(admin, organization_id, email.upper(), DISPATCHER))
    token = invitation["token"]
    assert invitation["email"] == email
    assert token.startswith("fpi_")

    listed = await admin.get(f"/organizations/{organization_id}/invitations")
    assert token not in listed.text and "token" not in listed.json()["items"][0]
    async with tenants.factory() as session:
        stored = await session.get(OrganizationInvitation, UUID(invitation["id"]))
        assert stored is not None and token not in stored.token_hash
        dump = await session.scalar(
            text("SELECT string_agg(details::text, '') FROM audit_events WHERE organization_id=:o"),
            {"o": organization_id},
        )
        assert token not in str(dump)

    preview = await tenants.client.post(f"{API}/invitations/preview", json={"token": token})
    assert preview.json()["role"] == "dispatcher"
    assert preview.json()["account_exists"] is False

    joined = await tenants.client.post(
        f"{API}/invitations/register", json={"token": token, "password": PASSWORD}
    )
    result = await created(joined)
    headers = {"Authorization": f"Bearer {result['tokens']['access_token']}"}
    assert (await tenants.client.get(f"{API}/vehicles", headers=headers)).status_code == 200
    assert (
        await tenants.client.post(f"{API}/vehicles", headers=headers, json=vehicle_body())
    ).status_code == 403
    # Single use.
    again = await tenants.client.post(
        f"{API}/invitations/register", json={"token": token, "password": PASSWORD}
    )
    assert again.status_code == 404


async def test_existing_account_accepts_only_its_own_invitation(tenants: TenancyHarness) -> None:
    organization_id = await tenants.organization()
    owner = await tenants.member(organization_id, OWNER)
    invited, thief = await tenants.user("invited"), await tenants.user("thief")
    token = (await created(await invite(owner, organization_id, invited.email, ADMIN)))["token"]

    # An existing account cannot be taken over by "registering" with the token.
    takeover = await tenants.client.post(
        f"{API}/invitations/register", json={"token": token, "password": "another-password-123"}
    )
    assert takeover.status_code == 409
    assert (await thief.post("/invitations/accept", {"token": token})).status_code == 403
    anonymous = await tenants.client.post(f"{API}/invitations/accept", json={"token": token})
    assert anonymous.status_code == 401
    accepted = await invited.post("/invitations/accept", {"token": token})
    assert accepted.status_code == 200
    assert accepted.json()["role"] == "admin"
    assert (await invited.get("/vehicles")).status_code == 200
    # Already a member: inviting again is a conflict.
    assert (await invite(owner, organization_id, invited.email, ANALYST)).status_code == 409


async def test_invitation_rules(tenants: TenancyHarness) -> None:
    organization_id = await tenants.organization()
    owner = await tenants.member(organization_id, OWNER)
    admin = await tenants.member(organization_id, ADMIN)
    manager = await tenants.member(organization_id, MANAGER)
    email = f"{tenants.prefix}-rules@example.test"
    base = f"/organizations/{organization_id}/invitations"

    assert (await invite(admin, organization_id, email, ADMIN)).status_code == 403
    assert (await invite(admin, organization_id, email, OWNER)).status_code == 403
    assert (await invite(manager, organization_id, email, ANALYST)).status_code == 403
    first = await created(await invite(admin, organization_id, email, ANALYST))
    assert (await invite(owner, organization_id, email, ANALYST)).status_code == 409

    resent = await admin.post(f"{base}/{first['id']}/resend")
    assert resent.status_code == 200
    second = resent.json()["token"]
    preview = f"{API}/invitations/preview"
    assert (await tenants.client.post(preview, json={"token": first["token"]})).status_code == 404
    assert (await tenants.client.post(preview, json={"token": second})).status_code == 200

    async with tenants.factory() as session:
        await session.execute(
            update(OrganizationInvitation)
            .where(OrganizationInvitation.id == UUID(first["id"]))
            .values(
                created_at=datetime.now(UTC) - timedelta(days=9),
                expires_at=datetime.now(UTC) - timedelta(days=1),
            )
        )
        await session.commit()
    assert (await tenants.client.post(preview, json={"token": second})).status_code == 404
    assert (await admin.get(f"{base}?status=expired")).json()["total"] == 1
    assert (await admin.get(f"{base}?status=pending")).json()["total"] == 0
    # An expired invitation does not block a new one.
    third = await created(await invite(admin, organization_id, email, ANALYST))
    assert (await admin.post(f"{base}/{third['id']}/revoke")).json()["status"] == "revoked"
    assert (await admin.post(f"{base}/{third['id']}/revoke")).status_code == 409
    assert (await admin.post(f"{base}/{third['id']}/resend")).status_code == 409
    for bad in ("fpi_" + "x" * 43, "garbage", ""):
        assert (await tenants.client.post(preview, json={"token": bad})).status_code in {404, 422}


async def test_invitation_token_guessing_is_rate_limited(tenants: TenancyHarness) -> None:
    statuses = []
    for _ in range(tenants.settings.invitation_failure_limit_attempts + 1):
        response = await tenants.client.post(
            f"{API}/invitations/preview", json={"token": "fpi_" + uuid4().hex + "x" * 11}
        )
        statuses.append(response.status_code)
    assert statuses[0] == 404
    assert statuses[-1] == 429


async def test_concurrent_acceptance_creates_one_membership(tenants: TenancyHarness) -> None:
    organization_id = await tenants.organization()
    owner = await tenants.member(organization_id, OWNER)
    email = f"{tenants.prefix}-race@example.test"
    token = (await created(await invite(owner, organization_id, email, ANALYST)))["token"]
    results = await asyncio.gather(
        *(
            tenants.client.post(
                f"{API}/invitations/register", json={"token": token, "password": PASSWORD}
            )
            for _ in range(4)
        )
    )
    codes = sorted(response.status_code for response in results)
    assert codes[0] == 201
    assert all(code in {404, 409} for code in codes[1:]), codes


async def test_invitation_creation_is_idempotent_but_never_repeats_the_token(
    tenants: TenancyHarness,
) -> None:
    organization_id = await tenants.organization()
    owner = await tenants.member(organization_id, OWNER)
    path = f"/organizations/{organization_id}/invitations"
    body = {"email": f"{tenants.prefix}-idem@example.test", "role": "analyst"}
    headers = {"Idempotency-Key": uuid4().hex}
    first = await created(await owner.post(path, body, headers=headers))
    replay = await owner.post(path, body, headers=headers)
    assert replay.status_code == 409
    assert replay.json()["error"]["code"] == "idempotency_replay_unavailable"
    assert first["token"] not in replay.text
    reused = await owner.post(path, {**body, "role": "admin"}, headers=headers)
    assert reused.status_code == 422


# -- lifecycle and platform administration ------------------------------------------


async def test_platform_operator_creates_and_manages_organizations(
    tenants: TenancyHarness,
) -> None:
    operator = await tenants.user("operator", Role.FLEET_ADMIN)
    viewer = await tenants.user("viewer", Role.VIEWER)
    owner_email = f"{tenants.prefix}-boss@example.test"
    body = {"name": f"Managed {tenants.prefix}", "owner_email": owner_email}
    assert (await viewer.post("/platform/organizations", body)).status_code == 403
    result = await created(await operator.post("/platform/organizations", body))
    organization_id = UUID(result["organization"]["id"])

    # A lost owner invitation can be replaced; the old token stops working.
    reissued = await operator.post(
        f"/platform/organizations/{organization_id}/owner-invitation", {"email": owner_email}
    )
    assert reissued.status_code == 201
    stale = {"token": result["owner_invitation"]["token"], "password": PASSWORD}
    assert (await tenants.client.post(f"{API}/invitations/register", json=stale)).status_code == 404
    joined = await created(
        await tenants.client.post(
            f"{API}/invitations/register",
            json={"token": reissued.json()["token"], "password": PASSWORD},
        )
    )
    headers = {"Authorization": f"Bearer {joined['tokens']['access_token']}"}
    assert (await tenants.client.get(f"{API}/vehicles", headers=headers)).status_code == 200

    path = f"/platform/organizations/{organization_id}"
    listed = await operator.get(f"/platform/organizations?status=active&q={tenants.prefix}")
    assert listed.json()["total"] == 1
    suspended = await operator.post(f"{path}/suspend", {"reason": "Unpaid invoices"})
    assert suspended.json()["status"] == "suspended"
    blocked = await tenants.client.get(f"{API}/vehicles", headers=headers)
    assert blocked.status_code == 403
    assert blocked.json()["error"]["code"] == "organization_inactive"
    # The member can still see which organization it is and that it is suspended.
    mine = (await tenants.client.get(f"{API}/organizations", headers=headers)).json()
    assert mine[0]["organization"]["status"] == "suspended"
    assert (await operator.post(f"{path}/suspend", {"reason": "again"})).status_code == 409
    assert (await operator.post(f"{path}/reactivate")).json()["status"] == "active"
    assert (await tenants.client.get(f"{API}/vehicles", headers=headers)).status_code == 200
    assert (await operator.get(path)).json()["member_count"] == 1
    assert (await operator.get(f"/platform/organizations/{uuid4()}")).status_code == 404


async def test_default_organization_cannot_be_suspended_or_closed(
    tenants: TenancyHarness,
) -> None:
    operator = await tenants.user("operator", Role.FLEET_ADMIN)
    default = DEFAULT_ORGANIZATION_ID
    suspend = await operator.post(f"/platform/organizations/{default}/suspend", {"reason": "x"})
    assert suspend.status_code == 409
    assert (await operator.post(f"/organizations/{default}/close", {})).status_code == 409


async def test_closing_an_organization_ends_access_and_voids_invitations(
    tenants: TenancyHarness,
) -> None:
    organization_id = await tenants.organization()
    owner = await tenants.member(organization_id, OWNER)
    admin = await tenants.member(organization_id, ADMIN)
    email = f"{tenants.prefix}-late@example.test"
    token = (await created(await invite(owner, organization_id, email, ANALYST)))["token"]
    path = f"/organizations/{organization_id}/close"
    assert (await admin.post(path, {})).status_code == 403
    assert (await owner.post(path, {"reason": "Merged"})).json()["status"] == "closed"
    assert (await owner.get("/vehicles")).status_code == 403
    late = await tenants.client.post(
        f"{API}/invitations/register", json={"token": token, "password": PASSWORD}
    )
    assert late.status_code == 404


# -- permissions and audit -------------------------------------------------------------


async def test_role_matrix_endpoint_matches_what_is_enforced(tenants: TenancyHarness) -> None:
    organization_id = await tenants.organization()
    analyst = await tenants.member(organization_id, ANALYST)
    matrix = {
        item["role"]: set(item["permissions"]) for item in (await analyst.get("/roles")).json()
    }
    assert matrix == {
        role.value: {permission.value for permission in permissions}
        for role, permissions in ORGANIZATION_ROLE_PERMISSIONS.items()
    }


#: One representative request per organization permission, valid for no real row
#: (404/409/422 all prove that authorization passed).
PROBES: dict[Permission, tuple[str, str, Any]] = {
    Permission.VEHICLE_READ: ("GET", "/vehicles", None),
    Permission.VEHICLE_WRITE: ("PATCH", "/vehicles/{id}", {"vehicle_type": "van"}),
    Permission.DRIVER_READ: ("GET", "/drivers", None),
    Permission.DRIVER_WRITE: ("PATCH", "/drivers/{id}", {"full_name": "X"}),
    Permission.SHIPMENT_READ: ("GET", "/shipments", None),
    Permission.SHIPMENT_WRITE: ("PATCH", "/shipments/{id}", {"reference": "X"}),
    Permission.ASSIGNMENT_READ: ("GET", "/assignments", None),
    Permission.ASSIGNMENT_WRITE: ("POST", "/assignments/{id}/end", {}),
    Permission.GEOFENCE_READ: ("GET", "/geofences", None),
    Permission.GEOFENCE_WRITE: ("DELETE", "/geofences/{id}", None),
    Permission.ROUTE_READ: ("GET", "/routes", None),
    Permission.ROUTE_WRITE: ("PATCH", "/routes/{id}", {"name": "X"}),
    Permission.ALERT_READ: ("GET", "/alerts", None),
    Permission.ALERT_ACKNOWLEDGE: ("POST", "/alerts/{id}/acknowledge", {}),
    Permission.ALERT_RESOLVE: ("POST", "/alerts/{id}/resolve", {}),
    Permission.DEVICE_CREDENTIAL_READ: ("GET", "/device-credentials/{id}", None),
    Permission.DEVICE_CREDENTIAL_MANAGE: ("POST", "/device-credentials/{id}/rotate", {}),
    Permission.DEVICE_READ: ("GET", "/devices", None),
    Permission.DEVICE_WRITE: ("POST", "/devices/{id}/unbind", None),
    Permission.DRIVER_AVAILABILITY_WRITE: (
        "PATCH",
        "/drivers/{id}/availability",
        {"availability": "off_duty"},
    ),
    Permission.ORGANIZATION_READ: ("GET", "/organizations/{org}", None),
    Permission.ORGANIZATION_UPDATE: ("PATCH", "/organizations/{org}", {"country": "DE"}),
    Permission.MEMBER_READ: ("GET", "/organizations/{org}/members", None),
    Permission.MEMBER_MANAGE: ("DELETE", "/organizations/{org}/members/{id}", None),
    Permission.AUDIT_READ: ("GET", "/audit-events", None),
    Permission.ORGANIZATION_OWN: (
        "POST",
        "/organizations/{org}/ownership-transfer",
        {"membership_id": "{id}"},
    ),
    Permission.ANALYTICS_READ: ("GET", "/analytics/fleet", None),
    Permission.REPORT_MANAGE: ("PATCH", "/analytics/report-schedules/{id}", {"name": "X"}),
    Permission.USER_READ: ("GET", "/users", None),
    Permission.USER_MANAGE: ("PATCH", "/users/{id}", {"is_active": False}),
    Permission.DLQ_READ: ("GET", "/dlq/messages", None),
    Permission.REPLAY_READ: ("GET", "/replay-jobs", None),
    Permission.RETENTION_READ: ("GET", "/retention/runs", None),
    Permission.PLATFORM_ORGANIZATIONS: ("GET", "/platform/organizations", None),
}


async def test_permission_matrix_is_enforced_over_http(tenants: TenancyHarness) -> None:
    organization_id = await tenants.organization()
    for role, permissions in ORGANIZATION_ROLE_PERMISSIONS.items():
        actor = await tenants.member(organization_id, role)
        for permission, (method, path, body) in PROBES.items():
            values = {"id": str(uuid4()), "org": str(organization_id)}
            payload = (
                {k: v.format(**values) if isinstance(v, str) else v for k, v in body.items()}
                if body is not None
                else None
            )
            response = await actor.request(method, path.format(**values), json=payload)
            allowed = permission in permissions
            assert (response.status_code != 403) is allowed, (role, permission, response.text)
            if allowed:
                assert response.status_code in {200, 404}, (role, permission, response.text)


async def test_audit_history_is_scoped_filterable_and_free_of_secrets(
    tenants: TenancyHarness,
) -> None:
    organization_id = await tenants.organization()
    other = await tenants.organization("Other")
    admin = await tenants.member(organization_id, ADMIN)
    stranger = await tenants.member(other, ADMIN)
    vehicle = await created(await admin.post("/vehicles", vehicle_body()))
    await created(await stranger.post("/vehicles", vehicle_body()))
    await admin.get("/users")  # denied, and recorded in the caller's organization

    path = f"/organizations/{organization_id}/audit-events"
    everything = (await admin.get(path)).json()
    assert {item["action"] for item in everything["items"]} == {"vehicle.create", "authz.denied"}
    assert (await admin.get("/audit-events")).json()["total"] == everything["total"]
    one = (await admin.get(f"{path}?action=vehicle.create")).json()
    assert [item["resource_id"] for item in one["items"]] == [vehicle["id"]]
    for query, total in (
        (f"resource_type=vehicle&resource_id={vehicle['id']}", 1),
        (f"actor_user_id={admin.user_id}", 2),
        (f"actor_user_id={stranger.user_id}", 0),
        ("outcome=denied", 1),
        ("from=2999-01-01T00:00:00Z", 0),
    ):
        assert (await admin.get(f"{path}?{query}")).json()["total"] == total, query
    assert (await admin.get(f"{path}?from=2026-01-01T00:00:00")).status_code == 422
