"""The browser session: refresh token in an HttpOnly cookie, never in a body."""

from http.cookies import SimpleCookie
from typing import Any
from uuid import uuid4

import httpx2 as httpx
import pytest
from sqlalchemy import select

from app.models import AuditEvent, RefreshToken
from app.models.enums import OrganizationStatus
from app.security.permissions import (
    ORGANIZATION_ROLE_PERMISSIONS,
    ROLE_PERMISSIONS,
    OrganizationRole,
    Role,
)
from app.security.tenancy import DEFAULT_ORGANIZATION_ID
from app.security.tokens import hash_refresh_token
from app.services.audit import AuditAction
from tests.integration.tenancy_support import API, PASSWORD, Actor, TenancyHarness

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

COOKIE = "fleetpulse_session"
PATH = f"{API}/auth/session"
BROWSER = {"X-FleetPulse-Client": "web"}


async def sign_in(
    tenants: TenancyHarness, actor: Actor, password: str = PASSWORD, **kwargs: Any
) -> httpx.Response:
    # Cookies are passed explicitly in this module: the client's jar would
    # (correctly) not send a Secure cookie to http://testserver.
    return await tenants.client.post(
        PATH, json={"email": actor.email, "password": password}, headers=BROWSER, **kwargs
    )


def cookie_of(response: httpx.Response) -> str:
    return SimpleCookie(response.headers["set-cookie"])[COOKIE].value


async def refresh(tenants: TenancyHarness, token: str) -> httpx.Response:
    return await tenants.client.post(
        f"{PATH}/refresh", headers={**BROWSER, "Cookie": f"{COOKIE}={token}"}
    )


async def test_sign_in_returns_only_the_access_token(tenants: TenancyHarness) -> None:
    actor = await tenants.user("web")

    response = await sign_in(tenants, actor)

    assert response.status_code == 200, response.text
    assert set(response.json()) == {"access_token", "token_type", "expires_in"}
    assert cookie_of(response) not in response.text
    assert response.headers["cache-control"] == "no-store"


async def test_the_cookie_is_unreadable_to_scripts_and_scoped_to_the_session_endpoints(
    tenants: TenancyHarness,
) -> None:
    response = await sign_in(tenants, await tenants.user("web"))

    morsel = SimpleCookie(response.headers["set-cookie"])[COOKIE]
    assert morsel["httponly"] is True
    assert morsel["secure"] is True
    assert morsel["samesite"].lower() == "strict"
    assert morsel["path"] == PATH
    assert morsel["domain"] == ""
    assert int(morsel["max-age"]) == tenants.settings.auth_refresh_token_ttl_seconds


async def test_refresh_rotates_the_cookie_and_the_old_one_stops_working(
    tenants: TenancyHarness,
) -> None:
    first = cookie_of(await sign_in(tenants, await tenants.user("web")))

    rotated = await refresh(tenants, first)

    assert rotated.status_code == 200, rotated.text
    second = cookie_of(rotated)
    assert second != first
    me = await tenants.client.get(
        f"{API}/auth/me", headers={"Authorization": f"Bearer {rotated.json()['access_token']}"}
    )
    assert me.status_code == 200

    # Replay protection is the same as for the token endpoints: it ends every session.
    replay = await refresh(tenants, first)
    assert replay.status_code == 401
    assert (await refresh(tenants, second)).status_code == 401


async def test_a_refused_refresh_clears_the_cookie(tenants: TenancyHarness) -> None:
    response = await refresh(tenants, "x" * 43)

    assert response.status_code == 401
    morsel = SimpleCookie(response.headers["set-cookie"])[COOKIE]
    assert morsel.value == ""
    assert morsel["max-age"] == "0"
    assert morsel["path"] == PATH


async def test_refresh_without_a_cookie_is_unauthenticated(tenants: TenancyHarness) -> None:
    response = await tenants.client.post(f"{PATH}/refresh", headers=BROWSER)

    assert response.status_code == 401
    assert response.json()["error"]["code"] == "unauthorized"


@pytest.mark.parametrize(("method", "path"), [("POST", ""), ("POST", "/refresh"), ("DELETE", "")])
async def test_requests_another_site_could_forge_are_refused(
    tenants: TenancyHarness, method: str, path: str
) -> None:
    actor = await tenants.user("web")
    token = cookie_of(await sign_in(tenants, actor))

    forged = await tenants.client.request(
        method,
        f"{PATH}{path}",
        headers={"Cookie": f"{COOKIE}={token}"},
        json={"email": actor.email, "password": PASSWORD} if path == "" else None,
    )

    assert forged.status_code == 403
    assert "set-cookie" not in forged.headers
    # The session was not touched.
    assert (await refresh(tenants, token)).status_code == 200


async def test_sign_out_ends_the_session_even_without_an_access_token(
    tenants: TenancyHarness,
) -> None:
    actor = await tenants.user("web")
    signed_in = await sign_in(tenants, actor)
    token = cookie_of(signed_in)

    response = await tenants.client.request(
        "DELETE", PATH, headers={**BROWSER, "Cookie": f"{COOKIE}={token}"}
    )

    assert response.status_code == 204
    assert SimpleCookie(response.headers["set-cookie"])[COOKIE]["max-age"] == "0"
    assert (await refresh(tenants, token)).status_code == 401
    me = await tenants.client.get(
        f"{API}/auth/me", headers={"Authorization": f"Bearer {signed_in.json()['access_token']}"}
    )
    assert me.status_code == 401
    async with tenants.factory() as session:
        row = await session.scalar(
            select(RefreshToken).where(RefreshToken.token_hash == hash_refresh_token(token))
        )
        assert row is not None and row.revoked_at is not None
        logout = await session.scalar(
            select(AuditEvent).where(
                AuditEvent.action == AuditAction.LOGOUT, AuditEvent.actor_user_id == actor.user_id
            )
        )
        assert logout is not None


async def test_sign_out_is_idempotent(tenants: TenancyHarness) -> None:
    for headers in (BROWSER, {**BROWSER, "Cookie": f"{COOKIE}={'x' * 43}"}):
        response = await tenants.client.request("DELETE", PATH, headers=headers)
        assert response.status_code == 204


async def test_an_already_rotated_cookie_cannot_sign_the_user_out(
    tenants: TenancyHarness,
) -> None:
    first = cookie_of(await sign_in(tenants, await tenants.user("web")))
    second = cookie_of(await refresh(tenants, first))

    await tenants.client.request("DELETE", PATH, headers={**BROWSER, "Cookie": f"{COOKIE}={first}"})

    assert (await refresh(tenants, second)).status_code == 200


async def test_wrong_password_sets_no_cookie(tenants: TenancyHarness) -> None:
    actor = await tenants.user("web")
    inactive = await tenants.user("gone", is_active=False)

    wrong = await sign_in(tenants, actor, "not-the-password")
    gone = await sign_in(tenants, inactive)

    assert wrong.status_code == gone.status_code == 401
    assert wrong.json() == gone.json()
    assert "set-cookie" not in wrong.headers


async def test_the_token_endpoints_are_unchanged(tenants: TenancyHarness) -> None:
    actor = await tenants.user("api")

    response = await tenants.client.post(
        f"{API}/auth/login", json={"email": actor.email, "password": PASSWORD}
    )

    assert {"access_token", "refresh_token", "refresh_expires_in"} <= set(response.json())
    assert "set-cookie" not in response.headers


# -- what the signed-in user may do -------------------------------------------


@pytest.mark.parametrize("role", list(OrganizationRole))
async def test_the_session_reports_the_permissions_the_api_enforces(
    tenants: TenancyHarness, role: OrganizationRole
) -> None:
    organization = await tenants.organization()
    actor = await tenants.user(role.value)
    await tenants.join(actor, organization, role)

    body = (await actor.get("/auth/session")).json()

    assert body["user"]["email"] == actor.email
    assert body["organization_id"] == str(organization)
    assert body["organization_role"] == role.value
    assert body["organization_status"] == "active"
    assert body["organization_choice_required"] is False
    assert set(body["permissions"]) == {str(p) for p in ORGANIZATION_ROLE_PERMISSIONS[role]}


async def test_a_member_of_several_organizations_has_to_choose(tenants: TenancyHarness) -> None:
    first, second = await tenants.organization("A"), await tenants.organization("B")
    actor = await tenants.user("both")
    await tenants.join(actor, first, OrganizationRole.OWNER)
    await tenants.join(actor, second, OrganizationRole.ANALYST)

    undecided = (await actor.get("/auth/session")).json()
    chosen = (await actor.at(second).get("/auth/session")).json()

    assert undecided["organization_choice_required"] is True
    assert undecided["organization_id"] is None
    assert undecided["permissions"] == []
    assert chosen["organization_role"] == "analyst"
    assert "vehicle:write" not in chosen["permissions"]


async def test_a_suspended_organization_grants_nothing(tenants: TenancyHarness) -> None:
    organization = await tenants.organization(status=OrganizationStatus.SUSPENDED)
    actor = await tenants.user("owner")
    await tenants.join(actor, organization, OrganizationRole.OWNER)

    body = (await actor.at(organization).get("/auth/session")).json()

    assert body["organization_status"] == "suspended"
    assert body["permissions"] == []


async def test_platform_roles_are_reported_without_a_membership(tenants: TenancyHarness) -> None:
    actor = await tenants.user("viewer", Role.VIEWER)

    body = (await actor.get("/auth/session")).json()

    assert body["organization_id"] == str(DEFAULT_ORGANIZATION_ID)
    assert body["organization_role"] is None
    assert set(body["permissions"]) == {str(p) for p in ROLE_PERMISSIONS[Role.VIEWER]}


async def test_the_session_of_a_foreign_organization_is_refused(tenants: TenancyHarness) -> None:
    own, foreign = await tenants.organization("Own"), await tenants.organization("Foreign")
    actor = await tenants.user("member")
    await tenants.join(actor, own, OrganizationRole.OWNER)

    for organization_id in (foreign, uuid4()):
        response = await actor.at(organization_id).get("/auth/session")
        assert response.status_code == 403


async def test_reading_the_session_needs_an_access_token(tenants: TenancyHarness) -> None:
    token = cookie_of(await sign_in(tenants, await tenants.user("web")))

    response = await tenants.client.get(PATH, headers={**BROWSER, "Cookie": f"{COOKIE}={token}"})

    assert response.status_code == 401
