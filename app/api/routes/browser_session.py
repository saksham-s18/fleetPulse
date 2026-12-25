"""Sessions for the web application.

The same tokens as ``/auth/login`` and ``/auth/refresh``, with one difference:
the refresh token never appears in a response body. It travels in a cookie that
scripts cannot read and that the browser sends to these endpoints only, so
script injected into a page cannot carry a long-lived session away.

A cookie is sent by the browser on its own, so these endpoints (and only these)
need protection against forged requests: the cookie is ``SameSite=Strict`` and
every changing request must carry ``X-FleetPulse-Client``. Another origin cannot
set a custom header without a CORS preflight, which this API never approves.
"""

from typing import Annotated

from fastapi import APIRouter, Cookie, Depends, Header, Request, Response, status
from fastapi.responses import JSONResponse

from app.api.dependencies import AuthServiceDep, UserServiceDep
from app.api.errors import error_response
from app.api.security import CurrentPrincipalDep, app_settings, client_address
from app.core.exceptions import AuthenticationError, AuthorizationError
from app.schemas.auth import AccessToken, LoginRequest, SessionAccess, TokenPair

SESSION_COOKIE = "fleetpulse_session"
CLIENT_HEADER = "X-FleetPulse-Client"

router = APIRouter(prefix="/auth/session", tags=["auth"])

SessionCookie = Annotated[str | None, Cookie(alias=SESSION_COOKIE, include_in_schema=False)]


async def require_client_header(
    client: Annotated[
        str | None,
        Header(alias=CLIENT_HEADER, description="Any value; proves the request is not forged."),
    ] = None,
) -> None:
    if not client:
        raise AuthorizationError(f"The {CLIENT_HEADER} header is required.")


_NOT_FORGED = [Depends(require_client_header)]


#: Where the router is mounted: the only paths the browser sends the cookie to.
_COOKIE_PATH = f"/api/v1{router.prefix}"


def _start(request: Request, response: Response, pair: TokenPair) -> AccessToken:
    response.set_cookie(
        SESSION_COOKIE,
        pair.refresh_token,
        max_age=pair.refresh_expires_in,
        path=_COOKIE_PATH,
        secure=app_settings(request).auth_session_cookie_secure,
        httponly=True,
        samesite="strict",
    )
    return AccessToken(access_token=pair.access_token, expires_in=pair.expires_in)


def _clear(request: Request, response: Response) -> None:
    response.delete_cookie(
        SESSION_COOKIE,
        path=_COOKIE_PATH,
        secure=app_settings(request).auth_session_cookie_secure,
        httponly=True,
        samesite="strict",
    )


@router.post(
    "",
    response_model=AccessToken,
    summary="Sign in from the web application",
    description=(
        "Like `/auth/login`, but the refresh token is set as an HttpOnly cookie "
        "instead of being returned."
    ),
    dependencies=_NOT_FORGED,
    responses={
        401: {"description": "Invalid email/password or inactive account."},
        429: {"description": "Too many failed attempts; retry later."},
    },
)
async def start_session(
    payload: LoginRequest, request: Request, response: Response, service: AuthServiceDep
) -> AccessToken:
    pair = await service.login(payload, client_key=client_address(request))
    return _start(request, response, pair)


@router.post(
    "/refresh",
    response_model=AccessToken,
    summary="Renew the web session from its cookie",
    description=(
        "Rotates the cookie's refresh token. The rules of `/auth/refresh` apply: a "
        "token that was already rotated is treated as replay and ends every session "
        "of the user. A refused cookie is cleared."
    ),
    dependencies=_NOT_FORGED,
    responses={401: {"description": "No session, or it expired or was revoked."}},
)
async def refresh_session(
    request: Request, response: Response, service: AuthServiceDep, session: SessionCookie = None
) -> AccessToken | JSONResponse:
    if session is None:
        raise AuthenticationError("There is no session to renew.")
    try:
        pair = await service.refresh(session)
    except AuthenticationError as exc:
        refused = error_response(exc.status_code, exc.code, exc.message, headers=exc.headers)
        _clear(request, refused)
        return refused
    return _start(request, response, pair)


@router.delete(
    "",
    status_code=status.HTTP_204_NO_CONTENT,
    summary="Sign out of the web application",
    description=(
        "Ends the cookie's session and revokes the user's access tokens, as "
        "`/auth/logout` does. Needs no access token (it may have expired) and "
        "succeeds when there is no session left."
    ),
    dependencies=_NOT_FORGED,
)
async def end_session(
    request: Request, response: Response, service: AuthServiceDep, session: SessionCookie = None
) -> None:
    if session is not None:
        await service.logout_session(session)
    _clear(request, response)


@router.get(
    "",
    response_model=SessionAccess,
    summary="Who is signed in, and what they may do in the selected organization",
    description=(
        "The permissions are the ones the API enforces for this request, resolved "
        "from the current roles, so a client never has to derive them itself. "
        "Works without a selected organization and for a suspended one, where it "
        "reports no tenant permission."
    ),
    responses={403: {"description": "Not an active member of the selected organization."}},
)
async def read_session(principal: CurrentPrincipalDep, users: UserServiceDep) -> SessionAccess:
    if principal.user_id is None:
        raise AuthenticationError("A machine client has no session.")
    return SessionAccess(
        user=await users.get(principal.user_id),
        organization_id=principal.organization_id,
        organization_role=principal.organization_role,
        organization_status=principal.organization_status,
        organization_choice_required=principal.organization_choice_required,
        permissions=sorted(principal.permissions, key=str),
    )
