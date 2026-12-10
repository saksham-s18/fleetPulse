"""Authentication endpoints: login, refresh, logout, registration and ``/me``.

Login and refresh failures deliberately return one generic message so the API
never reveals whether an email exists or whether an account is inactive.
"""

from typing import Annotated

from fastapi import APIRouter, Body, Request, status

from app.api.dependencies import AuthServiceDep, UserServiceDep
from app.api.security import CurrentPrincipalDep
from app.core.exceptions import AuthenticationError
from app.schemas.auth import (
    LoginRequest,
    LogoutRequest,
    RefreshRequest,
    RegisterRequest,
    TokenPair,
)
from app.schemas.user import UserRead

router = APIRouter(prefix="/auth", tags=["auth"])


def _client_key(request: Request) -> str:
    return request.client.host if request.client is not None else "unknown"


@router.post(
    "/register",
    response_model=TokenPair,
    status_code=status.HTTP_201_CREATED,
    summary="Create a viewer account (only when public registration is enabled)",
)
async def register(payload: RegisterRequest, service: AuthServiceDep) -> TokenPair:
    return await service.register(payload)


@router.post(
    "/login",
    response_model=TokenPair,
    summary="Exchange email and password for an access and refresh token",
    responses={
        401: {"description": "Invalid email/password or inactive account."},
        429: {"description": "Too many failed attempts; retry later."},
    },
)
async def login(
    payload: LoginRequest,
    request: Request,
    service: AuthServiceDep,
) -> TokenPair:
    return await service.login(payload, client_key=_client_key(request))


@router.post(
    "/refresh",
    response_model=TokenPair,
    summary="Rotate a refresh token into a new token pair",
    description=(
        "Refresh tokens are single-use. Presenting an already rotated token is "
        "treated as replay and revokes every session of that user."
    ),
)
async def refresh(payload: RefreshRequest, service: AuthServiceDep) -> TokenPair:
    return await service.refresh(payload.refresh_token)


@router.post(
    "/logout",
    status_code=status.HTTP_204_NO_CONTENT,
    summary="Revoke the current session and all access tokens of the user",
)
async def logout(
    principal: CurrentPrincipalDep,
    service: AuthServiceDep,
    payload: Annotated[LogoutRequest | None, Body()] = None,
) -> None:
    if principal.user_id is None:
        raise AuthenticationError("Only user sessions can be logged out.")
    await service.logout(
        principal.user_id,
        payload.refresh_token if payload is not None else None,
    )


@router.get(
    "/me",
    response_model=UserRead,
    summary="Return the authenticated principal's profile and roles",
)
async def read_me(
    principal: CurrentPrincipalDep,
    users: UserServiceDep,
) -> UserRead:
    if principal.user_id is None:
        raise AuthenticationError("A machine client has no user profile.")
    return await users.get(principal.user_id)
