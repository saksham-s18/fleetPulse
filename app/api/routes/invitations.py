"""Answering an invitation. The token travels in the body, never in the URL."""

from fastapi import APIRouter, Request, Response, status

from app.api.dependencies import AuthServiceDep, InvitationLimiterDep, InvitationServiceDep
from app.api.security import CurrentPrincipalDep, client_address
from app.core.exceptions import AuthenticationError, RateLimitedError
from app.schemas.errors import ErrorResponse
from app.schemas.organization import (
    InvitationPreview,
    InvitationRegister,
    InvitationToken,
    MyOrganization,
    OrganizationSession,
)
from app.security.rate_limit import FailureLimiter
from app.services.invitations import InvalidInvitationError

router = APIRouter(prefix="/invitations", tags=["invitations"])

_ERRORS: dict[int | str, dict[str, object]] = {
    404: {
        "model": ErrorResponse,
        "description": "Unknown, used, revoked or expired token (not distinguished).",
    },
    429: {"model": ErrorResponse, "description": "Too many invalid tokens; retry later."},
}


async def _budget(request: Request, limiter: FailureLimiter) -> str:
    """Bound invalid tokens per client address across replicas."""
    key = f"addr:{client_address(request)}"
    retry_after = await limiter.retry_after(key)
    if retry_after is not None:
        raise RateLimitedError(
            "Too many invalid invitation tokens. Try again later.", retry_after=retry_after
        )
    return key


@router.post(
    "/preview",
    response_model=InvitationPreview,
    summary="Show what an invitation token opens",
    responses=_ERRORS,
)
async def preview_invitation(
    payload: InvitationToken,
    request: Request,
    service: InvitationServiceDep,
    limiter: InvitationLimiterDep,
) -> InvitationPreview:
    key = await _budget(request, limiter)
    try:
        return await service.preview(payload.token)
    except InvalidInvitationError:
        await limiter.record_failure(key)
        raise


@router.post(
    "/accept",
    response_model=MyOrganization,
    summary="Join with the signed-in account the invitation was sent to",
    responses={
        **_ERRORS,
        403: {"model": ErrorResponse, "description": "The invitation is for another account."},
        409: {"model": ErrorResponse, "description": "Already a member."},
    },
)
async def accept_invitation(
    payload: InvitationToken,
    request: Request,
    principal: CurrentPrincipalDep,
    service: InvitationServiceDep,
    limiter: InvitationLimiterDep,
) -> MyOrganization:
    if principal.user_id is None:
        raise AuthenticationError("Only a user account can accept an invitation.")
    key = await _budget(request, limiter)
    try:
        return await service.accept(payload.token, principal.user_id)
    except InvalidInvitationError:
        await limiter.record_failure(key)
        raise


@router.post(
    "/register",
    response_model=OrganizationSession,
    status_code=status.HTTP_201_CREATED,
    summary="Create the invited account and join",
    responses={
        **_ERRORS,
        409: {
            "model": ErrorResponse,
            "description": "The account exists already: sign in and use /invitations/accept.",
        },
    },
)
async def register_with_invitation(
    payload: InvitationRegister,
    request: Request,
    response: Response,
    service: InvitationServiceDep,
    auth: AuthServiceDep,
    limiter: InvitationLimiterDep,
) -> OrganizationSession:
    key = await _budget(request, limiter)
    response.headers["Cache-Control"] = "no-store"
    try:
        return await service.register(payload.token, payload.password, auth)
    except InvalidInvitationError:
        await limiter.record_failure(key)
        raise
