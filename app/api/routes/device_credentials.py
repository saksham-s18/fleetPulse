"""Device credential administration: issue, list, inspect, rotate, revoke.

Responses that contain a plaintext token are marked ``Cache-Control:
no-store``; the token is never returned by any other endpoint.
"""

from uuid import UUID

from fastapi import APIRouter, Depends, Request, Response, status
from pydantic import BaseModel

from app.api.dependencies import DeviceCredentialServiceDep, IdempotencyServiceDep
from app.api.idempotency import (
    IdempotencyKeyHeader,
    IdempotentReplayUnavailableError,
    idempotency_scope,
)
from app.api.security import require_permission
from app.schemas.device_credential import (
    DeviceCredentialIssue,
    DeviceCredentialIssued,
    DeviceCredentialRead,
    DeviceCredentialRevoke,
    DeviceCredentialRotate,
)
from app.schemas.errors import ErrorResponse
from app.security.permissions import Permission
from app.services.idempotency import IdempotencyService, Replay, request_fingerprint

router = APIRouter(tags=["device-credentials"])

_READ = [Depends(require_permission(Permission.DEVICE_CREDENTIAL_READ))]
_MANAGE = [Depends(require_permission(Permission.DEVICE_CREDENTIAL_MANAGE))]
_ERRORS: dict[int | str, dict[str, object]] = {
    400: {"model": ErrorResponse, "description": "Lifetime or grace period out of bounds."},
    404: {"model": ErrorResponse, "description": "Vehicle or credential not found."},
    409: {
        "model": ErrorResponse,
        "description": "Credential limit reached, the credential cannot change state, or "
        "an Idempotency-Key resend of an issue request "
        "(`idempotency_replay_unavailable`, details name the issued credential).",
    },
    422: {
        "model": ErrorResponse,
        "description": "Validation failed, or the Idempotency-Key was already used for a "
        "different request (`idempotency_key_reused`).",
    },
}


_ISSUE_OPERATION = "device_credential.issue"


def no_store(response: Response) -> None:
    response.headers["Cache-Control"] = "no-store"
    response.headers["Pragma"] = "no-cache"


async def begin_issue(
    idempotency: IdempotencyService,
    request: Request,
    payload: BaseModel,
    idempotency_key: str | None,
) -> UUID | None:
    """The id for the credential to issue, or ``None`` without an Idempotency-Key.

    A resend cannot be answered with the recorded outcome, because the token
    was never stored; it is refused, naming the credential that exists.
    """
    if idempotency_key is None:
        return None
    outcome = await idempotency.begin(
        scope=idempotency_scope(_ISSUE_OPERATION),
        key=idempotency_key,
        request_hash=request_fingerprint(
            request.method, request.url.path, payload.model_dump(mode="json")
        ),
        resource_type="device_credential",
        status_code=status.HTTP_201_CREATED,
        operation=_ISSUE_OPERATION,
    )
    if isinstance(outcome, Replay):
        raise IdempotentReplayUnavailableError(
            "This request already issued a credential; its token was shown once and "
            "is not stored. Revoke the credential and issue a new one if the token "
            "was lost.",
            details={"credential_id": str(outcome.resource_id)},
        )
    return outcome.resource_id


@router.post(
    "/vehicles/{vehicle_id}/device-credentials",
    response_model=DeviceCredentialIssued,
    status_code=status.HTTP_201_CREATED,
    summary="Issue a device credential for a vehicle",
    description="Returns the plaintext token once. Store it on the device; it cannot be "
    "retrieved again.",
    responses=_ERRORS,
    dependencies=_MANAGE,
)
async def issue_device_credential(
    vehicle_id: UUID,
    payload: DeviceCredentialIssue,
    service: DeviceCredentialServiceDep,
    idempotency: IdempotencyServiceDep,
    request: Request,
    response: Response,
    idempotency_key: IdempotencyKeyHeader = None,
) -> DeviceCredentialIssued:
    """Issue a credential.

    With an ``Idempotency-Key``, a resend of the same request never issues a
    second credential. Because the token is shown once and never stored, the
    resend is answered with ``409 idempotency_replay_unavailable`` naming the
    credential that was issued: revoke it and issue again with a new key if the
    token was lost.
    """
    no_store(response)
    credential_id = await begin_issue(idempotency, request, payload, idempotency_key)
    return await service.issue(vehicle_id, payload, credential_id=credential_id)


@router.get(
    "/vehicles/{vehicle_id}/device-credentials",
    response_model=list[DeviceCredentialRead],
    summary="List a vehicle's device credentials (never the secrets)",
    responses={404: _ERRORS[404]},
    dependencies=_READ,
)
async def list_device_credentials(
    vehicle_id: UUID, service: DeviceCredentialServiceDep
) -> list[DeviceCredentialRead]:
    return await service.list_for_vehicle(vehicle_id)


@router.get(
    "/device-credentials/{credential_id}",
    response_model=DeviceCredentialRead,
    summary="Get a device credential",
    responses={404: _ERRORS[404]},
    dependencies=_READ,
)
async def get_device_credential(
    credential_id: UUID, service: DeviceCredentialServiceDep
) -> DeviceCredentialRead:
    return await service.get(credential_id)


@router.post(
    "/device-credentials/{credential_id}/rotate",
    response_model=DeviceCredentialIssued,
    status_code=status.HTTP_201_CREATED,
    summary="Rotate a device credential",
    description="Issues a successor and returns its token once. The old credential keeps "
    "working for `grace_seconds` (0 revokes it immediately).",
    responses=_ERRORS,
    dependencies=_MANAGE,
)
async def rotate_device_credential(
    credential_id: UUID,
    payload: DeviceCredentialRotate,
    service: DeviceCredentialServiceDep,
    response: Response,
) -> DeviceCredentialIssued:
    no_store(response)
    return await service.rotate(credential_id, payload)


@router.post(
    "/device-credentials/{credential_id}/revoke",
    response_model=DeviceCredentialRead,
    summary="Revoke a device credential immediately",
    responses={404: _ERRORS[404], 409: _ERRORS[409]},
    dependencies=_MANAGE,
)
async def revoke_device_credential(
    credential_id: UUID,
    payload: DeviceCredentialRevoke,
    service: DeviceCredentialServiceDep,
) -> DeviceCredentialRead:
    return await service.revoke(credential_id, payload)
