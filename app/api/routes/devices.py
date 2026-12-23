"""Device registry: provisioning, binding, credentials, health and suspicious use."""

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Query, Request, Response, status

from app.api.dependencies import DeviceServiceDep, IdempotencyServiceDep
from app.api.idempotency import IdempotencyKeyHeader
from app.api.pagination import PageNumber
from app.api.routes.device_credentials import begin_issue, no_store
from app.api.security import CurrentPrincipalDep, require_permission
from app.models.enums import DeviceStatus
from app.schemas.common import Page
from app.schemas.device import (
    DeviceBind,
    DeviceCreate,
    DeviceDisable,
    DeviceHealth,
    DeviceProvision,
    DeviceProvisioned,
    DeviceRead,
    DeviceUpdate,
    SuspiciousDevice,
)
from app.schemas.device_credential import (
    DeviceCredentialIssue,
    DeviceCredentialIssued,
    DeviceCredentialRead,
)
from app.schemas.errors import ErrorResponse
from app.schemas.fleet import ActivityRead
from app.security.permissions import Permission

router = APIRouter(prefix="/devices", tags=["devices"])

_READ = [Depends(require_permission(Permission.DEVICE_READ))]
_WRITE = [Depends(require_permission(Permission.DEVICE_WRITE))]
_CREDENTIAL_READ = [Depends(require_permission(Permission.DEVICE_CREDENTIAL_READ))]
_CREDENTIAL_MANAGE = [Depends(require_permission(Permission.DEVICE_CREDENTIAL_MANAGE))]

_NOT_FOUND: dict[int | str, dict[str, object]] = {
    404: {"model": ErrorResponse, "description": "Not found in the caller's organization."}
}
_ERRORS: dict[int | str, dict[str, object]] = {
    **_NOT_FOUND,
    409: {"model": ErrorResponse, "description": "The current state does not allow this."},
}
_ISSUE_ERRORS: dict[int | str, dict[str, object]] = {
    400: {"model": ErrorResponse, "description": "Lifetime out of bounds."},
    **_NOT_FOUND,
    409: {
        "model": ErrorResponse,
        "description": "The current state does not allow this, or an Idempotency-Key resend "
        "(`idempotency_replay_unavailable`, details name the issued credential).",
    },
}


@router.post(
    "",
    response_model=DeviceRead,
    status_code=status.HTTP_201_CREATED,
    summary="Register a device",
    description="The serial number is unique within the organization.",
    responses={409: {"model": ErrorResponse, "description": "Serial number already registered."}},
    dependencies=_WRITE,
)
async def register_device(payload: DeviceCreate, service: DeviceServiceDep) -> DeviceRead:
    return await service.register(payload)


@router.get(
    "",
    response_model=Page[DeviceRead],
    summary="List devices",
    dependencies=_READ,
)
async def list_devices(
    service: DeviceServiceDep,
    page: PageNumber = 1,
    page_size: Annotated[int, Query(ge=1, le=100)] = 20,
    status_filter: Annotated[DeviceStatus | None, Query(alias="status")] = None,
    vehicle_id: UUID | None = None,
    bound: Annotated[bool | None, Query(description="Whether it is on a vehicle.")] = None,
    q: Annotated[
        str | None,
        Query(min_length=1, max_length=100, description="Part of serial number, label or model."),
    ] = None,
) -> Page[DeviceRead]:
    return await service.search(
        page=page,
        page_size=page_size,
        status=status_filter,
        vehicle_id=vehicle_id,
        bound=bound,
        text=q,
    )


@router.get(
    "/suspicious-activity",
    response_model=list[SuspiciousDevice],
    summary="Credentials refused unusually often in the last 24 hours",
    description="Counts refused authentications (wrong secret, revoked or expired credential) "
    "and reports for another vehicle. The limit is the organization's "
    "`suspicious_auth_failure_threshold`.",
    dependencies=_CREDENTIAL_READ,
)
async def list_suspicious_devices(service: DeviceServiceDep) -> list[SuspiciousDevice]:
    return await service.suspicious()


@router.get(
    "/{device_id}",
    response_model=DeviceRead,
    summary="Get a device",
    responses=_NOT_FOUND,
    dependencies=_READ,
)
async def get_device(device_id: UUID, service: DeviceServiceDep) -> DeviceRead:
    return await service.get(device_id)


@router.patch(
    "/{device_id}",
    response_model=DeviceRead,
    summary="Update a device's label, model or firmware version",
    responses=_NOT_FOUND,
    dependencies=_WRITE,
)
async def update_device(
    device_id: UUID, payload: DeviceUpdate, service: DeviceServiceDep
) -> DeviceRead:
    return await service.update(device_id, payload)


@router.post(
    "/{device_id}/provision",
    response_model=DeviceProvisioned,
    status_code=status.HTTP_201_CREATED,
    summary="Bind a device to a vehicle and issue its credential",
    description="Both happen or neither does. Returns the plaintext token once; it cannot be "
    "retrieved again.",
    responses=_ISSUE_ERRORS,
    dependencies=[*_CREDENTIAL_MANAGE, *_WRITE],
)
async def provision_device(
    device_id: UUID,
    payload: DeviceProvision,
    service: DeviceServiceDep,
    idempotency: IdempotencyServiceDep,
    request: Request,
    response: Response,
    idempotency_key: IdempotencyKeyHeader = None,
) -> DeviceProvisioned:
    no_store(response)
    credential_id = await begin_issue(idempotency, request, payload, idempotency_key)
    return await service.provision(device_id, payload, credential_id=credential_id)


@router.post(
    "/{device_id}/bind",
    response_model=DeviceRead,
    summary="Bind a device to a vehicle without issuing a credential",
    responses=_ERRORS,
    dependencies=_WRITE,
)
async def bind_device(
    device_id: UUID, payload: DeviceBind, service: DeviceServiceDep
) -> DeviceRead:
    return await service.bind(device_id, payload.vehicle_id)


@router.post(
    "/{device_id}/unbind",
    response_model=DeviceRead,
    summary="Remove a device from its vehicle",
    description="Revokes the device's credentials immediately.",
    responses=_ERRORS,
    dependencies=_WRITE,
)
async def unbind_device(device_id: UUID, service: DeviceServiceDep) -> DeviceRead:
    return await service.unbind(device_id)


@router.post(
    "/{device_id}/disable",
    response_model=DeviceRead,
    summary="Disable a device, for example when it is lost or stolen",
    description="Revokes the device's credentials immediately and keeps the binding.",
    responses=_ERRORS,
    dependencies=_WRITE,
)
async def disable_device(
    device_id: UUID, payload: DeviceDisable, service: DeviceServiceDep
) -> DeviceRead:
    return await service.disable(device_id, payload.reason)


@router.post(
    "/{device_id}/enable",
    response_model=DeviceRead,
    summary="Enable a disabled device",
    description="Revoked credentials stay revoked: issue a new one afterwards.",
    responses=_ERRORS,
    dependencies=_WRITE,
)
async def enable_device(device_id: UUID, service: DeviceServiceDep) -> DeviceRead:
    return await service.enable(device_id)


@router.post(
    "/{device_id}/retire",
    response_model=DeviceRead,
    summary="Retire a device permanently",
    description="Revokes its credentials and removes it from its vehicle. Cannot be undone.",
    responses=_ERRORS,
    dependencies=_WRITE,
)
async def retire_device(device_id: UUID, service: DeviceServiceDep) -> DeviceRead:
    return await service.retire(device_id)


@router.post(
    "/{device_id}/credentials",
    response_model=DeviceCredentialIssued,
    status_code=status.HTTP_201_CREATED,
    summary="Issue a further credential for a bound device",
    description="Returns the plaintext token once. Rotate and revoke through "
    "`/device-credentials/{credential_id}`.",
    responses=_ISSUE_ERRORS,
    dependencies=_CREDENTIAL_MANAGE,
)
async def issue_credential_for_device(
    device_id: UUID,
    payload: DeviceCredentialIssue,
    service: DeviceServiceDep,
    idempotency: IdempotencyServiceDep,
    request: Request,
    response: Response,
    idempotency_key: IdempotencyKeyHeader = None,
) -> DeviceCredentialIssued:
    no_store(response)
    credential_id = await begin_issue(idempotency, request, payload, idempotency_key)
    return await service.issue_credential(device_id, payload, credential_id=credential_id)


@router.get(
    "/{device_id}/credentials",
    response_model=list[DeviceCredentialRead],
    summary="List a device's credentials (never the secrets)",
    responses=_NOT_FOUND,
    dependencies=_CREDENTIAL_READ,
)
async def list_credentials_of_device(
    device_id: UUID, service: DeviceServiceDep
) -> list[DeviceCredentialRead]:
    return await service.list_credentials(device_id)


@router.get(
    "/{device_id}/health",
    response_model=DeviceHealth,
    summary="Connectivity, last communication and GPS freshness of a device",
    responses=_NOT_FOUND,
    dependencies=_READ,
)
async def get_device_health(device_id: UUID, service: DeviceServiceDep) -> DeviceHealth:
    return await service.health(device_id)


@router.get(
    "/{device_id}/activity",
    response_model=Page[ActivityRead],
    summary="Everything that happened to a device, newest first",
    description="Credential events are included for callers with `device_credential:read`.",
    responses=_NOT_FOUND,
    dependencies=_READ,
)
async def list_device_activity(
    device_id: UUID,
    service: DeviceServiceDep,
    principal: CurrentPrincipalDep,
    page: PageNumber = 1,
    page_size: Annotated[int, Query(ge=1, le=100)] = 20,
) -> Page[ActivityRead]:
    return await service.activity(
        device_id,
        page=page,
        page_size=page_size,
        include_credentials=principal.has_permission(Permission.DEVICE_CREDENTIAL_READ),
    )
