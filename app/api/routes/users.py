"""Administrator-controlled user provisioning and role administration."""

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Query, status

from app.api.dependencies import UserServiceDep
from app.api.pagination import PageNumber
from app.api.security import platform_scope, require_permission
from app.schemas.common import Page
from app.schemas.user import UserCreate, UserRead, UserUpdate
from app.security.permissions import Permission

router = APIRouter(prefix="/users", tags=["users"], dependencies=[Depends(platform_scope)])

_READ = [Depends(require_permission(Permission.USER_READ))]
_MANAGE = [Depends(require_permission(Permission.USER_MANAGE))]


@router.post(
    "",
    response_model=UserRead,
    status_code=status.HTTP_201_CREATED,
    summary="Provision a user with one or more roles",
    dependencies=_MANAGE,
)
async def create_user(payload: UserCreate, service: UserServiceDep) -> UserRead:
    return await service.create(payload)


@router.get(
    "",
    response_model=Page[UserRead],
    summary="List users",
    dependencies=_READ,
)
async def list_users(
    service: UserServiceDep,
    page: PageNumber = 1,
    page_size: Annotated[int, Query(ge=1, le=100)] = 20,
) -> Page[UserRead]:
    return await service.list(page=page, page_size=page_size)


@router.get(
    "/{user_id}",
    response_model=UserRead,
    summary="Get a user",
    dependencies=_READ,
)
async def get_user(user_id: UUID, service: UserServiceDep) -> UserRead:
    return await service.get(user_id)


@router.patch(
    "/{user_id}",
    response_model=UserRead,
    summary="Change a user's active status, roles or password",
    dependencies=_MANAGE,
)
async def update_user(
    user_id: UUID,
    payload: UserUpdate,
    service: UserServiceDep,
) -> UserRead:
    return await service.update(user_id, payload)
