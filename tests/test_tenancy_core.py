"""Tenant context, organization roles and the permission matrix (no database)."""

from itertools import pairwise
from uuid import uuid4

import pytest

from app.models import (
    Alert,
    DeviceCredential,
    Driver,
    Geofence,
    Route,
    Shipment,
    Vehicle,
    VehicleAssignment,
)
from app.models.tenant import TenantScoped
from app.security.permissions import (
    ORGANIZATION_ROLE_PERMISSIONS,
    PLATFORM_ONLY_PERMISSIONS,
    OrganizationRole,
    Permission,
    can_manage_role,
)
from app.security.tenancy import (
    DEFAULT_ORGANIZATION_ID,
    current_organization_id,
    insert_organization_id,
    tenant_scope,
)

ROLES_BY_RANK = [
    OrganizationRole.ANALYST,
    OrganizationRole.DISPATCHER,
    OrganizationRole.FLEET_MANAGER,
    OrganizationRole.ADMIN,
    OrganizationRole.OWNER,
]


def test_every_fleet_model_is_tenant_scoped_and_not_nullable() -> None:
    for model in (
        Vehicle,
        Driver,
        Shipment,
        VehicleAssignment,
        Route,
        Geofence,
        Alert,
        DeviceCredential,
    ):
        assert issubclass(model, TenantScoped)
        assert model.__table__.c.organization_id.nullable is False


def test_tenant_scope_binds_nests_and_resets() -> None:
    first, second = uuid4(), uuid4()
    assert current_organization_id() is None
    with tenant_scope(first):
        assert current_organization_id() == first
        with tenant_scope(None):
            assert current_organization_id() is None
        with tenant_scope(second):
            assert insert_organization_id() == second
        assert current_organization_id() == first
    assert current_organization_id() is None


def test_rows_written_without_a_tenant_belong_to_the_default_organization() -> None:
    assert insert_organization_id() == DEFAULT_ORGANIZATION_ID


def test_organization_roles_form_a_strict_hierarchy() -> None:
    for lower, higher in pairwise(ROLES_BY_RANK):
        assert ORGANIZATION_ROLE_PERMISSIONS[lower] < ORGANIZATION_ROLE_PERMISSIONS[higher]


def test_no_organization_role_holds_a_platform_permission() -> None:
    for role in OrganizationRole:
        assert ORGANIZATION_ROLE_PERMISSIONS[role].isdisjoint(PLATFORM_ONLY_PERMISSIONS)


@pytest.mark.parametrize(
    ("permission", "lowest_role"),
    [
        (Permission.VEHICLE_READ, OrganizationRole.ANALYST),
        (Permission.DEVICE_READ, OrganizationRole.ANALYST),
        (Permission.SHIPMENT_WRITE, OrganizationRole.DISPATCHER),
        (Permission.ASSIGNMENT_WRITE, OrganizationRole.DISPATCHER),
        (Permission.DRIVER_AVAILABILITY_WRITE, OrganizationRole.DISPATCHER),
        (Permission.VEHICLE_WRITE, OrganizationRole.FLEET_MANAGER),
        (Permission.DRIVER_WRITE, OrganizationRole.FLEET_MANAGER),
        (Permission.DEVICE_WRITE, OrganizationRole.FLEET_MANAGER),
        (Permission.DEVICE_CREDENTIAL_MANAGE, OrganizationRole.FLEET_MANAGER),
        (Permission.MEMBER_READ, OrganizationRole.FLEET_MANAGER),
        (Permission.MEMBER_MANAGE, OrganizationRole.ADMIN),
        (Permission.ORGANIZATION_UPDATE, OrganizationRole.ADMIN),
        (Permission.AUDIT_READ, OrganizationRole.ADMIN),
        (Permission.ORGANIZATION_OWN, OrganizationRole.OWNER),
    ],
)
def test_permission_is_granted_from_exactly_the_documented_role(
    permission: Permission, lowest_role: OrganizationRole
) -> None:
    threshold = ROLES_BY_RANK.index(lowest_role)
    for index, role in enumerate(ROLES_BY_RANK):
        assert (permission in ORGANIZATION_ROLE_PERMISSIONS[role]) is (index >= threshold)


def test_role_management_never_allows_escalation() -> None:
    for target in OrganizationRole:
        assert can_manage_role(OrganizationRole.OWNER, target)
        assert can_manage_role(OrganizationRole.ADMIN, target) is (
            target not in {OrganizationRole.OWNER, OrganizationRole.ADMIN}
        )
        for actor in (
            OrganizationRole.FLEET_MANAGER,
            OrganizationRole.DISPATCHER,
            OrganizationRole.ANALYST,
        ):
            assert not can_manage_role(actor, target)
