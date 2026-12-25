"""Role and permission definitions used by every authorization check.

Authorization is expressed as explicit permissions, never as scattered
role-name comparisons. Roles are bundles of permissions.

There are two kinds of role:

- a **platform role** (:class:`Role`, stored on the user) belongs to whoever
  operates this deployment. A user may hold several and receives the union.
  They grant deployment-wide operations (users, replay, dead letters, retention,
  organization lifecycle) and access to the *default* organization's fleet;
  they grant nothing inside any other organization;
- an **organization role** (:class:`OrganizationRole`, stored on the
  membership) is what a customer's users hold: exactly one per organization,
  valid only inside that organization.
"""

from collections.abc import Iterable
from enum import StrEnum


class Role(StrEnum):
    """Roles that can be granted to a user."""

    VIEWER = "viewer"
    ALERT_OPERATOR = "alert_operator"
    FLEET_ADMIN = "fleet_admin"
    REPLAY_OPERATOR = "replay_operator"


class OrganizationRole(StrEnum):
    """Role a member holds inside one organization."""

    OWNER = "owner"
    ADMIN = "admin"
    FLEET_MANAGER = "fleet_manager"
    DISPATCHER = "dispatcher"
    ANALYST = "analyst"


class Permission(StrEnum):
    """Fine-grained capabilities checked by API dependencies."""

    VEHICLE_READ = "vehicle:read"
    VEHICLE_WRITE = "vehicle:write"
    DRIVER_READ = "driver:read"
    DRIVER_WRITE = "driver:write"
    SHIPMENT_READ = "shipment:read"
    SHIPMENT_WRITE = "shipment:write"
    ASSIGNMENT_READ = "assignment:read"
    ASSIGNMENT_WRITE = "assignment:write"
    LOCATION_READ = "location:read"
    HISTORY_READ = "history:read"
    GEOFENCE_READ = "geofence:read"
    GEOFENCE_WRITE = "geofence:write"
    ROUTE_READ = "route:read"
    ROUTE_WRITE = "route:write"
    ALERT_READ = "alert:read"
    ALERT_ACKNOWLEDGE = "alert:acknowledge"
    ALERT_RESOLVE = "alert:resolve"
    REPLAY_READ = "replay:read"
    REPLAY_WRITE = "replay:write"
    DLQ_READ = "dlq:read"
    DLQ_INSPECT_PAYLOAD = "dlq:inspect_payload"
    DLQ_REPLAY = "dlq:replay"
    DLQ_MANAGE = "dlq:manage"
    RETENTION_READ = "retention:read"
    RETENTION_EXECUTE = "retention:execute"
    USER_READ = "user:read"
    USER_MANAGE = "user:manage"
    AUDIT_READ = "audit:read"
    GPS_INGEST = "gps:ingest"
    DEVICE_CREDENTIAL_READ = "device_credential:read"
    DEVICE_CREDENTIAL_MANAGE = "device_credential:manage"
    DEVICE_READ = "device:read"
    DEVICE_WRITE = "device:write"
    #: Availability only (available, on leave ...), not the driver's profile.
    DRIVER_AVAILABILITY_WRITE = "driver:availability"
    ORGANIZATION_READ = "organization:read"
    ORGANIZATION_UPDATE = "organization:update"
    #: Close the organization and transfer its ownership.
    ORGANIZATION_OWN = "organization:own"
    MEMBER_READ = "member:read"
    MEMBER_MANAGE = "member:manage"
    #: One's own notifications and preferences.
    NOTIFICATION_READ = "notification:read"
    #: Aggregated figures and CSV exports; each report also needs the read
    #: permission of what it is about.
    ANALYTICS_READ = "analytics:read"
    #: Create, change and delete scheduled reports.
    REPORT_MANAGE = "report:manage"
    #: Create, list, suspend and reactivate organizations of this deployment.
    PLATFORM_ORGANIZATIONS = "platform:organizations"


VIEWER_PERMISSIONS: frozenset[Permission] = frozenset(
    {
        Permission.VEHICLE_READ,
        Permission.DRIVER_READ,
        Permission.SHIPMENT_READ,
        Permission.ASSIGNMENT_READ,
        Permission.LOCATION_READ,
        Permission.HISTORY_READ,
        Permission.GEOFENCE_READ,
        Permission.ROUTE_READ,
        Permission.ALERT_READ,
        Permission.DEVICE_READ,
        Permission.ORGANIZATION_READ,
        Permission.NOTIFICATION_READ,
        Permission.ANALYTICS_READ,
    }
)

ROLE_PERMISSIONS: dict[Role, frozenset[Permission]] = {
    Role.VIEWER: VIEWER_PERMISSIONS,
    Role.ALERT_OPERATOR: VIEWER_PERMISSIONS
    | {Permission.ALERT_ACKNOWLEDGE, Permission.ALERT_RESOLVE},
    Role.FLEET_ADMIN: VIEWER_PERMISSIONS
    | {
        Permission.VEHICLE_WRITE,
        Permission.DRIVER_WRITE,
        Permission.SHIPMENT_WRITE,
        Permission.ASSIGNMENT_WRITE,
        Permission.GEOFENCE_WRITE,
        Permission.ROUTE_WRITE,
        Permission.USER_READ,
        Permission.USER_MANAGE,
        Permission.AUDIT_READ,
        Permission.GPS_INGEST,
        Permission.DEVICE_CREDENTIAL_READ,
        Permission.DEVICE_CREDENTIAL_MANAGE,
        Permission.DLQ_READ,
        Permission.DLQ_MANAGE,
        # Retention deletes history: only administrators may see or run it.
        Permission.RETENTION_READ,
        Permission.RETENTION_EXECUTE,
        Permission.DEVICE_WRITE,
        Permission.DRIVER_AVAILABILITY_WRITE,
        Permission.REPORT_MANAGE,
        # In the default organization a fleet_admin acts as an owner.
        Permission.ORGANIZATION_UPDATE,
        Permission.ORGANIZATION_OWN,
        Permission.MEMBER_READ,
        Permission.MEMBER_MANAGE,
        Permission.PLATFORM_ORGANIZATIONS,
    },
    Role.REPLAY_OPERATOR: VIEWER_PERMISSIONS
    | {
        Permission.REPLAY_READ,
        Permission.REPLAY_WRITE,
        Permission.DLQ_READ,
        Permission.DLQ_INSPECT_PAYLOAD,
        Permission.DLQ_REPLAY,
    },
}

#: Deployment-wide operations: never part of an organization role.
PLATFORM_ONLY_PERMISSIONS: frozenset[Permission] = frozenset(
    {
        Permission.USER_READ,
        Permission.USER_MANAGE,
        Permission.REPLAY_READ,
        Permission.REPLAY_WRITE,
        Permission.DLQ_READ,
        Permission.DLQ_INSPECT_PAYLOAD,
        Permission.DLQ_REPLAY,
        Permission.DLQ_MANAGE,
        Permission.RETENTION_READ,
        Permission.RETENTION_EXECUTE,
        Permission.PLATFORM_ORGANIZATIONS,
        # Members never report positions: devices do, with their own credential.
        Permission.GPS_INGEST,
    }
)

_ANALYST = VIEWER_PERMISSIONS
_DISPATCHER = _ANALYST | {
    Permission.SHIPMENT_WRITE,
    Permission.ASSIGNMENT_WRITE,
    Permission.ROUTE_WRITE,
    Permission.ALERT_ACKNOWLEDGE,
    Permission.ALERT_RESOLVE,
    Permission.DRIVER_AVAILABILITY_WRITE,
}
_FLEET_MANAGER = _DISPATCHER | {
    Permission.VEHICLE_WRITE,
    Permission.DRIVER_WRITE,
    Permission.GEOFENCE_WRITE,
    Permission.DEVICE_WRITE,
    Permission.DEVICE_CREDENTIAL_READ,
    Permission.DEVICE_CREDENTIAL_MANAGE,
    Permission.MEMBER_READ,
    Permission.REPORT_MANAGE,
}
_ADMIN = _FLEET_MANAGER | {
    Permission.ORGANIZATION_UPDATE,
    Permission.MEMBER_MANAGE,
    Permission.AUDIT_READ,
}

#: Each role includes everything the role below it may do.
ORGANIZATION_ROLE_PERMISSIONS: dict[OrganizationRole, frozenset[Permission]] = {
    OrganizationRole.ANALYST: _ANALYST,
    OrganizationRole.DISPATCHER: _DISPATCHER,
    OrganizationRole.FLEET_MANAGER: _FLEET_MANAGER,
    OrganizationRole.ADMIN: _ADMIN,
    OrganizationRole.OWNER: _ADMIN | {Permission.ORGANIZATION_OWN},
}

#: Permissions available to a trusted machine client authenticated with the
#: internal service token. It is deliberately narrower than any human role.
SERVICE_PERMISSIONS: frozenset[Permission] = frozenset(
    {Permission.VEHICLE_READ, Permission.GPS_INGEST}
)

#: Permissions of an authenticated telematics device. A device may only
#: report GPS, and only for the one vehicle its credential is bound to (that
#: binding is enforced by the ingestion path, not by the permission alone).
DEVICE_PERMISSIONS: frozenset[Permission] = frozenset({Permission.GPS_INGEST})


def permissions_for_roles(roles: Iterable[Role]) -> frozenset[Permission]:
    """Return the union of permissions granted by ``roles``."""
    granted: set[Permission] = set()
    for role in roles:
        granted.update(ROLE_PERMISSIONS[role])
    return frozenset(granted)


def can_manage_role(actor: OrganizationRole, target: OrganizationRole) -> bool:
    """Whether ``actor`` may grant, change or take away ``target``.

    Owners manage every role. Admins manage the operational roles only, so an
    admin can neither create nor remove another admin or an owner. Nobody else
    manages members.
    """
    if actor is OrganizationRole.OWNER:
        return True
    return actor is OrganizationRole.ADMIN and target not in {
        OrganizationRole.OWNER,
        OrganizationRole.ADMIN,
    }
