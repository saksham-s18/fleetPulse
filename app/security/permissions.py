"""Role and permission definitions used by every authorization check.

Authorization is expressed as explicit permissions, never as scattered
role-name comparisons. Roles are bundles of permissions; a user may hold any
number of roles and receives the union of their permissions.
"""

from collections.abc import Iterable
from enum import StrEnum


class Role(StrEnum):
    """Roles that can be granted to a user."""

    VIEWER = "viewer"
    ALERT_OPERATOR = "alert_operator"
    FLEET_ADMIN = "fleet_admin"
    REPLAY_OPERATOR = "replay_operator"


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
