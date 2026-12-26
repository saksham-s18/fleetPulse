# Organizations, members and roles (M6)

FleetPulse serves several customers from one deployment. Each customer is an
**organization**. Every vehicle, driver, shipment, assignment, route, geofence,
alert, device and credential belongs to exactly one, and nobody outside it can
read or change it. Fleet workflows are in
[`fleet-management.md`](fleet-management.md).

- [Onboarding](#onboarding)
- [Selecting an organization](#selecting-an-organization)
- [Roles and permission matrix](#roles-and-permission-matrix)
- [Members, invitations and ownership](#members-invitations-and-ownership)
- [Settings and lifecycle](#settings-and-lifecycle)
- [How isolation works](#how-isolation-works)
- [API](#api)
- [Migration and operations](#migration-and-operations)
- [Limitations](#limitations)

## Onboarding

There are two ways to create an organization.

**A platform administrator creates it** (default). A `fleet_admin` creates the
organization and names its owner. The response contains the owner's invitation
token once, to be delivered by you. With `"send_email": true` FleetPulse also
e-mails an invitation to the owner (see
[`notifications.md`](notifications.md#invitations-by-e-mail)).

```bash
curl -s -X POST "$API/api/v1/platform/organizations" \
  -H "Authorization: Bearer $PLATFORM_JWT" -H 'Content-Type: application/json' \
  -d '{"name": "Acme Logistics", "owner_email": "owner@acme.example", "country": "DE"}'
```

The owner opens the invitation. `preview` tells whether the address already has
an account. In the web application that is the page behind the invitation link,
`{APP_PUBLIC_URL}/invitation#code=<token>`; with the API it is:

```bash
curl -s -X POST "$API/api/v1/invitations/preview" \
  -H 'Content-Type: application/json' -d '{"token": "fpi_..."}'
# account_exists = false: create the account and join; returns a session
curl -s -X POST "$API/api/v1/invitations/register" \
  -H 'Content-Type: application/json' -d '{"token": "fpi_...", "password": "..."}'
# account_exists = true: sign in first, then join with that account
curl -s -X POST "$API/api/v1/invitations/accept" -H "Authorization: Bearer $JWT" \
  -H 'Content-Type: application/json' -d '{"token": "fpi_..."}'
```

If the owner's invitation is lost or expires, issue a new one with
`POST /platform/organizations/{id}/owner-invitation`.

**Self-registration.** With `ORGANIZATION_SELF_REGISTRATION_ENABLED=true`,
`POST /organizations/register` creates an organization and its owner account in
one transaction and returns a session. Attempts are limited per client address
(`ORGANIZATION_REGISTRATION_RATE_LIMIT_PER_HOUR`). The web application offers it
when its own `selfRegistration` is on as well; the Helm chart sets both together.
Leave it off unless the deployment is meant to be open to the public.

Then, as the owner: review the settings, invite administrators and fleet
managers, and add vehicles, drivers and devices.

## Selecting an organization

An account can belong to several organizations. A request acts in one, chosen
in this order:

1. the organization in the path (`/organizations/{organization_id}/...`);
2. the `X-Organization-ID` header;
3. the default organization, for accounts with a platform role;
4. the caller's only membership.

With several memberships and no choice, fleet endpoints answer
`400 organization_required`. `GET /organizations` lists the caller's
organizations and always works. An organization the caller does not belong to
gives the same answer as one that does not exist (`404` in the path, `403` in
the header).

## Roles and permission matrix

A member has exactly one role per organization. Each role includes everything
to its left.

| Permission | `analyst` | `dispatcher` | `fleet_manager` | `admin` | `owner` |
| ---------- | :-------: | :----------: | :-------------: | :-----: | :-----: |
| `vehicle:read`, `driver:read`, `shipment:read`, `assignment:read`, `route:read`, `geofence:read`, `alert:read`, `device:read` | ✓ | ✓ | ✓ | ✓ | ✓ |
| `location:read`, `history:read`, `organization:read`, `analytics:read` | ✓ | ✓ | ✓ | ✓ | ✓ |
| `shipment:write`, `assignment:write`, `route:write` | – | ✓ | ✓ | ✓ | ✓ |
| `alert:acknowledge`, `alert:resolve`, `driver:availability` | – | ✓ | ✓ | ✓ | ✓ |
| `vehicle:write`, `driver:write`, `geofence:write`, `device:write` | – | – | ✓ | ✓ | ✓ |
| `device_credential:read`, `device_credential:manage`, `member:read`, `report:manage` | – | – | ✓ | ✓ | ✓ |
| `organization:update`, `member:manage`, `audit:read` | – | – | – | ✓ | ✓ |
| `organization:own` (close, transfer ownership) | – | – | – | – | ✓ |

`GET /roles` returns the same matrix from the running code.

**Platform roles** (`viewer`, `alert_operator`, `fleet_admin`,
`replay_operator`) belong to whoever operates the deployment. They grant
deployment-wide operations (users, replay, dead letters, retention,
organization lifecycle), which no organization role ever includes, and access to
the *default* organization only. A platform administrator cannot see a
customer's fleet unless that customer invites them.

The service token acts in the default organization only. A device acts in the
organization of its vehicle and can do nothing but report its position.

## Members, invitations and ownership

In the web application all of this is under **Organization**: settings, members,
invitations and activity. Who creates an invitation there gets its link once, to pass
on, and can also have it e-mailed. The code is in the fragment of the address, which
browsers do not send to any server.

- Owners manage every role. Admins manage fleet managers, dispatchers and
  analysts, but no admin or owner, so an admin can neither promote themselves
  nor remove a peer.
- An organization always keeps at least one active owner. Removing, demoting or
  deactivating the last one is refused, also when two requests race: member
  changes of one organization are serialized by a lock on its row.
- Deactivating a member suspends access to this organization only and takes
  effect on the next request. Removing deletes the membership; the account and
  the audit history remain.
- Transferring ownership makes the other member owner and the caller admin.
- An invitation is for one address and role, valid for
  `invitation_ttl_hours`. Only the SHA-256 digest of the token is stored.
  Resending replaces the token. Unknown, used, revoked and expired tokens get the
  same `404 invitation_invalid`, and guessing is rate limited per address.
- An invitation never sets the password of an existing account.
- When an inviter loses the right to invite, their pending invitations are
  revoked.

## Settings and lifecycle

`PATCH /organizations/{id}/settings` changes some settings; `null` restores a
default.

| Setting | Default | Effect |
| ------- | ------- | ------ |
| `timezone`, `distance_unit` | `UTC`, `km` | Display preferences for clients |
| `gps_stale_after_seconds` | 300 | Age after which overview and device-health positions are stale |
| `device_offline_after_seconds` | 900 | Silence after which a device is offline |
| `license_expiry_warning_days` | 30 | When a driver's license counts as `expiring` |
| `suspicious_auth_failure_threshold` | 5 | Refused uses in 24 hours that flag a credential |
| `invitation_ttl_hours` | 72 | Lifetime of new invitations |

The live-location endpoints keep using the deployment's own staleness setting.

| Status | Set by | Meaning |
| ------ | ------ | ------- |
| `active` | – | Normal operation |
| `suspended` | platform administrator | Members and devices are refused from their next request (`403 organization_inactive`; devices `401`) |
| `closed` | owner | The same; pending invitations are revoked |

Data is kept in every status. A platform administrator can reactivate a
suspended or closed organization. The default organization cannot be closed or
suspended.

## How isolation works

1. **The request is bound to one organization** by authentication
   (`app/services/tenant_resolution.py`), from the database, never from the
   client's claim alone.
2. **Every ORM query is filtered.** Models that inherit `TenantScoped`
   (`app/models/tenant.py`) get `organization_id = <current>` added to each
   `SELECT`, `UPDATE` and `DELETE`, including lookups by id, joins and counts. A
   foreign id is therefore not found: the same `404` as an unknown id.
3. **Foreign writes are refused** before they reach the database.
4. **PostgreSQL enforces it too.** Composite foreign keys
   `(organization_id, vehicle_id)` make it impossible to reference another
   organization's vehicle, driver, shipment or device, even with raw SQL.
5. **Tables without an owner column** (telemetry, trips, stops, intelligence)
   are read only through a vehicle or shipment that was found under rule 2.
6. **Redis** is a shared projection. Live-location reads take the
   organization's vehicle ids from PostgreSQL and read only those.
7. **Workers** process all organizations. They take the owner of what they write
   from the vehicle they process; a geofence without a vehicle applies to its own
   organization's vehicles only. A shipment id in a GPS event is not trusted,
   because a client that writes to Kafka directly bypasses the API. Both GPS
   consumers require an assignment of that shipment to that vehicle, in one
   organization, that had not ended when the position was recorded
   (`app/services/shipment_association.py`). Otherwise the event is dead-lettered
   at once with `error_type` `invalid_shipment`, and nothing of it is stored,
   projected or evaluated. Replaying it repeats the check.
8. **Business keys** are unique per organization, so a conflict reveals nothing
   about another customer.

When adding a table, inherit `TenantScoped` and reference parents with composite
foreign keys. When adding a route with an id in its path, add it to the matrix in
`tests/integration/test_tenant_isolation.py` or `test_fleet_isolation.py`; a test
fails until you do.

## API

Paths are relative to `/api/v1`.

| Method and path | Permission |
| --------------- | ---------- |
| `POST /organizations/register` | public, when enabled |
| `GET /organizations`, `GET /roles` | any signed-in user |
| `GET /organizations/{id}`, `GET /organizations/{id}/settings` | `organization:read` |
| `PATCH /organizations/{id}`, `PATCH /organizations/{id}/settings` | `organization:update` |
| `POST /organizations/{id}/close`, `POST /organizations/{id}/ownership-transfer` | `organization:own` |
| `POST /organizations/{id}/leave` | any member |
| `GET /organizations/{id}/members`, `GET .../members/{membership_id}`, `GET /organizations/{id}/invitations` | `member:read` |
| `PATCH`, `DELETE .../members/{membership_id}`; `POST .../deactivate`, `POST .../activate` | `member:manage` |
| `POST /organizations/{id}/invitations`; `POST .../{invitation_id}/revoke`, `POST .../resend` | `member:manage` |
| `GET /organizations/{id}/audit-events` | `audit:read` |
| `POST /invitations/preview`, `POST /invitations/register` | the token |
| `POST /invitations/accept` | the token and the invited account |
| `GET`, `POST /platform/organizations`; `GET /platform/organizations/{id}`; `POST .../suspend`, `.../reactivate`, `.../owner-invitation` | `platform:organizations` |

Lists are paginated and filterable (members by `role`, `status`, `q`;
invitations by `status`; audit events by `action`, `resource_type`,
`resource_id`, `actor_user_id`, `outcome`, `from`, `to`). Creating an invitation
accepts an `Idempotency-Key`; because its token is shown once, a resend answers
`409 idempotency_replay_unavailable`.

## Migration and operations

Two revisions, both applied by `alembic upgrade head`:

| Revision | Content |
| -------- | ------- |
| `e1a5c7d93f20` | Organizations, memberships, invitations; an owner on every fleet table |
| `f2b6d8e04a31` | Devices, driver pairings, maintenance; vehicle and driver profile fields |

- **Existing data** moves to the *default organization*
  (`00000000-0000-4000-8000-000000000001`). Existing accounts keep their
  platform roles and act there, so existing clients work unchanged.
- **Rolling deployment.** The previous version keeps working on the new schema;
  what it writes belongs to the default organization. It does not know about
  isolation, though: **create the first further organization only after every API
  and worker process runs the new version.**
- **Locks: plan a short pause.** Both revisions run in one transaction and take
  `ACCESS EXCLUSIVE` locks on the fleet tables, `alerts` and `audit_events`.
  Reads and writes of those tables wait until the upgrade commits. The duration
  grows with `alerts` and `audit_events`: their foreign keys are validated and
  indexes are built. Rehearse it on a copy of the data and, with large tables,
  upgrade in a maintenance window. `gps_telemetry` is not touched.
  - A statement that cannot get its lock within 5 seconds fails and the whole
    upgrade rolls back; run it again.
  - To shorten the pause, create the three `ix_audit_events_about_*` indexes
    beforehand with `CREATE INDEX CONCURRENTLY` under the same names and
    definitions; the migration then skips them. The `ix_*_org_*` indexes cannot
    be prepared, because `organization_id` does not exist before the upgrade.
- **Rollback.** `alembic downgrade` refuses, changing nothing, while a further
  organization, a device, a pairing or a maintenance record exists, because the
  older schema cannot hold them. Otherwise it drops the memberships, invitations
  and settings of the default organization and the new vehicle and driver profile
  fields with their values; accounts that had only a membership then have no
  access. Rolling back only the application is not safe once a second
  organization exists.

## Limitations

- Workers cannot tell who produced a Kafka record. A client that may write to the
  GPS topic can report false positions for any vehicle, though never for a
  shipment that vehicle did not carry. Restrict the topic with the Kafka ACLs.
- Unless `send_email` is used, invitations are delivered by the inviter. Control of an
  address is not verified beyond possession of a token.
- The service token works for the default organization only. Other organizations
  report GPS with device credentials.
- Live-location lists read the organization's vehicle ids on each request; the
  cost grows with the size of that fleet.
- Audit events recorded before the migration have no organization. A platform
  administrator still sees them in the default organization.
- Replay, dead-letter and retention tools work across all organizations and are
  reserved for platform roles.
