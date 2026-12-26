# Vehicles, drivers and devices (M7)

Workflows for running a fleet. Everything here is limited to the organization the
caller acts in; see [`organizations.md`](organizations.md) for roles and
isolation. Paths are relative to `/api/v1`.

## Vehicles

A vehicle has a registration number (unique in the organization), a type, a
status (`active`, `maintenance`, `inactive`) and optionally `capacity_kg`,
`capacity_volume_m3` and `fuel_type`.

| Method and path | Purpose | Permission |
| --------------- | ------- | ---------- |
| `GET /vehicles` | Filters: `status`, `vehicle_type`, `fuel_type`, `min_capacity_kg`, `has_driver`, `has_device`, `q` | `vehicle:read` |
| `GET /vehicles/{id}/overview` | Vehicle, driver, device, last position, maintenance, current delivery | read permissions of each part |
| `GET /vehicles/{id}/activity` | History, newest first | `vehicle:read`, `history:read` |
| `POST /vehicles/{id}/deactivate` | Take out of service | `vehicle:write` |
| `PUT`, `DELETE /vehicles/{id}/driver` | Set or release the usual driver | `assignment:write` |
| `GET /vehicles/{id}/driver-history` | Past and current drivers | `assignment:read` |
| `GET`, `POST /vehicles/{id}/maintenance` | List or schedule | `vehicle:read` / `vehicle:write` |
| `GET /maintenance` | The whole fleet. Filters: `status` (repeatable), `due`, `kind`, `vehicle_id`, `q`; `sort=scheduled` or `finished` | `vehicle:read` |
| `GET /maintenance/summary` | How much is overdue, due soon, later, undated and in progress | `vehicle:read` |
| `GET`, `PATCH /maintenance/{id}` | One record; change or reschedule it | `vehicle:read` / `vehicle:write` |
| `POST /maintenance/{id}/start`, `/complete`, `/cancel` | Progress | `vehicle:write` |

- **Position.** The overview reads the newest valid position from PostgreSQL,
  not from Redis. `is_stale` follows `gps_stale_after_seconds`.
- **Deactivating** is refused during a delivery and ends the driver pairing. The
  device stays bound, so a parked or stolen vehicle can still be found. Set the
  status to `active` to undo it.
- **Usual driver.** This pairing is separate from a delivery assignment: a
  dispatcher may still assign another driver to a shipment. A vehicle has one
  driver and a driver one vehicle. Setting a new driver replaces the old one; a
  driver who already has a vehicle must be released first.

### Maintenance

```text
scheduled --start--> in_progress --complete--> completed
    |                     |
    +-------cancel--------+-----------------> cancelled
```

Starting sets the vehicle to `maintenance`, so it cannot be assigned; it is
refused during a delivery or while other work is in progress. Completing or
cancelling returns the vehicle to `active`, unless it was deactivated meanwhile.
While work is in progress the status cannot be set to `active` by hand.
Scheduling accepts an `Idempotency-Key`.

Planned work is `overdue` once its date has passed, `due_soon` from
`NOTIFICATION_MAINTENANCE_DUE_DAYS` before it, otherwise `later`, or `undated`. The
[reminders](notifications.md#what-people-are-told) use the same limits. Kind, title and
notes can be changed until the work is finished, the date until it starts. A new date
brings new reminders. Work is planned one job at a time: there are no intervals that
repeat by themselves, neither by time nor by distance.

`expected_updated_at` guards an edit: if the record changed since it was read, the answer
is `409 stale_update` instead of a lost change. Geofences accept it too.

## Drivers

A driver has a name, license number (unique in the organization), status
(`active`, `inactive`) and availability (`available`, `off_duty`, `on_leave`),
and optionally phone, email, `license_class`, `license_issuing_country` and
`license_expires_on`. Date of birth, home address and scans of documents are
deliberately not collected.

| Method and path | Purpose | Permission |
| --------------- | ------- | ---------- |
| `GET /drivers` | Filters: `status`, `availability`, `license_status`, `q` | `driver:read` |
| `GET /drivers/{id}/overview` | Driver, usual vehicle, current delivery | read permissions of each part |
| `GET /drivers/{id}/activity` | History, newest first | `driver:read`, `history:read` |
| `GET /drivers/{id}/vehicle-history` | Usual vehicles over time | `assignment:read` |
| `PATCH /drivers/{id}/availability` | Change availability only | `driver:availability` |
| `POST /drivers/{id}/deactivate` | Take out of service | `driver:write` |

`license_status` is computed: `expired` after the expiry date, `expiring` within
`license_expiry_warning_days`, `valid`, or `unknown` without a date. Dates are
compared in UTC and the expiry date itself still counts as valid.

A new delivery (`POST /assignments`) is refused with `409` when the driver is
inactive, not `available`, or has an expired license. Drivers without an expiry
date can be assigned, so existing data keeps working. Changing availability does
not interrupt a running delivery.

## Devices

A device is the physical tracker, identified by its serial number. It extends
the credentials described in the README: a credential still belongs to one
vehicle, and additionally remembers the device it was issued to.

### Install a tracker

```bash
DEVICE=$(curl -s -X POST "$API/api/v1/devices" -H "Authorization: Bearer $JWT" \
  -H 'Content-Type: application/json' \
  -d '{"serial_number": "TT-0042", "model": "TT-900"}' | jq -r .id)
# Binds the device and issues its credential, or does neither. The token is shown once.
curl -s -X POST "$API/api/v1/devices/$DEVICE/provision" -H "Authorization: Bearer $JWT" \
  -H 'Content-Type: application/json' -H "Idempotency-Key: $(uuidgen)" \
  -d "{\"vehicle_id\": \"$VEHICLE\", \"expires_in_days\": 90}"
```

Store `credential.token` on the device; it reports with
`X-Device-Token: <token>` as before.

| Method and path | Purpose | Permission |
| --------------- | ------- | ---------- |
| `GET`, `POST /devices` | List (`status`, `vehicle_id`, `bound`, `q`) or register | `device:read` / `device:write` |
| `GET`, `PATCH /devices/{id}` | Details; change label, model, firmware | `device:read` / `device:write` |
| `POST /devices/{id}/provision` | Bind and issue a credential together | `device:write`, `device_credential:manage` |
| `POST /devices/{id}/bind`, `/unbind` | Attach or remove | `device:write` |
| `POST /devices/{id}/disable`, `/enable`, `/retire` | Status | `device:write` |
| `GET`, `POST /devices/{id}/credentials` | List or issue | `device_credential:read` / `device_credential:manage` |
| `GET /devices/{id}/health` | Connectivity and GPS freshness | `device:read` |
| `GET /devices/{id}/activity` | History, newest first | `device:read` |
| `GET /devices/suspicious-activity` | Credentials refused unusually often | `device_credential:read` |

Rotate and revoke single credentials with `/device-credentials/{id}/rotate` and
`/revoke`, as before.

| Action | Credentials of the device | Binding |
| ------ | ------------------------- | ------- |
| `unbind` | revoked | removed |
| `disable` | revoked | kept |
| `enable` | stay revoked; issue a new one | kept |
| `retire` (permanent) | revoked | removed |

Revocation is part of the same transaction and applies to the next request.
To move a device to another vehicle, unbind it and provision it again.
Credentials issued for a vehicle before it had a registered device belong to no
device and are not affected; revoke them individually.

### Health

`connectivity` is derived from the last accepted authentication or stored
position, whichever is later:

| Value | Meaning |
| ----- | ------- |
| `unbound` | Not on a vehicle |
| `never_connected` | Bound, nothing received yet |
| `online` | Heard within `gps_stale_after_seconds` |
| `stale` | Silent for longer than that |
| `offline` | Silent for longer than `device_offline_after_seconds` |

Positions the vehicle sent before this device was fitted are ignored.

### Suspicious activity

Refused uses of a known credential are recorded: wrong secret, revoked or expired
credential, and reports for another vehicle. A credential with at least
`suspicious_auth_failure_threshold` of them in 24 hours is listed with counts by
reason. Attempts with unknown key ids cannot be attributed to an organization and
appear only in the `fleetpulse_device_authentications_total` metric. Repeated
failures are rate limited per key and address, so counts are a lower bound.

## Activity history

The history of a vehicle, driver or device is its audit trail: events on the
resource itself and events that name it, such as a delivery, a pairing or a
credential. It cannot be edited. Credential events and key ids are shown only to
callers with `device_credential:read`.

## Concurrency

Rows are locked in one order: vehicle, driver or device, then dependent rows.
Deactivating, starting maintenance and assigning therefore cannot both succeed for
the same vehicle. Partial unique indexes guarantee one active driver, one device
and one running maintenance per vehicle, whatever the application does.

## Upgrading existing fleets

Vehicles, drivers and credentials work unchanged after the migration. The free
text `vehicles.device_id` is kept and is not turned into registered devices.
Register devices when convenient: register, provision, switch the tracker to the
new token, then revoke the old credential.
