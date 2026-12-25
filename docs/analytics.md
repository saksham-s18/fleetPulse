# Analytics and reports (M10)

Key figures of an organization's fleet, drivers, shipments and routes, computed by
PostgreSQL from what FleetPulse recorded. Nothing is estimated or filled in: a figure
that the data cannot support is `null` with `"status": "insufficient_data"`, not 0.

- [How it works](#how-it-works)
- [API and permissions](#api-and-permissions)
- [Periods and time zones](#periods-and-time-zones)
- [Definitions](#definitions)
- [Current state and history](#current-state-and-history)
- [CSV exports](#csv-exports)
- [Scheduled reports](#scheduled-reports)
- [Cache, limits and performance](#cache-limits-and-performance)
- [Isolation and security](#isolation-and-security)
- [Migration and deployment](#migration-and-deployment)
- [Limitations](#limitations)

## How it works

```mermaid
flowchart LR
  subgraph existing[Recorded by existing processes]
    T[(shipments, vehicles, drivers,<br/>assignments, routes, maintenance)]
    I[(trips, stops, movement,<br/>intelligence events, telemetry)]
    H[(status_changes)]
  end
  T & I & H --> REPO[Analytics repositories<br/>one aggregate query per question]
  REPO --> S[Analytics service<br/>periods, definitions, comparison]
  S <--> C[(Redis, 60 s)]
  S --> API[API: JSON and CSV]
  S --> W[Notification worker:<br/>scheduled reports]
  W --> RR[(report_runs<br/>with the file)]
```

There is no separate warehouse, queue or service. The code is in
`app/repositories/analytics` (SQL), `app/services/analytics` (meaning) and
`app/api/routes/analytics.py` and `reports.py`.

| Figures | Source |
|---|---|
| Vehicle state now | `vehicles`, newest valid position in `gps_telemetry`, `vehicle_movement` |
| Time in service | `vehicles`, `status_changes` |
| Distance, hours, stops | `vehicle_trips`, `vehicle_stops` |
| Outcomes and punctuality | `shipments` (`delivered_at`, deadline), `status_changes` (cancellation, start of transit) |
| Delays, deviations, announced arrivals | `intelligence_events` |
| Who drove what | `vehicle_assignments` |
| Route use | `shipment_route_assignments`, `route_revisions` |

One answer is computed in one `REPEATABLE READ, READ ONLY` transaction, so its
figures agree with each other even while the fleet is moving.

## API and permissions

All endpoints are `GET` under `/api/v1/analytics`, act in the organization selected
for the request (see [`organizations.md`](organizations.md)) and need
`analytics:read` **plus** the permissions in the table. All five organization roles
have these; changing a scheduled report needs `report:manage` (fleet manager, admin,
owner).

| Path | Content | Also needs |
|---|---|---|
| `/overview` | State now, and 17 key figures against the previous period | `vehicle`, `shipment`, `driver`, `route` `:read` |
| `/fleet` | Vehicle states now, use in the period, one row per vehicle | `vehicle:read` |
| `/shipments` | Status now, outcomes, delays, ETA accuracy, transitions | `shipment:read` |
| `/drivers` | Availability and licences now, one row per driver | `driver:read`, `shipment:read` |
| `/routes` | Use, punctuality, deviations, hotspots, one row per route | `route:read`, `shipment:read`, `history:read` |
| `/trends` | Figures per `interval`: `day`, `week` (from Monday) or `month` | as `/overview` |
| `/vehicles/{id}` | One vehicle with its trend | `vehicle:read`, `shipment:read` |
| `/drivers/{id}` | One driver with their trend | `driver:read`, `shipment:read` |
| `/shipments/{id}` | One shipment from creation to delivery | `shipment:read`, `assignment:read` |
| `/exports/{report}` | [CSV](#csv-exports) | those of the same figures |
| `/report-schedules`, `/report-runs` | [Scheduled reports](#scheduled-reports) | – |

Parameters:

- `from`, `to` (local days, both included), `timezone`; see below.
- `compare=true` adds `previous`, the period of the same length just before.
- Filters: `vehicle_id`, `vehicle_type`, `vehicle_status`, `driver_id`, `route_id`.
  An endpoint offers only the filters that all its figures follow. `vehicle_status`
  is the status the vehicle has *now*.
- `/fleet?utilization_below=0.1` lists underutilized vehicles.
- `sort` (a leading `-` is descending), `page`, `page_size` (up to 100) on `/fleet`,
  `/drivers` and `/routes`.

```bash
curl -s "$API/api/v1/analytics/shipments?from=2026-11-01&to=2026-11-30&compare=true" \
  -H "Authorization: Bearer $JWT"
```

A rate always comes with what it was computed from:

```json
{"value": 0.6667, "numerator": 2, "denominator": 3, "status": "ok"}
```

| Status | When |
|---|---|
| 403 | A permission is missing |
| 404 | Not in the caller's organization, or nowhere |
| 422 | Unknown time zone or sort order, future or reversed dates, more than `ANALYTICS_MAX_RANGE_DAYS`, export too large |
| 503 | `database_timeout` or `service_unavailable`; see [limits](#cache-limits-and-performance) |

## Periods and time zones

A period is a number of whole calendar days in one time zone: the `timezone`
parameter, or the organization's setting. Without dates it is the last 30 days
including today. Days are converted to instants once, in the application, so a day
has 23 or 25 hours when the clocks change. An unknown time zone is refused, never
replaced by UTC. The answer repeats the period with its exact boundaries, and
`is_complete: false` while the last day is still running.

The first and last week or month of a trend are cut at the ends of the period.

## Definitions

### Vehicles now

Every vehicle is in exactly one state; the first row that applies decides.

| State | Meaning |
|---|---|
| `out_of_service` | Deactivated (`inactive`) |
| `maintenance` | Status `maintenance` |
| `never_reported` | In service, but never sent a valid position |
| `gps_stale` | The newest position is older than the organization's `gps_stale_after_seconds`. It may be driving or not: nobody knows |
| `moving` | Current position, evaluated as moving |
| `stopped_on_delivery` | Current position, standing still, delivery assigned |
| `idle` | Current position, standing still, nothing assigned. **Only these are idle** |
| `movement_unknown` | Current position, but not evaluated yet |

### Fleet in a period

| Figure | Formula |
|---|---|
| `vehicles_in_service` | Vehicles that were not deactivated at some time in the period. Maintenance counts: a vehicle in the workshop is capacity that was not used |
| `vehicles_used` | Vehicles with at least one trip that started in the period |
| `active_vehicle_rate` | `vehicles_used / vehicles_in_service` |
| `utilization_rate` | Hours of completed trips / hours in service. A vehicle that drives 8 hours of every day has 0.33 |
| `distance_km`, `operating_hours` | Of completed trips. `operating_hours` includes stops on the way |
| `trips_unfinished` | Trips whose end is not known. They are counted here and in nothing else |
| `stopped_hours` | Observed stops of 3 minutes or more during trips. The stop at which a trip ends is parking and not included |
| `stops_not_observed` | Stops inferred across a GPS gap. Their length is unknown, so it is not in `stopped_hours` |
| `active_days` | Local days on which a trip started |

A trip belongs, whole, to the day on which it started.

### Shipments in a period

| Figure | Formula |
|---|---|
| `delivered`, `cancelled` | By the time of the delivery or cancellation, whenever the shipment was created |
| `success_rate` | `delivered / (delivered + cancelled)`. Open shipments are in neither number: they have not succeeded, and not failed either |
| Deadline | `latest_delivery_at`, or `expected_delivery_at` without it |
| `on_time_rate` | Delivered by the deadline / deliveries that had a deadline. `delivered_without_deadline` counts the others |
| `due` | The shipments whose *deadline* is in the period, and what became of them |
| `due.kept_rate` | `on time / (on time + late + overdue)`. Unlike `on_time_rate` it contains shipments that never arrived, so it cannot look good because late ones are still open |
| `hours_to_delivery` | Creation to delivery: mean, median, 90th percentile |
| `transit_hours` | Last start of transit to delivery, where the start was recorded |
| `minutes_past_deadline` | Negative means early |
| `eta_accuracy` | The arrival time that was announced 60 minutes before the delivery, against the actual one. `bias_minutes` above 0: arrived later than announced |
| `became_delayed` etc. | Shipments (not events) that entered the status in the period |
| `transitions` | Recorded status changes, from and to |

A shipment is counted under the vehicle, driver and route it had *last*.

### Drivers in a period

A driver is judged only by what they could influence. A delivery counts as on time or
late for a driver if it had a deadline, that driver alone had the shipment, and they
got it before the deadline. All others are `not_attributable`: visible, but not part
of `on_time_rate`. Below `ANALYTICS_MIN_SAMPLE_SIZE` (5) such deliveries there are
counts, but no rate. The same minimum applies to routes.

`on_time_rate` says how often a driver's deliveries were on time. It does not say
why: traffic, loading and planning are not recorded. There is deliberately no
combined score and no ranking, and there are no safety figures, because nothing that
FleetPulse records measures driving behaviour.

### Routes in a period

Deliveries count for the route the shipment was assigned last. `planned_trip_hours`
comes from the route plan, `average_trip_hours` from completed trips.
`deviations` are recorded deviation events. Hotspots are cells of 0.01° (about 1 km)
with at least 3 prolonged stops or deviations; at most 20 are returned.

## Current state and history

`now` is the state at the time of the request. It does not depend on the period.
Everything under `current` and `previous` is what happened in the period, whatever
the status became later.

Status columns hold only the present. History comes from `status_changes`, where every
change of a shipment's or vehicle's status is recorded in the same transaction as the
change. For the time before the upgrade the migration filled it from the audit log, as
far as that reaches (`backfilled = true`). Where it does not reach:

| Missing | Effect |
|---|---|
| When a shipment was cancelled | It is in no period. `cancellations_without_date` says how many there are |
| When transit started | The shipment is not in `transit_hours`; `sample` says how many are |
| Earlier vehicle status changes | The vehicle is taken to have been, before its first known change, what that change says it was; without any change, what it is now |
| Steps of one shipment | `history_is_complete: false` in `/shipments/{id}` |

Creation and delivery times were always recorded, so they are complete.

## CSV exports

`GET /api/v1/analytics/exports/{report}` with the same period and filters:

| Report | One row per |
|---|---|
| `fleet_utilization` | Vehicle that was in service or used |
| `driver_performance` | Driver |
| `shipment_delivery` | Shipment delivered or cancelled in the period |
| `delay_analysis` | Shipment delivered late in the period, or due in it and still open |
| `route_performance` | Route |

- UTF-8, RFC 4180 quoting, header row. Missing values are empty, not 0. Times are in the
  report's time zone and carry their UTC offset.
- Text that a spreadsheet would run as a formula (`=`, `+`, `-`, `@` and their
  full-width forms, tab, line break) starts with an apostrophe.
- A report with more than `ANALYTICS_EXPORT_MAX_ROWS` rows is refused with 422. It is
  never cut off silently.
- Downloads are attachments, are not cached (`no-store`) and are recorded in the audit
  log with report, period, filters and number of rows.

## Scheduled reports

A schedule produces one of these files every day, week or month at a local hour, for the
complete day, week (Monday to Sunday) or month before. The notification worker does the
work; without it, nothing is produced.

```bash
curl -s -X POST "$API/api/v1/analytics/report-schedules" -H "Authorization: Bearer $JWT" \
  -H 'Content-Type: application/json' -d '{"name": "Weekly delays",
    "report": "delay_analysis", "frequency": "weekly", "hour": 6,
    "recipient_ids": ["<user id>"], "enabled": true}'
```

| Method and path | Purpose | Permission |
|---|---|---|
| `GET`, `POST /report-schedules` | List, create | `analytics:read`, `report:manage` |
| `GET`, `PATCH`, `DELETE /report-schedules/{id}` | Read, change or switch on and off, delete with its files | `analytics:read`, `report:manage` |
| `GET /report-runs` | Runs, newest first; filters `schedule_id`, `status` | `analytics:read` |
| `GET /report-runs/{id}/download` | The file as it was produced | those of the report |

**Off by default.** A schedule is created disabled and without e-mail.

**Recipients** are members who may read the report. That is checked when they are chosen
and again whenever it is produced: a removed or deactivated member, or one whose role no
longer allows it, is told nothing. They get a notification in the app, unless their
preference for the category `report` says otherwise.

**E-mail** is sent only if all of these agree: the schedule (`"email": true`), the
deployment (`EMAIL_PROVIDER`) and the recipient, whose preference for `report` must
include e-mail from severity `info` (by default people get e-mail for critical events
only). The e-mail says that the report is ready. It contains no figures and no
attachment.

**Reliability.**

- One row per schedule and period, by a unique constraint: any number of workers may find
  the same report due.
- A run is claimed with a lease (`REPORT_LEASE_SECONDS`). If its worker dies, another takes
  over; the first can then no longer record a result.
- File, result and notifications are committed together. A report is announced if and only
  if it can be downloaded.
- Failures are retried with doubling pauses, `REPORT_MAX_ATTEMPTS` times in all. Then the
  run is `failed`, `last_error` holds a code
  ([runbook](runbooks.md#runbook-scheduled-reports-failing-or-late)) and the recipients are
  told.
- After an outage only the latest period is produced. Older ones, and failed ones, are
  available from `/exports`.
- Files are stored compressed in PostgreSQL and deleted after `REPORT_RETENTION_DAYS`.

An organization may have `REPORT_MAX_SCHEDULES_PER_ORGANIZATION` schedules.

## Cache, limits and performance

| Setting | Default | Effect |
|---|---|---|
| `ANALYTICS_MAX_RANGE_DAYS` | 366 | Longest period |
| `ANALYTICS_STATEMENT_TIMEOUT_MS` | 10000 | Each analytics statement is cancelled after this time |
| `ANALYTICS_MAX_CONCURRENT` | 3 | Answers computed at once per API process. Others wait *without* a database connection |
| `ANALYTICS_QUEUE_TIMEOUT_SECONDS` | 10 | Then they get 503 with `Retry-After` |
| `ANALYTICS_CACHE_TTL_SECONDS` | 60 | How long an answer is reused; 0 switches the cache off |
| `ANALYTICS_EXPORT_MAX_ROWS` | 50000 | Longest CSV file |

**Cache.** Answers (not CSV files, and not `/shipments/{id}`) are kept in Redis. The key
contains the organization, all parameters and the organization's settings, so a changed
setting applies at once. New data shows after at most the TTL; `cached` and
`generated_at` tell what you are looking at. There is no invalidation by event: at one
position per vehicle every few seconds it would empty the cache constantly. Permissions
are checked before the cache is read. Without Redis every answer is computed.

**Monitoring.** `fleetpulse_analytics_query_seconds` (by `report` and `outcome`),
`fleetpulse_analytics_cache_total`, `fleetpulse_analytics_exports_total`,
`fleetpulse_report_runs_total` and `fleetpulse_report_oldest_due_seconds`; dashboard row
*Analytics and reports*; alerts and what to do:
[slow or refused](runbooks.md#runbook-analytics-slow-or-refused),
[scheduled reports](runbooks.md#runbook-scheduled-reports-failing-or-late). No metric has an
organization, user or vehicle as a label.

**Measured** on 24 December 2026 with `tests/integration/analytics_load.py`: PostgreSQL 16
with default settings in a container limited to 1 GB of memory, on a workstation. The
large organization has 200,000 shipments in one year, 1,000 vehicles and 200,000
positions; four small ones with 5,000 shipments each share the database (1 GB in all).
Medians of 3 runs in milliseconds, without the cache, with the previous period:

| Answer | Large, 30 days | Large, 365 days | Small, 30 days | Small, 365 days |
|---|---:|---:|---:|---:|
| overview | 1989 | 7265 | 220 | 464 |
| fleet | 392 | 1682 | 75 | 98 |
| shipments | 892 | 3738 | 104 | 236 |
| drivers | 750 | 5011 | 122 | 232 |
| routes | 1100 | 4957 | 80 | 357 |
| trends (days) | 444 | 1655 | 82 | 295 |
| CSV of all closed shipments | 1044 (15,722 rows) | 8987 (198,923 rows; above the default limit) | 93 | 340 |

The slowest single statement took 3.0 s of the 10 s allowed. The plans show work
in proportion to the shipments and trips of the period, and no further index would avoid
it. An organization several times larger should ask for shorter periods, or the timeout
must be raised. The number of statements does not depend on the amount of data
(`tests/integration/test_analytics_performance.py`).

## Isolation and security

- The organization comes from the caller's membership, never from a parameter. Every
  query names it explicitly, in addition to the filter that the ORM adds to every
  tenant-owned table.
- A filter for another organization's vehicle, driver or route finds nothing; a report
  about it is 404, the same as for an id that does not exist.
- Membership and organization status are checked on every request, before the cache. A
  removed member or a suspended organization gets nothing, cached or not.
- Suspicious use of credentials and audit events are not part of any report or export.
- Files contain names of drivers, vehicles and shipments. Whoever downloads one takes them
  out of the reach of permissions; that is why each download is audited.

## Migration and deployment

Revision `b7e2f4a90c13` adds `status_changes`, `report_schedules`, `report_recipients`,
`report_runs` and two indexes on `shipments`. It changes no existing row.

- Building the indexes blocks writes to `shipments` for as long as reading the table once
  takes. On a large table create them before, with `CREATE INDEX CONCURRENTLY` under the
  names given in the migration; the upgrade keeps them.
- Pods of the previous version record no status changes. Those made through them during a
  rolling deployment are missing from the history.
- Going back is refused while there is recorded history, a schedule or a notification that
  the previous schema cannot hold. Roll back the application only: the previous version
  works on the new schema.
- Deploy the notification worker if you want scheduled reports. No new process, queue or
  service is needed.

## Limitations

- **No engine data.** Idling, fuel, load, harsh braking and driving hours in the legal sense
  are not recorded and therefore not reported. `stopped_hours` says nothing about the engine.
- **No reasons.** FleetPulse records that a delivery was late, not why.
- Distance and hours are as good as the positions: a trip without GPS does not exist here.
- `vehicle_status` and `vehicle_type` filter by what the vehicle is now, also for past
  periods.
- Times of cancellation, transit and vehicle status before the upgrade are known only as far
  as the audit log reaches.
- Reports are in English. After a change of the organization's time zone, the next run of a
  schedule may still come at the old hour.
- A scheduled report is not produced again when data is corrected later; export it instead.
