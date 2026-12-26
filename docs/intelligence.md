# Shipment intelligence (Milestone 5)

FleetPulse derives, from the GPS stream it already ingests:

- **route progress** along a versioned route plan;
- an **explainable ETA** with a confidence level;
- a **delivery-window classification** (on time, at risk, delayed, severely
  delayed, delivered, unknown) with hysteresis;
- **route deviation** and rejoin events;
- **trips and stops**, including prolonged stops;
- a durable, deduplicated **intelligence event log**, and alerts for delays and
  prolonged stops.

Everything is deterministic: the same GPS events in the same order produce the
same rows, ids, events and alerts. No external routing or traffic API is
called, so there is no paid dependency.

This document records what the code does. The verification status is in the
[final section](#verification-status-and-limitations); none of it was run
against a production cluster.

Contents:

- [Architecture](#architecture)
- [Domain model](#domain-model)
- [Routes](#routes)
- [ETA](#eta)
- [Delivery windows and delay classification](#delivery-windows-and-delay-classification)
- [Movement: trips and stops](#movement-trips-and-stops)
- [Route deviation](#route-deviation)
- [Intelligence events](#intelligence-events)
- [Alerts](#alerts)
- [API](#api)
- [Configuration](#configuration)
- [Scenario simulator](#scenario-simulator)
- [Observability](#observability)
- [Testing](#testing)
- [Deployment](#deployment)
- [Verification status and limitations](#verification-status-and-limitations)

---

## Architecture

```text
device ──POST /api/v1/locations──▶ API ──▶ Kafka fleet.gps.events (key = vehicle id)
                                             │
                     ┌───────────────────────┴───────────────────────┐
                     ▼                                               ▼
              GPS worker (persist)                      evaluation worker (one event at a time)
                                                          1. geofences
                                                          2. route deviation
                                                          3. intelligence engine  ◀── new
                                                               │ one PostgreSQL transaction
                                                               ▼
                         vehicle_movement · vehicle_trips · vehicle_stops
                         shipment_intelligence · intelligence_events · alerts

alert monitor cycle: inactivity check ──▶ intelligence sweep (quiet shipments, SKIP LOCKED)
shipment PATCH status=delivered|cancelled ──▶ close_shipment_intelligence (same transaction)
```

- **No new consumer.** The engine is the third stage of the existing
  evaluation worker. It reuses that worker's consumer group, retries,
  dead-letter queue and manual offsets. Each stage commits its own transaction.
  When a later stage fails, the whole event is retried. That is safe because
  every stage is idempotent.
- **Ordering.** Kafka orders per partition and the key is the vehicle id, so
  one vehicle's events arrive in order. Re-deliveries and late events are
  detected anyway: see the watermark below.
- **At least once, never exactly once.** Duplicates are absorbed by row
  watermarks and deterministic dedupe keys. They are not prevented upstream.

### One evaluation (`app/services/intelligence/engine.py`)

All of this runs in one transaction per GPS event:

1. **Lock the vehicle's movement row.** It is created on first use with
   `INSERT ... SELECT FROM vehicles ... ON CONFLICT DO NOTHING`; an unknown
   vehicle is reported as `unknown_vehicle`.
2. **Watermark check.** The row's `(last_recorded_at, last_event_id)` gives
   `duplicate` (the same event again) or `out_of_order` (older than what was
   applied). Both are acknowledged without changes.
3. **Movement state machine** (`movement.py`, a pure function). It returns a
   new snapshot plus transitions: trip and stop started or completed, and
   prolonged stop. They are persisted with deterministic uuid5 ids, written
   as events, and turned into `PROLONGED_STOP` alerts where needed. An
   implausible jump returns `implausible`; the watermark still advances.
4. **Shipment attribution.**
   - The assignment active at `recorded_at` wins.
   - Otherwise a device-declared `shipment_id` is accepted only if that
     shipment's current active assignment is this vehicle. This covers
     store-and-forward devices that upload after the assignment ended; it
     cannot be used to claim someone else's shipment.
   - Only `in_transit` shipments are evaluated.
5. **Shipment intelligence.** The engine locks the shipment's intelligence
   row, projects the position onto the route, estimates and stabilises the
   ETA, classifies the delay, and applies alert and event changes.

Lock order is always movement → shipment intelligence. The sweeper takes only
shipment rows, with `SKIP LOCKED`, so it never waits on the worker or
deadlocks with it.

The evaluation clock (`as_of`) is the event's `recorded_at`, so replaying
history gives the same answers. The sweeper uses the wall clock.

### Pure core

The decision logic has no I/O and is unit-tested exhaustively:

| Module | Responsibility |
|---|---|
| `route_geometry.py` | Polyline validation, projection, along/remaining distance. Deterministic tie-break on self-overlapping routes. |
| `route_provider.py` | `RouteProvider` interface, `StraightLineRouteProvider`, supplied-geometry plans. |
| `eta.py` | ETA estimate, confidence, factors, stabilisation. |
| `delay.py` | Delivery-window classification with hysteresis. |
| `movement.py` | Movement state machine: moving, stationary, unknown; trips; stops; implausible-jump rejection. |
| `events.py` | Event types and versioned, strict payload schemas. |
| `config.py` | `IntelligenceConfig.from_settings`. |

---

## Domain model

Migration `d2e8b4f61a93` (revises `c3f7a9e2d415`) is additive.

| Table | Purpose |
|---|---|
| `routes` | A named, reusable route. |
| `route_revisions` | An immutable plan: stops, geometry, distance, duration, provider. A change creates a new revision. |
| `shipment_route_assignments` | Which revision a shipment follows. History is kept; at most one active row per shipment (partial unique index). |
| `shipment_intelligence` | Current ETA, delay status, route progress and last position per shipment. |
| `vehicle_movement` | Per-vehicle movement snapshot and the watermark. |
| `vehicle_trips` | Trips; at most one active per vehicle (partial unique index). |
| `vehicle_stops` | Stops; at most one active per vehicle (partial unique index). |
| `intelligence_events` | Durable event log and outbox (`dedupe_key` unique, `published_at`, `publish_attempts`). |

Changes to existing tables:

- **`shipments`** gains:
  - `earliest_delivery_at`, `latest_delivery_at` and `delivered_at`;
  - CHECK `delivery_window_order`, added `NOT VALID` and then validated;
  - a backfill of `delivered_at` from `updated_at` for shipments that were
    already delivered.
- **`alerts`** accepts `SHIPMENT_DELAY` and `PROLONGED_STOP`, with partial
  unique indexes allowing one unresolved delay alert per shipment and one
  unresolved prolonged-stop alert per vehicle.

The downgrade refuses to run (`RuntimeError`) while alerts of the new types
exist, instead of silently deleting them.

---

## Routes

- A route plan has 2–100 stops (origin first, destination last) and an
  optional `geometry` of at most 10,000 points.
- **Without geometry**, the provider builds a straight-line path through the
  stops (`StraightLineRouteProvider`). The duration comes from
  `INTELLIGENCE_PLANNING_SPEED_KMPH`.
- **With geometry**, the path must pass within 1 km of every stop. Its distance
  is measured, and its provider is recorded as `supplied`.
- Revisions are immutable and cached in memory by id.
  `POST /routes/{id}/revisions` adds a new one; existing assignments keep
  their revision until a shipment is re-assigned. With `based_on_revision` it is refused
  (`409 stale_update`) when somebody else has added one in the meantime.
- A route that a shipment ever used cannot be deleted, only deactivated.
- **Vehicles follow a route through the shipment they carry.** `GET /routes/{id}/shipments`
  lists who did, with which revision and when.
- **Planned and actual.** `GET /shipments/{id}/locations/history` is the way actually
  driven: positions that name the shipment, and positions without a shipment that its
  assigned vehicle reported while the shipment was in transit.

Route resolution for a shipment (`RouteResolver.for_shipment`):

1. The active assignment's revision path (`route_kind: planned_route`).
2. Otherwise a straight line from the shipment's origin to its destination
   (`route_kind: straight_line`).

**Projection.** The position is projected onto the nearest segment. On a
route that passes the same place twice, the previous projection is used as a
hint, so the vehicle does not jump to the wrong pass. The hint applies only
when the vehicle, revision and route kind are unchanged.

---

## ETA

```text
ETA = start time + remaining distance / expected speed
```

The full rule set is in the docstring of `app/services/intelligence/eta.py`.
In short:

- **Remaining distance** is the distance along the route from the projected
  position. For a straight-line route it is multiplied by 1.25 to allow for
  roads not being straight.
- **Expected speed** blends the smoothed observed *moving* speed (70%) with
  the planned speed. With fewer than 3 samples the observed share shrinks.
  The result is clamped to `[INTELLIGENCE_ETA_MIN_SPEED_KMPH,
  INTELLIGENCE_ETA_MAX_SPEED_KMPH]`.
- **A stopped vehicle** is assumed to resume at cruising speed now. It is not
  treated as "never arriving".
- **Start time** is the position time while GPS is fresh, and *now*
  afterwards.
- **Confidence** starts at `high` and is lowered by each weakness:
  - `medium` for a straight-line route, few samples, or a stopped vehicle;
  - `low` for the default speed or GPS older than
    `INTELLIGENCE_ETA_FRESH_SECONDS`;
  - `unknown`, with no ETA, for GPS older than `INTELLIGENCE_ETA_STALE_SECONDS`.
- **Explanation.** Every rule that fired is listed in `eta.explanation.factors`
  as `{code, detail}`.
- **Stability.** Changes under 60 s are absorbed (deadband). An
  `shipment.eta.updated` event is written only when the ETA moves by at least
  `INTELLIGENCE_ETA_CHANGE_EVENT_SECONDS` from the last published value
  (`published_eta_at`), or its confidence changes.
- **Accuracy.** When a shipment is delivered, the absolute error of its last
  ETA is observed in `fleetpulse_intelligence_eta_error_seconds`.

---

## Delivery windows and delay classification

A shipment's deadline is `latest_delivery_at` when it is set, and
`expected_delivery_at` otherwise. `earliest_delivery_at` only adds an
`early_arrival` reason. The window must be ordered
(earliest ≤ expected ≤ latest): the API returns 422 on create and 400 on a
PATCH that would break it, and the database CHECK enforces it too.

The rules are in the docstring of `app/services/intelligence/delay.py`:

| Status | Rule |
|---|---|
| `delivered` | The shipment was delivered. The delay at delivery is reported. |
| `delayed` / `severely_delayed` | The deadline has passed. This needs no GPS, so a silent vehicle cannot hide a missed deadline. |
| `unknown` | There is no deadline, or no ETA of known confidence. An existing alert is left untouched. |
| `severely_delayed` | ETA is later than the deadline by more than `INTELLIGENCE_SEVERE_DELAY_SECONDS`. |
| `delayed` | ETA is later than the deadline. |
| `at_risk` | ETA is within `INTELLIGENCE_AT_RISK_MARGIN_SECONDS` before the deadline. |
| `on_time` | Otherwise. |

**Hysteresis.** Getting worse is reported at once. Getting better requires
the delay to improve by `INTELLIGENCE_DELAY_HYSTERESIS_SECONDS` beyond the
threshold, so an ETA hovering on a boundary produces one transition, not a
stream.

**Quiet shipments.** The sweep in the alert monitor cycle re-evaluates
assigned or in-transit shipments that have a deadline but no recent GPS or
evaluation. This is how a shipment whose vehicle went silent still becomes
`delayed` once its deadline passes.

**Delivery and cancellation.** These are handled in the same transaction as
the status change:

- **Delivered:** status `delivered`, `delivered_at` set, the delay alert
  resolved, and the ETA error observed.
- **Cancelled:** the delay alert is resolved with the note "the shipment was
  cancelled".

---

## Movement: trips and stops

The state machine is `movement.py`; its docstring gives the exact rules.

- **Stationary** means a speed below `INTELLIGENCE_MOVING_SPEED_KMPH` *and*
  a position within `INTELLIGENCE_STATIONARY_RADIUS_METERS` of where the
  vehicle came to rest. Creeping in traffic is not a stop.
- **A stop** is a rest of at least `INTELLIGENCE_STOP_MIN_SECONDS`.
- **A prolonged stop** is a rest of at least
  `INTELLIGENCE_PROLONGED_STOP_SECONDS`. It raises one event and one
  `PROLONGED_STOP` alert, which is resolved when the stop ends.
- **A trip starts** after two moving fixes covering at least 200 m.
- **A trip ends** on arrival (within `INTELLIGENCE_ARRIVAL_RADIUS_METERS` of
  the shipment destination, reason `arrived`) or after
  `INTELLIGENCE_TRIP_END_STOP_SECONDS` at rest (reason `parked`).
- **Silence never ends a trip.** A gap longer than
  `INTELLIGENCE_MAX_GAP_SECONDS` followed by a fix at the same place is
  inferred to be a stop (`gap_inferred: true`). A gap followed by a fix
  elsewhere is treated as driving.
- **Implausible jumps** imply more than `min(250, GPS_MAX_SPEED_KMH)` km/h.
  Such a fix is held back until a later fix confirms the new position.
- **Deterministic ids.** Trip and stop ids are
  `uuid5(kind, vehicle, started_at)`, so reprocessing reproduces the same
  rows. If a stale active row is found when a new trip or stop starts, it is
  closed with the reason `superseded`.

---

## Route deviation

The existing evaluator (`app/services/route_deviation.py`) is unchanged in
behaviour, with these additions:

- It now measures against the shipment's planned route revision when one is
  assigned, instead of always using the straight line.
- The hysteresis is unchanged: the threshold, consecutive events, and a clear
  ratio.
- Alert details now include `route_kind` and `route_revision_id`.
- It writes `vehicle.route_deviation` when it raises an alert and
  `vehicle.route_rejoined` when it resolves one, keyed by the GPS event id.

---

## Intelligence events

`intelligence_events` is the durable, deduplicated event log
(`app/services/intelligence/events.py`). Every row has:

| Field | Meaning |
|---|---|
| `event_type` | One of the types below. |
| `schema_version` | Currently `"1"`. A payload change that breaks consumers increments it. |
| `dedupe_key` | Unique. A retried event writes nothing new. |
| `occurred_at` | Event time: the GPS `recorded_at` or the transition time, not the processing time. |
| `vehicle_id`, `shipment_id` | Either may be null. |
| `correlation_id` | The triggering GPS `event_id`, `sweep:<time>` for the sweeper, or `shipment-status:<shipment>:<status>` for a delivery or cancellation. |
| `payload` | Validated against a strict schema (`extra="forbid"`). |

| Type | Payload | Dedupe key |
|---|---|---|
| `shipment.eta.updated` | `EtaUpdated` | `eta:{shipment}:{correlation}` |
| `shipment.at_risk` | `DelayChanged` | `delay:{shipment}:{status}:{correlation}` |
| `shipment.delayed` | `DelayChanged` | same |
| `shipment.severely_delayed` | `DelayChanged` | same |
| `shipment.delay_recovered` | `DelayChanged` | same (improvement from at_risk or worse) |
| `vehicle.route_deviation` | `RouteDeviation` | `deviation:{vehicle}:{shipment}:{gps event}` |
| `vehicle.route_rejoined` | `RouteRejoined` | `rejoin:{vehicle}:{shipment}:{gps event}` |
| `vehicle.trip_started` | `TripStarted` | `trip_started:{trip}` |
| `vehicle.trip_completed` | `TripCompleted` | `trip_completed:{trip}` |
| `vehicle.stop_started` | `StopStarted` | `stop_started:{stop}` |
| `vehicle.prolonged_stop` | `ProlongedStop` | `prolonged_stop:{stop}` |
| `vehicle.stop_completed` | `StopCompleted` | `stop_completed:{stop}` |
| `vehicle.geofence_entered`, `vehicle.geofence_left` | `GeofenceCrossed` | `geofence:{geofence}:{vehicle}:{enter or exit}:{gps event}` |

To get the JSON Schema of a payload:

```python
from app.services.intelligence.events import EventType, payload_schema

payload_schema(EventType.DELAYED)
```

**Ordering.** Events of one vehicle are written in GPS order, because one
partition is consumed one event at a time. Read them in order with
`ORDER BY occurred_at, created_at`. There is no global order across vehicles.

**Delivery to other systems.** The table is an outbox: `published_at` and
`publish_attempts` are there for a relay. The relay that would publish to a
Kafka topic (`fleet.intelligence.events`) is **not implemented**. It needs a
new producer role and ACL in the secure cluster. Until it exists, consumers
read the API.

---

## Alerts

| Alert | Raised | Severity | Resolved |
|---|---|---|---|
| `SHIPMENT_DELAY` | The status worsens to `delayed`, or to `at_risk` if `INTELLIGENCE_AT_RISK_ALERTS_ENABLED=true`. | `WARNING` | Recovery to `on_time` (or `at_risk` when at-risk alerts are off), delivery or cancellation. |
| | The status worsens to `severely_delayed`. | `CRITICAL`; an open alert is escalated in place with a transition note | |
| `PROLONGED_STOP` | A stop becomes prolonged. | `WARNING` | The stop completes. |
| `ROUTE_DEVIATION` | Unchanged from M3. | | |

There is no alert storm:

- At most one unresolved alert of each kind exists per shipment or vehicle,
  enforced by partial unique indexes.
- Alerts change only on a status *change*, not on every evaluation.
- `unknown` never resolves or raises an alert.
- An operator who resolves a delay alert is not re-alerted until the status
  changes again.

A shipment without a vehicle gets its status and events, but no alert,
because alerts are attached to a vehicle.

---

## API

All endpoints are under `/api/v1`. They need a bearer token, return the
standard error envelope, and paginate with `page` and `page_size`.

| Method and path | Permission | Notes |
|---|---|---|
| `POST /routes` | `route:write` | Supports `Idempotency-Key`. Audited (`route.create`). |
| `GET /routes`, `GET /routes/{id}` | `route:read` | Filters `is_active`, `q` (part of the name). With distance, duration and number of stops; one route also with its current revision. |
| `PATCH /routes/{id}` | `route:write` | Name or active flag. Audited. |
| `DELETE /routes/{id}` | `route:write` | Only if no shipment ever used it, otherwise 409. Audited. |
| `GET /routes/{id}/shipments` | `route:read`, `shipment:read`, `vehicle:read` | Who follows or followed it; `active` filters. |
| `POST /routes/{id}/revisions` | `route:write` | New immutable revision. Audited. |
| `GET /routes/{id}/revisions/{revision}` | `route:read` | |
| `PUT /shipments/{id}/route` | `shipment:write` | Assign a revision; the same revision again is a no-op. Returns 409 when the shipment is delivered or cancelled, or the route is inactive. Audited. |
| `DELETE /shipments/{id}/route` | `shipment:write` | Unassign. Audited. |
| `GET /shipments/{id}/route`, `GET /shipments/{id}/route-history` | `shipment:read` | |
| `GET /shipments/{id}/intelligence` | `shipment:read` | ETA, delay and progress, each with its explanation. |
| `GET /shipments/{id}/intelligence/events` | `shipment:read` | Optional `event_type` filter. |
| `GET /vehicles/{id}/intelligence` | `location:read` | Movement state, active trip and active stop. |
| `GET /vehicles/{id}/intelligence/events` | `history:read` | Device, credential, maintenance and driver events only with the permission to read those. |
| `GET /vehicles/{id}/trips`, `GET /vehicles/{id}/stops` | `history:read` | |
| `GET /trips/{id}` | `history:read` | Includes the trip's stops. |

- **Roles.** `viewer` has `route:read`; `fleet_admin` has `route:write`.
  Objects of another organization answer 404, like unknown ones
  (see [`organizations.md`](organizations.md)).
- **Shipment fields.** Shipments accept `earliest_delivery_at` and
  `latest_delivery_at` on create and PATCH, and return them with
  `delivered_at`.
- **OpenAPI.** The full schema is at `/openapi.json`.

---

## Configuration

Every setting has a safe default and is listed in `.env.example` under
"Shipment intelligence". Invalid combinations stop the process at start-up
with `invalid INTELLIGENCE_* settings`, for example `ETA_MIN > ETA_MAX`, or a
prolonged stop shorter than a stop.

| Setting | Default | Meaning |
|---|---|---|
| `INTELLIGENCE_ENABLED` | `true` | Run the engine stage in the evaluation worker. |
| `INTELLIGENCE_PLANNING_SPEED_KMPH` | `50` | Planned speed when a route has no duration; also the default ETA speed. |
| `INTELLIGENCE_ETA_MIN_SPEED_KMPH` / `_MAX_SPEED_KMPH` | `10` / `110` | Clamp on the expected speed. |
| `INTELLIGENCE_ETA_FRESH_SECONDS` | `300` | GPS older than this lowers confidence. |
| `INTELLIGENCE_ETA_STALE_SECONDS` | `1800` | GPS older than this gives no ETA. |
| `INTELLIGENCE_ETA_CHANGE_EVENT_SECONDS` | `300` | Minimum ETA move for an `eta.updated` event. |
| `INTELLIGENCE_AT_RISK_MARGIN_SECONDS` | `900` | Width of the at-risk band before the deadline. |
| `INTELLIGENCE_SEVERE_DELAY_SECONDS` | `3600` | Boundary between delayed and severely delayed. |
| `INTELLIGENCE_DELAY_HYSTERESIS_SECONDS` | `300` | Improvement required to step back. |
| `INTELLIGENCE_AT_RISK_ALERTS_ENABLED` | `false` | Also alert on at-risk. |
| `INTELLIGENCE_MOVING_SPEED_KMPH` | `5` | Moving or stationary speed boundary. |
| `INTELLIGENCE_STATIONARY_RADIUS_METERS` | `75` | Rest radius. |
| `INTELLIGENCE_STOP_MIN_SECONDS` | `180` | Minimum stop. |
| `INTELLIGENCE_PROLONGED_STOP_SECONDS` | `1200` | Prolonged stop. |
| `INTELLIGENCE_TRIP_END_STOP_SECONDS` | `3600` | A rest this long ends a trip. |
| `INTELLIGENCE_MAX_GAP_SECONDS` | `900` | Silence longer than this is a gap. |
| `INTELLIGENCE_ARRIVAL_RADIUS_METERS` | `250` | Arrival at the destination. |
| `INTELLIGENCE_SWEEP_ENABLED` | `true` | Sweep quiet shipments in the alert monitor cycle. |
| `INTELLIGENCE_SWEEP_BATCH_SIZE` | `500` | Shipments per sweep cycle. |

---

## Scenario simulator

`simulator/scenario_cli.py` drives deterministic journeys **through the real
API**. It creates vehicles, drivers, routes, shipments and assignments with
API calls, publishes GPS through `POST /api/v1/locations`, and delivers through
the status endpoint. It never writes to PostgreSQL or Redis directly.

```powershell
$env:FLEETPULSE_TOKEN = "<a fleet_admin access token>"
python -m simulator.scenario_cli list
python -m simulator.scenario_cli run --scenario all --seed 7 --dry-run   # print the plan only
python -m simulator.scenario_cli run --scenario all --seed 7 --manifest demo-manifest.json
python -m simulator.scenario_cli verify --manifest demo-manifest.json --include-monitor
python -m simulator.scenario_cli cleanup --manifest demo-manifest.json
```

| Scenario | Expected outcome |
|---|---|
| `normal_delivery` | On time; one trip, completed on arrival. |
| `at_risk` | `at_risk`. |
| `delayed` | `delayed`; `SHIPMENT_DELAY` warning. |
| `severe_delay` | `severely_delayed`; critical alert. |
| `deviation` | `vehicle.route_deviation`; `ROUTE_DEVIATION` alert. |
| `rejoin` | Deviation, then `vehicle.route_rejoined`. |
| `long_stop` | `vehicle.prolonged_stop`; `PROLONGED_STOP` alert. |
| `inactivity` | Vehicle goes silent; `VEHICLE_INACTIVE` (needs the alert monitor running). |
| `gps_interruption` | Gap inferred as a stop; the trip does not end. |
| `gps_recovery` | Gap while driving; the trip continues after recovery. |
| `completed_delivery` | Delivered; the alert is resolved and `delivered_at` set. |
| `multi_vehicle` | `--fleet-size` concurrent vehicles of mixed scenarios. |

How the simulator stays separate from real data:

- **Demo marking.** Objects are named `DEMO-<run>-NNN`, and route names begin
  with `DEMO`.
- **Back-filled history.** Timelines are anchored to "now" and back-filled,
  so a run completes in seconds. Event ids are uuid5 values derived from the
  run, so a re-send is deduplicated.
- **The manifest** records every created id. `cleanup` uses only the API: it
  cancels open shipments, ends assignments, deactivates routes, and sets
  vehicles and drivers inactive. Nothing is deleted, so audit history is
  kept.
- **No fake data.** Every intelligence row comes from the real pipeline.

---

## Observability

**Metrics:**

| Metric | Labels | Meaning |
|---|---|---|
| `fleetpulse_intelligence_evaluations_total` | `outcome` | Evaluations by outcome: disabled, unknown_vehicle, duplicate, out_of_order, implausible, applied. |
| `fleetpulse_intelligence_evaluation_seconds` | `stage` | Duration histogram. |
| `fleetpulse_intelligence_events_total` | `type` | Events written. Deduplicated writes are not counted. |
| `fleetpulse_intelligence_delay_transitions_total` | `status` | Delay status transitions. |
| `fleetpulse_intelligence_eta_error_seconds` | | ETA error at delivery (histogram). |
| `fleetpulse_intelligence_sweep_shipments_total` | `result` | Sweep results: changed, unchanged, skipped_locked. |

All labels are bounded; ids are never labels.

**Dashboard.** "Shipment intelligence" row in
`ops/grafana/dashboards/fleetpulse-operations.json`.

**Alert rules.** Group `fleetpulse-intelligence` in
`ops/prometheus/rules.yml`:

- `FleetPulseIntelligenceNotEvaluating`
- `FleetPulseIntelligenceEvaluationSlow`
- `FleetPulseImplausibleGpsSpike`
- `FleetPulseTripDetectionSilent`
- `FleetPulseDeviationAlertStorm`
- `FleetPulseSevereDelaysSurging`
- `FleetPulseIntelligenceSweepContended`
- `FleetPulseEtaAccuracyDegraded`

**Runbooks** in [`docs/runbooks.md`](runbooks.md):

- ETA calculation failing
- excessive deviation alerts
- stale or implausible GPS
- intelligence consumer lag
- trip detection malfunction
- alert generation failure or delay surge

**Logs.** Logs and events carry the GPS `event_id` as their correlation id.

---

## Testing

| Suite | What it covers | Needs |
|---|---|---|
| `tests/test_intelligence_core.py` | Geometry, ETA, delay, movement: boundaries, hysteresis, determinism, implausible jumps. | Nothing |
| `tests/test_intelligence_wiring.py` | Snapshot round trip, ids, payload schemas, settings mapping and rejection, window validation, route schemas. | Nothing |
| `tests/test_simulator_scenarios.py` | All 12 scenarios replayed through the pure core reach their documented outcome. Also determinism, and the runner against a fake API. | Nothing |
| `tests/test_evaluation_handler.py`, `tests/test_alert_monitor.py` | Stage order, retries and errors; the sweep in the monitor cycle. | Nothing |
| `tests/integration/test_intelligence_engine.py` | The real engine against PostgreSQL: lifecycle, redelivery, spoofed claims, buffered fixes, escalation and recovery, delivery, cancellation, sweep, `SKIP LOCKED`, concurrency, deadlock freedom. | Docker stack |
| `tests/integration/test_intelligence_api.py` | Route, assignment and intelligence endpoints; idempotency; validation. | Docker stack |
| `tests/integration/test_auth_rbac_audit.py` | Route and intelligence RBAC, and the audit trail. | Docker stack |
| `tests/integration/test_migrations.py` | Upgrade, guarded downgrade, re-upgrade on a temporary database; model and schema drift. | Docker stack |

---

## Deployment

The rollout follows the existing safe sequence (README, "Safe deployment
sequence"):

1. **Migrate first.** `alembic upgrade head` is additive. The two CHECK
   constraints are added `NOT VALID` and then validated, so the long lock is
   avoided.
2. **Roll out the API.** The new endpoints work as soon as the API runs, and
   the new shipment fields are optional.
3. **Roll out the evaluation worker and the alert monitor.** The engine and the
   sweep start with them. To ship the code switched off, set
   `INTELLIGENCE_ENABLED=false` and `INTELLIGENCE_SWEEP_ENABLED=false` first.
4. **Rollback.** Disable through the settings. A schema downgrade is possible
   only when no `SHIPMENT_DELAY` or `PROLONGED_STOP` alerts exist; resolve
   and delete them deliberately first.

---

## Verification status and limitations

**Local only.** The pure core, wiring, scenario and unit tests were run on a
developer machine. The integration, migration, end-to-end simulator and
benchmark runs need the Docker stack, and their status is recorded in the M5
engineering report. Nothing here was verified in CI, staging or production.

**Known limitations.** The open design questions (retention, the Kafka relay,
cross-stage consistency, shipments without a vehicle, silent stops, worker
crashes) are analysed in [`intelligence-design-review.md`](intelligence-design-review.md).


- **Prolonged stops need observations.** A vehicle that stops and goes silent
  is not flagged as a prolonged stop until it reports again. Inactivity is
  covered by `VEHICLE_INACTIVE`.
- **Sweep alerts need a vehicle.** A delayed shipment without an assignment
  gets its status and event, but no alert. After a reassignment, the sweep
  alerts the vehicle that carries the shipment now, not the last one that
  reported.
- **Deferred work:**
  - the Kafka relay for `intelligence_events` (the outbox columns exist);
  - retention policies for the new tables. They grow with the fleet; size
    them before production.
- **Deviation pacing.** Deviation and intelligence are separate stages of one
  worker, so a deviation alert and an ETA update for the same fix are
  committed in two transactions. A reader can briefly see one without the
  other.
- **Ordering is per vehicle.** Correctness relies on the vehicle-id partition
  key. Events from one vehicle under two ids (a mis-provisioned device) are
  treated as two vehicles.
- **Planning model.** There is no traffic or road-network routing: ETAs come
  from distance and speed, and from operator-supplied geometry when it is
  provided.
