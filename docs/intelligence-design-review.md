# M5 shipment intelligence: open design questions

Six questions from the M5 verification brief. They were investigated
against the code, not built speculatively, unless a defect was found. Each
section gives the evidence, the risk, and a recommendation for review.

These findings come from code inspection and tests that run without
infrastructure. Statements marked *pending infrastructure* depend on an
integration run with PostgreSQL and Kafka that had not happened when this was
written.

Contents:

- [A. Retention of the eight M5 tables](#a-retention-of-the-eight-m5-tables)
- [B. Kafka relay for the intelligence event log](#b-kafka-relay-for-the-intelligence-event-log)
- [C. Deviation alert and ETA committed separately](#c-deviation-alert-and-eta-committed-separately)
- [D. Delayed shipments without a vehicle](#d-delayed-shipments-without-a-vehicle)
- [E. A vehicle that stops and goes silent](#e-a-vehicle-that-stops-and-goes-silent)
- [F. Worker crash during evaluation](#f-worker-crash-during-evaluation)

---

## A. Retention of the eight M5 tables

**Already covered.** The existing `alerts` policy deletes resolved alerts by
`resolved_at`, with their transitions. It therefore already governs resolved
`SHIPMENT_DELAY` and `PROLONGED_STOP` alerts. No change is needed there.

### The eight tables

| Table | Growth | Operational value | Who references it | Delete safely? | Recommendation |
|---|---|---|---|---|---|
| `intelligence_events` | **Highest.** Per vehicle: 2 events per trip and up to 3 per stop. Per in-transit shipment: an ETA event at most once per `ETA_CHANGE_EVENT_SECONDS` of real change, plus rare delay events. | High for days (what was communicated, and why). Low after the shipment is closed. | Nothing. Its own FKs to vehicles and shipments are `SET NULL`. | Yes, except unpublished rows once a relay exists (see B). | **Time-based policy** by `occurred_at`. |
| `vehicle_stops` | Medium: a few per trip. | Medium: dwell-time analysis. | Its own `trip_id` FK is `SET NULL`; `vehicle_movement.current_stop_id` points to the *active* stop (`SET NULL`). | Completed stops only. Never the active stop. | **Time-based policy** by `ended_at`, `status = 'completed'`. |
| `vehicle_trips` | Low to medium: a few per vehicle per day. | Medium: utilisation and history. | `vehicle_stops.trip_id` and `vehicle_movement.current_trip_id` (both `SET NULL`). | Completed trips only. Never the active trip. | **Time-based policy** by `ended_at`. Delete its stops in the same batch, counted as `cascaded` like alert transitions. |
| `shipment_intelligence` | One row per shipment. | Current state. | Its FK to shipments is `ON DELETE CASCADE`. | Shipments are never deleted, so this follows them. | **No retention.** Bounded by shipments. |
| `vehicle_movement` | One row per vehicle. | Current state and the watermark. Deleting it would make the next fix look like a vehicle never seen before. | Its FK to vehicles is `CASCADE`. | No. | **No retention.** |
| `routes` | Operator-created; small. | Reference data. | `route_revisions` (`RESTRICT`). | No: deactivate instead. | **No retention.** |
| `route_revisions` | One per plan change; small. Geometry can be large, at most 10,000 points. | Evidence for past ETAs and deviations. | `shipment_route_assignments` and `shipment_intelligence` (`RESTRICT` and `SET NULL`). | No, while assignments reference them. | **No retention.** Revisit only if geometry storage becomes material. |
| `shipment_route_assignments` | One per assignment; small. | Audit of which plan a shipment followed. | Its own FKs are `RESTRICT`. | Not independently. | **No retention.** Keep with the shipment. |

### How it fits the retention worker

The existing `_KeysetPolicy` protocol fits the three time-based tables
directly:

- a candidate filter on the timestamp;
- an eligibility re-check under `FOR UPDATE`;
- per-batch commits with a persisted cursor.

The work needed:

1. Add `intelligence_events`, `vehicle_stops` and `vehicle_trips` to
   `RetentionPolicyName`.
   - The column is a non-native enum guarded by a CHECK constraint, so this
     needs an additive migration that swaps the constraint (the same
     `NOT VALID` then `VALIDATE` pattern M5 used for alert types).
   - Run stops before trips, or delete stops with their trip.
2. Add keyset indexes. The existing indexes lead with vehicle, shipment or
   type, so they cannot drive a global time scan.
   - `intelligence_events (occurred_at, id)`.
   - Partial `(ended_at, id) WHERE status = 'completed'` on trips and stops.
3. Add eligibility rules:
   - **trips and stops:** `status = 'completed'`, and not the row named by
     `vehicle_movement.current_trip_id` / `current_stop_id`;
   - **events:** once a relay exists, `published_at IS NOT NULL`.
4. Add settings `RETENTION_INTELLIGENCE_EVENTS_DAYS`,
   `RETENTION_VEHICLE_TRIPS_DAYS` and `RETENTION_VEHICLE_STOPS_DAYS`.
   - They default to `0`, meaning disabled, as every existing policy does
     until an operator chooses a period.
   - **No period is proposed here.** It is a business decision. Note that
     trips and stops are summaries derived from telemetry: once telemetry is
     deleted they cannot be rebuilt. Keep them at least as long as
     `gps_telemetry`.

Nothing was deleted or implemented for this question.

---

## B. Kafka relay for the intelligence event log

### What the API covers today

- **Per shipment:** `GET /shipments/{id}/intelligence/events`.
- **Per vehicle:** `GET /vehicles/{id}/intelligence/events`.
- Both are paginated and can be filtered by type.

That serves operators and a UI looking at one shipment or vehicle.

### What it does not cover

- **Independent downstream consumers.** A notification service or a data
  warehouse needs every event fleet-wide, pushed or read from a cursor. The
  API has no fleet-wide "events after X" endpoint. Polling every shipment does
  not scale and can miss events between polls.
- **Replay.** The table itself is durable, so replay is possible from
  PostgreSQL, but consumers would need direct database access or a cursor
  endpoint.

### Properties a relay would need

| Property | Assessment |
|---|---|
| Outbox consistency | Already right. An event is written in the same transaction as the state change, so a committed state always has its event and a rolled-back one never does. |
| Ordering | Key messages by `vehicle_id`, or by `shipment_id` for shipment events, to keep per-key order. The relay must publish in `(occurred_at, created_at)` order per key. With several relay instances, keys must be partitioned between them: `SKIP LOCKED` alone would reorder a key. |
| Delivery | At least once: publish, then set `published_at`. A crash in between republishes. Consumers deduplicate on the event `id`. It is never exactly-once. |
| Kafka outage | Rows accumulate (`publish_attempts`). Evaluation is unaffected: the relay is a separate process. This isolation is a strength of the outbox. |
| Security | A new principal, e.g. `fp-intelligence-relay`, needs `WRITE` and `DESCRIBE` on `fleet.intelligence.events` and `IDEMPOTENT_WRITE` on the cluster. This means a new role in `app.infrastructure.kafka_acls`, the topic in the provisioning job and its durability checks, a Helm workload with a lease or singleton, and a principal per environment. |

### Recommendation

**A separate milestone, started when a concrete downstream consumer exists.**
The relay adds a workload, a principal, a topic and an operational surface,
and no current consumer needs it.

If a pull consumer appears first, a cheaper step is a fleet-wide cursor
endpoint, for example `GET /intelligence/events?after=<created_at,id>`. Reads
are already indexed by time per entity, and it would need one global index.

Not implemented.

---

## C. Deviation alert and ETA committed separately

The evaluation worker runs geofences, then route deviation, then
intelligence. Each stage has its own transaction
(`app/services/evaluation_handler.py`).

The deviation stage writes its alert and its `vehicle.route_deviation` event
**in one transaction**, so they are never inconsistent with each other.

The intelligence stage writes the ETA, progress (`off_route_m`), delay and
its events in a second transaction.

### Failure analysis

| Failure | Result | Lasting inconsistency? |
|---|---|---|
| The deviation transaction fails. | Intelligence does not run. The handler raises a retryable `postgres` error, and the consumer retries the whole event. | No. |
| Deviation commits, intelligence fails, and a retry succeeds. | The retry re-runs deviation. Its alert is keyed by the GPS event, so it is recognised and no duplicate is created. Intelligence then applies. | No. There is a window of milliseconds to seconds in which a reader sees the deviation alert while `off_route_m` and the ETA still describe the previous fix. |
| Deviation commits, intelligence fails on every attempt. | The event is dead-lettered. The deviation alert stays, and intelligence never reflects that fix. The **next fix** of the vehicle updates progress, ETA and delay normally. If the DLQ message is replayed later, intelligence sees it as `out_of_order` and correctly ignores it, because newer state exists. | No lasting effect on correctness: derived state converges on the next fix. Intelligence for that single fix is permanently skipped, which is visible in the DLQ registry. |

### Recommendation

Keep the stages separate. Merging them into one transaction would let a
defect in the intelligence stage roll back, and therefore suppress,
deviation alerts. That is a worse failure mode than a transient lag.

The observable symptom (alert present, ETA one fix behind) is documented in
`docs/intelligence.md`.

### Regression test

`tests/integration/test_intelligence_engine.py::test_intelligence_failure_after_a_committed_deviation_is_retried_without_duplicates`
runs the real handler, the real deviation evaluator and the real engine. The
engine's first attempt fails. The test checks the in-between state (one
alert, no intelligence row), then shows that a redelivery produces exactly one
alert and one deviation event and catches the intelligence up, and that a
third delivery changes nothing. *Pending infrastructure.*

---

## D. Delayed shipments without a vehicle

### Current behaviour

- **`alerts.vehicle_id` is `NOT NULL`**, with an FK to vehicles, and
  `AlertRead.vehicle_id` is a required UUID in the API contract.
  `apply_delay_change` therefore records the status and the delay event but
  creates no alert when no vehicle is known.
- **The sweep considers only `assigned` and `in_transit` shipments.** A
  `created` shipment that is never dispatched and misses its deadline gets no
  delay status at all.
- **Deduplication already works per shipment.**
  `uq_alerts_unresolved_shipment_delay` is keyed on `shipment_id` alone, so a
  shipment-level alert would not need a new dedupe rule.

### Defect found and fixed

The sweep reused the **stored** vehicle, which is the last one that reported.

- **Failure scenario:** a shipment was reassigned to a vehicle that had not
  reported yet, and its deadline passed. The `SHIPMENT_DELAY` alert was raised
  against the previous vehicle.
- **Fix:** `IntelligenceSweeper._evaluate` now uses the current active
  assignment's vehicle for the alert, and falls back to the stored vehicle
  only when there is no active assignment. The ETA still uses the movement
  snapshot of the vehicle that reported the stored position.
- **Regression test:**
  `test_sweep_alerts_the_vehicle_carrying_the_shipment_after_a_reassignment`.
  *Pending infrastructure.*

Out of scope for the fix: an alert that was *already open* keeps its original
`vehicle_id` when it is escalated in place.

### Options for shipment-level alerts (decision needed)

1. **Classify `created` shipments in the sweep.** They would get a status and
   events, but no alert. No schema or contract change. Low risk.
2. **Make `alerts.vehicle_id` nullable for `SHIPMENT_DELAY` only,** with
   `CHECK (type = 'SHIPMENT_DELAY' OR vehicle_id IS NOT NULL)`.
   - This is an **API contract change**: `AlertRead.vehicle_id` becomes
     optional.
   - It also affects alert filters by vehicle and any client that assumes a
     vehicle.
   - RBAC is unaffected: `alert:read` and `alert:resolve` are not scoped by
     vehicle, and there is no tenancy.

The recommendation is option 1 now, and option 2 only if operations confirm
they need an alert, as opposed to a status, for undispatched shipments.
Neither is implemented.

---

## E. A vehicle that stops and goes silent

### Observed behaviour

Pinned by
`tests/test_intelligence_core.py::test_a_stop_that_goes_silent_is_reported_prolonged_only_when_gps_returns`.
The sequence: the vehicle drives, parks, sends two fixes, is silent for two
hours, reports once from the same place, then drives away.

1. **During the silence the engine does nothing.** It acts only on fixes.
   `VEHICLE_INACTIVE` from the alert monitor covers this period.
2. **The first fix back, from the same place, reports the whole stop at once:**
   - the stop starts, back-dated to when the vehicle came to rest;
   - the stop is prolonged, with its full duration;
   - the trip completes as `parked`.

   Each happens exactly once; redelivering that fix reports nothing. The same
   fix resolves `VEHICLE_INACTIVE`, and the `PROLONGED_STOP` alert opens.
3. **The next moving fix completes the stop.** That resolves
   `PROLONGED_STOP`, and a new trip starts.

### Assessment

There is no duplicate alert:

- **Different conditions.** `VEHICLE_INACTIVE` means "not reporting".
  `PROLONGED_STOP` means "reporting, and stationary too long".
- **One open alert per vehicle for each type,** enforced by
  `uq_alerts_unresolved_inactive_vehicle` and
  `uq_alerts_unresolved_prolonged_stop`.
- **Never open at the same time for this episode.** The fix that resolves
  inactivity is the one that raises the prolonged stop.

The prolonged-stop alert is late but true: when it is raised, the vehicle is
still parked. Suppressing it after a gap would lose the real case of a vehicle
that resumes reporting while still parked: its stop is already flagged as
prolonged, so no later alert would follow.

**Recommendation:** keep this behaviour. It is now documented as intended:
prolonged stops need observations, and silence is inactivity.

---

## F. Worker crash during evaluation

### Design argument

- Each stage commits its own transaction, and the consumer commits the Kafka
  offset only after the handler returns.
- A crash **inside** a transaction rolls it back, and the event is redelivered
  to the next owner of the partition.
- A crash **after** a commit but before the offset commit also redelivers the
  event. The vehicle row's watermark reports it as `duplicate`, and every
  insert uses a deterministic id or dedupe key, so nothing is written twice.
- Unit and integration tests already cover redelivery
  (`test_redelivery_and_late_events_change_nothing`) and the retry after a
  failed stage (C above).

### Verified on the local Docker stack (2026-12-21)

**Crash.**
- A `multi_vehicle --fleet-size 50` backlog of 1,027 events was published to
  an isolated topic.
- The evaluation worker was hard-killed (TerminateProcess) after 415 events,
  then restarted.
- The new process processed the remaining 612, so 415 + 612 = 1,027.
- No duplicates, dead letters or failures. Lag ended at 0 on all 3
  partitions.
- `verify` passed for all 50 journeys.

**Full redelivery.**
- Both isolated consumer groups were rewound to the start of that run, and
  all 1,027 events were consumed again.
- The intelligence stage reported 50 `duplicate` (each vehicle's
  watermark event) and 977 `out_of_order`, with 0 applied.
- A snapshot of the run's rows was identical before and after: telemetry
  count, intelligence events (ids, types, dedupe keys), trips, stops, alerts,
  and whole `vehicle_movement` and `shipment_intelligence` rows.

**Limit of this test.** The kill happened to fall between two messages, so it
did not interrupt a transaction in flight. That case is covered by the
redelivery replay above and by the stage-retry test in C.
