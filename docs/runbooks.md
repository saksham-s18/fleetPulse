# FleetPulse operational runbooks

Each runbook gives the signal, what users see, what FleetPulse does on its
own, and what an operator should do. Behaviour statements are taken from the
code and from the failure-injection runs recorded in
[`docs/reliability.md`](reliability.md); they were verified against a local
Docker Compose stack, not a production cluster.

FleetPulse delivers GPS events **at least once**. No runbook step makes it
exactly-once: duplicates are absorbed by the PostgreSQL `event_id` uniqueness
guarantee in the consumer, not prevented upstream.

Contents:

- [PostgreSQL unavailable](#runbook-postgresql-unavailable)
- [Redis unavailable](#runbook-redis-unavailable)
- [Rate-limit fallback active](#runbook-rate-limit-fallback-active)
- [Kafka unavailable](#runbook-kafka-unavailable)
- [Consumer lag growing](#runbook-consumer-lag-growing)
- [Dead letters accumulating](#runbook-dead-letters-accumulating)
- [Worker crash or crash loop](#runbook-worker-crash-or-crash-loop)
- [Migration failure](#runbook-migration-failure)
- [Device credential compromise](#runbook-device-credential-compromise)
- [ETA calculation failing](#runbook-eta-calculation-failing)
- [Excessive deviation alerts](#runbook-excessive-deviation-alerts)
- [Stale or implausible GPS](#runbook-stale-or-implausible-gps)
- [Intelligence consumer lag](#runbook-intelligence-consumer-lag)
- [Trip detection malfunction](#runbook-trip-detection-malfunction)
- [Alert generation failure / delay surge](#runbook-alert-generation-failure--delay-surge)

Shipment intelligence (ETA, delay, trips, stops, deviation) is described in
[`docs/intelligence.md`](intelligence.md). Every intelligence row is derived:
it can be wrong, but it never loses source data, and the GPS history it was
derived from stays in `gps_telemetry`.

---

## Runbook: PostgreSQL unavailable

**Signals**

- `GET /health/ready` returns 503.
- A burst of 503 responses with the codes `database_unavailable` or
  `database_timeout` (`fleetpulse_http_requests_total{status="503"}`).
- `FleetPulseApiServerErrors` fires only if 5xx exceeds 5% of traffic.
- Workers log connection errors. `fleetpulse_kafka_consumer_lag` grows
  because the GPS worker cannot persist.

**What clients see**

- Endpoints that need the database return 503 with `Retry-After: 2`. The
  body never includes the driver message or host.
- Device GPS ingestion also returns 503, because device authentication reads
  `device_credentials`.
- Requests can take up to the connection timeout before they fail. In the
  local injection test that was about 4 seconds. There is no circuit breaker
  that fails faster (see residual risks in `docs/reliability.md`).

**What FleetPulse does on its own**

- The pool uses `pool_pre_ping`, so dead connections are discarded and
  reconnected after PostgreSQL returns. No restart is needed: in local tests
  the first request after PostgreSQL was back succeeded.
- The GPS worker does not commit Kafka offsets for events it has not
  persisted. Those events are redelivered once the database is back.

**Operator actions**

1. Confirm that the database itself is down rather than the network path. Run
   `pg_isready` from an API pod or host.
2. Check PostgreSQL logs for the cause: disk full, OOM kill, failover, or
   `max_connections` exhausted.
3. If connections are exhausted, compare `fleetpulse_db_pool_connections`
   (summed over pods, `state="capacity"`) with `max_connections`. Every
   process can open `DB_POOL_SIZE + DB_MAX_OVERFLOW` connections.
4. After recovery, watch consumer lag drain to 0. Redelivered events are
   absorbed by the `gps_telemetry.event_id` constraint and are still counted
   as `fleetpulse_consumer_messages_total{outcome="processed"}`, so expect no
   spike in `outcome="duplicate"`. That label counts only repeats caught by a
   worker's in-memory window, which a restart clears. Redelivered events
   create no second telemetry row, and the evaluation worker's intelligence
   stage reports them as
   `fleetpulse_intelligence_evaluations_total{outcome="duplicate"}` or
   `{outcome="out_of_order"}` without writing anything.

---

## Runbook: Redis unavailable

**Signals**

- `FleetPulseRateLimitFallback` fires: limiters fell back to per-process
  budgets for 10 minutes.
- `fleetpulse_redis_operations_total{outcome="error"}` rises.
- `fleetpulse_gps_ingest_duplicates_total{result="guard_unavailable"}` rises.

**What clients see**

- `GET /api/v1/locations/nearby` and other live-location reads return 503
  `service_unavailable` (about 2 seconds each in the local test).
- Other database reads and writes keep working.
- **GPS ingestion keeps working** (202), deliberately: blocking every device
  during a Redis outage would lose data.
- Readiness stays 200, because Redis is not a hard dependency of the API.

**What changes while Redis is down**

| Protection | Normal | During the outage |
|---|---|---|
| Login and device-auth failure limits, device ingest rate limit | Shared across all API processes | Each process enforces `limit / RATE_LIMIT_FALLBACK_REPLICAS` in memory. This is bounded but not equivalent: a client can spread over processes, and budgets reset on restart. |
| GPS duplicate guard | Rejects resends at the API | Fails open: resends are published to Kafka, and the consumer deduplicates them on `event_id` in PostgreSQL. |
| Live-location projection | Updated by the GPS worker | Projection writes fail and the worker retries. PostgreSQL history is unaffected. |

**Operator actions**

1. Restore Redis. Clients reconnect automatically and no API restart is
   needed. In local tests, nearby search recovered within three requests.
2. If Redis lost its data (no persistence, or a new instance), rebuild the
   live-location projection. See "Safe full projection rebuild" in the
   README.
3. Check that `RATE_LIMIT_FALLBACK_REPLICAS` matches the maximum number of
   API processes. Helm computes `replicaCount + maxSurge`. A value that is
   too low multiplies the fleet-wide budget during an outage.

---

## Runbook: Rate-limit fallback active

This is `FleetPulseRateLimitFallback`. It is almost always a symptom of
[Redis unavailable](#runbook-redis-unavailable). If Redis is healthy but the
alert fires, check:

- network policy or DNS between the API and Redis
- Redis `maxclients`
- the TLS configuration of `REDIS_URL`

The `limiter` label (`login`, `device_auth`, `device_ingest`) shows which
path is affected.

---

## Runbook: Kafka unavailable

**Signals**

- `POST /api/v1/locations` returns 503 `service_unavailable` once the
  producer delivery timeout (`KAFKA_DELIVERY_TIMEOUT_SECONDS`) expires.
- `fleetpulse_gps_ingest_total{result="unavailable"}` rises.
- Workers report `fleetpulse_worker_up 0` or reconnect errors.

**What clients see**

- A 503 on ingestion means the event was **not** acknowledged. Devices must
  retry with the **same** `event_id`.
- If an earlier attempt for the same `event_id` is still in flight, the API
  returns 409 `event_in_flight` with `Retry-After: 1`. After a successful
  attempt the resend is acknowledged as a duplicate.
- Reads are unaffected.

**Operator actions**

1. Check broker health and controller state. With the M2 durability settings
   (`acks=all`, `min.insync.replicas`), losing too many replicas makes
   producers fail rather than silently lose data. That is the intended
   behaviour.
2. After recovery, check that consumer lag drains and that no partition is
   stuck: lag must fall on every partition.

---

## Runbook: Consumer lag growing

`FleetPulseConsumerLagHigh` fires at `fleetpulse_kafka_consumer_lag` above
10,000 per consumer.

1. **Is the worker running?** Check `fleetpulse_worker_up` and the pod
   status. If it is crash-looping, see
   [Worker crash](#runbook-worker-crash-or-crash-loop).
2. **Is it failing?** If `fleetpulse_consumer_messages_total{outcome="error"}`
   is rising, a dependency (PostgreSQL or Redis) is probably failing. Fix that
   first.
3. **Is it just slow?** Look at `fleetpulse_consumer_processing_seconds`.
   - The GPS worker handles events **one at a time per process**
     (`max_poll_records=1`). It commits each offset after the event is
     persisted.
   - Throughput scales with partitions × workers, not with threads. KEDA
     scales on lag up to the partition count (default 3 partitions).
   - Adding workers beyond the partition count does nothing. To go further,
     increase partitions (an ordering change for in-flight keys: plan it).
4. The local throughput figures are in `docs/reliability.md`. Treat them as a
   single-host baseline, not a production capacity figure.

---

## Runbook: Dead letters accumulating

These are `FleetPulseDeadLettersGrowing`, `FleetPulseDlqRegistryBacklog` and
`FleetPulseDlqOldestMessageStale`.

1. List what was dead-lettered: `GET /api/v1/dlq/stats` and
   `GET /api/v1/dlq/messages?status=registered`. Payload inspection
   (`/messages/{id}/payload`) is audited.
2. Group by error category. Look for two patterns:
   - A schema or validation failure from one producer means a device
     firmware or simulator bug. Fix the producer, then discard.
     `error_type` `invalid_shipment` means the event names a shipment its
     vehicle never carried, or had stopped carrying when the position was
     recorded. The API refuses such events, so the record came from a direct
     Kafka producer: check which principals may write to the topic.
   - A transient category (database or Redis errors during an incident)
     means you can replay after the dependency recovers:
     `POST /api/v1/dlq/messages/{id}/replay`. The DLQ replay worker must be
     running.
3. Replays are at-least-once too. Re-applying an event that was already
   persisted is a no-op, because of the `event_id` uniqueness.
4. If `FleetPulseDlqReplayStalled` fires, the replay worker is not running or
   cannot obtain its lease.

---

## Runbook: Worker crash or crash loop

1. Check the logs of the last terminated container
   (`kubectl logs --previous`). Usual causes:
   - configuration validation errors at start-up (the process exits non-zero
     and names the setting; secret settings are never echoed)
   - an unreachable dependency
   - an OOM kill
2. Data safety: offsets are committed only after an event is durably handled
   or dead-lettered. A crash between processing and committing redelivers that
   event, and the `event_id` constraint absorbs the repeat. Kill-and-restart
   is therefore safe for all Kafka workers.
3. A message that crashes the process itself (not just raising an exception)
   would be redelivered forever. If restarts line up with one offset, take the
   partition and offset from the logs and file a bug. Do not skip offsets by
   hand without recording what was skipped.

---

## Runbook: Migration failure

Migrations are linear and additive, and each sets `lock_timeout` (5 s) so a
blocked migration fails quickly instead of queueing behind long transactions.

1. `alembic current` shows where the database stopped.
   - `alembic upgrade` runs all pending revisions in **one** transaction,
     and PostgreSQL DDL is transactional. A failure therefore rolls the
     database back to the revision it started from, with no partial schema.
   - The exception is a revision that commits on its own (for example
     `CREATE INDEX CONCURRENTLY` in an autocommit block). Check the revision
     before retrying.
2. Before retrying a lock-timeout failure, check for long transactions:
   `pg_stat_activity` where `xact_start` is old. Retry outside peak traffic.
3. Roll back only to an earlier revision whose code is still deployed
   (`alembic downgrade <revision>`).
   - Downgrades drop the tables and columns that revision added, including
     their data. For example, `c3f7a9e2d415` drops `idempotency_keys`.
   - Take a backup first. Never downgrade production without a reviewed plan.
4. Never edit an applied revision. Write a new one.

---

## Runbook: Device credential compromise

1. **Revoke** the credential at once:
   `POST /api/v1/device-credentials/{credential_id}/revoke`. Authentication
   for that token fails immediately on every API process. Credentials are
   checked against PostgreSQL, not cached.
2. Issue a new credential for the device
   (`POST /api/v1/vehicles/{vehicle_id}/device-credentials`), or use
   `/rotate` when the device can receive the new token in band.
3. Review what the stolen token did:
   - Audit events record failed device authentication (`device.auth_failed`),
     denied submissions (`gps.ingest_denied`) and conflicting resends
     (`gps.ingest_conflict`).
   - Accepted submissions are not audited individually. Review the vehicle's
     GPS history for the exposure window instead.
4. A device token can report only its own vehicle, and the per-vehicle rate
   limit still applies. Events it submitted are attributed to that vehicle in
   history. If they must be removed, handle that as a data-correction task;
   there is no automatic purge.
5. If many credentials leaked at once (for example a provisioning system),
   revoke them all and investigate the issuance path. The audit log records
   who issued each credential.

---

## Runbook: Lost or stolen device

1. `POST /api/v1/devices/{id}/disable` with a reason. Its credentials are revoked
   in the same transaction; the next report gets `401`.
2. `GET /api/v1/vehicles/{vehicle_id}/device-credentials`: revoke credentials that
   have no `device_id` as well. They predate the device registry and disabling a
   device does not touch them.
3. `GET /api/v1/devices/{id}/activity` and `GET /api/v1/devices/suspicious-activity`
   show attempts to use the revoked credential.
4. Found again: `enable`, then issue a new credential. Gone for good: `retire`, and
   provision a replacement for the vehicle.

## Runbook: Stop an organization's access

1. `POST /api/v1/platform/organizations/{id}/suspend` with a reason. Members get
   `403 organization_inactive` and devices `401` from their next request; data is
   kept.
2. Positions already accepted into Kafka are still processed.
3. `POST /api/v1/platform/organizations/{id}/reactivate` restores access with the
   same members and credentials. Devices whose credentials expired meanwhile need
   new ones.

An organization whose owner lost access: issue
`POST /api/v1/platform/organizations/{id}/owner-invitation` for the new owner.

## Runbook: ETA calculation failing

Signals: `FleetPulseIntelligenceNotEvaluating`, `FleetPulseEtaAccuracyDegraded`,
or users reporting `eta: null` / `confidence: unknown`.

1. **Is the engine running?** `fleetpulse_intelligence_evaluations_total` must
   grow while the evaluation worker consumes. If it stays flat, check
   `INTELLIGENCE_ENABLED` on the evaluation worker (and that it started: a bad
   `INTELLIGENCE_*` combination stops it at startup with
   `invalid INTELLIGENCE_* settings`).
2. **Is it attributing GPS to shipments?** Only `in_transit` shipments with an
   active vehicle assignment are evaluated. `GET /api/v1/shipments/{id}/intelligence`
   with `vehicle_id: null` and no `last_recorded_at` means no fix was
   attributed: check the assignment (`GET /api/v1/assignments`) and the
   shipment status. A device-declared `shipment_id` counts only when that
   shipment's current assignment is the same vehicle.
3. **Read the explanation.** `eta.explanation.factors` says why the estimate is
   what it is (`gps_stale`, `straight_line_route`, `few_speed_samples`,
   `speed_clamped`, `vehicle_stopped`...). `confidence: unknown` with
   `gps_stale` is correct behaviour: the last fix is older than
   `INTELLIGENCE_ETA_STALE_SECONDS`.
4. **Systematic error?** Compare `fleetpulse_intelligence_eta_error_seconds`
   with the route plans. Straight-line fallbacks (`route_kind: straight_line`)
   under-estimate road distance; assign a route plan
   (`PUT /api/v1/shipments/{id}/route`), or adjust
   `INTELLIGENCE_PLANNING_SPEED_KMPH` and the ETA speed bounds.
5. Nothing to repair in the data: the next GPS fix (or the next sweep cycle)
   recomputes the ETA from scratch.

---

## Runbook: Excessive deviation alerts

Signal: `FleetPulseDeviationAlertStorm` (more than 50 `ROUTE_DEVIATION` alerts
in 15 minutes).

1. **One route or many?** Group the alerts (`GET /api/v1/alerts?type=ROUTE_DEVIATION`)
   by shipment and look at `details.route_kind` and `details.route_revision_id`.
2. **Bad plan.** Many alerts on one route revision usually mean coarse or
   wrong geometry (a straight line through stops where roads curve). Re-plan
   with a supplied path (`POST /api/v1/routes/{id}/revisions` with `geometry`)
   and re-assign the shipments; alerts resolve as soon as fixes are within
   `threshold × clear_ratio` of the new path.
3. **No plan.** `route_kind: straight_line` alerts on long or winding journeys
   are expected; assign route plans or raise `ROUTE_DEVIATION_THRESHOLD_METERS`.
4. **Noise.** If alerts flap on GPS jitter, raise
   `ROUTE_DEVIATION_MIN_CONSECUTIVE_EVENTS` or lower `ROUTE_DEVIATION_CLEAR_RATIO`
   (wider hysteresis band). One unresolved alert per vehicle and shipment
   exists at any time, so a storm is many vehicles, not one vehicle repeating.

---

## Runbook: Stale or implausible GPS

Signals: `FleetPulseImplausibleGpsSpike`, many shipments with
`eta.confidence: low/unknown`, `VEHICLE_INACTIVE` alerts.

1. **Implausible jumps** (`outcome="implausible"`): a fix implying more than
   `min(250, GPS_MAX_SPEED_KMH)` km/h from the previous one is held back until
   a second, consistent fix confirms it. A spike from one vehicle is a bad
   device; from many, suspect a clock problem (check M1 quarantine metrics) or
   spoofing (review device credentials).
2. **Stale GPS**: the ETA keeps the last position, lowers its confidence after
   `INTELLIGENCE_ETA_FRESH_SECONDS` and gives up after
   `INTELLIGENCE_ETA_STALE_SECONDS`. The sweep keeps classifying the shipment
   against its deadline, so a silent vehicle still becomes `delayed` when the
   deadline passes. Silence never ends a trip.
3. Check the ingest path first (Kafka, GPS worker, evaluation worker lag)
   before blaming devices: `fleetpulse_kafka_consumer_lag{consumer="evaluation"}`.

---

## Runbook: Intelligence consumer lag

Signals: `FleetPulseConsumerLagHigh` for `consumer="evaluation"`,
`FleetPulseIntelligenceEvaluationSlow`, `FleetPulseIntelligenceSweepContended`.

The intelligence engine runs inside the evaluation worker (third stage after
geofences and route deviation), so its cost is that consumer's cost.

1. Look at `fleetpulse_intelligence_evaluation_seconds` (p95) and
   `fleetpulse_consumer_processing_seconds{consumer="evaluation"}`. Each event
   is one transaction that locks the vehicle's `vehicle_movement` row and the
   shipment's `shipment_intelligence` row.
2. Lock waits: the sweep skips locked rows (`skipped_locked`), but a delivery
   status change waits for the shipment row. Long transactions show up in
   `pg_stat_activity` with `wait_event_type = 'Lock'`.
3. Scale like any consumer: workers up to the partition count (KEDA scales the
   evaluation worker on its own lag). Per-vehicle ordering comes from the
   partition key and does not depend on the worker count.
4. As an emergency brake, `INTELLIGENCE_ENABLED=false` on the evaluation worker
   stops the third stage only (geofences and deviation keep running).
   Re-enabling it resumes from the next event; there is no backfill of the
   skipped period.

---

## Runbook: Trip detection malfunction

Signal: `FleetPulseTripDetectionSilent`, or trips that start and stop
constantly.

1. **No trips at all**: a trip starts after two consecutive *moving* fixes
   (smoothed speed at or above `INTELLIGENCE_MOVING_SPEED_KMPH`) that together
   cover at least 200 m. A fix counts as stationary when it is slow *and*
   within `INTELLIGENCE_STATIONARY_RADIUS_METERS` of where the vehicle came to
   rest. Speed is the device-reported `speed_kmph` (required on every fix);
   a device that reports `0` while driving looks parked until it leaves the
   stationary radius. Check a sample of fixes with
   `GET /api/v1/vehicles/{id}/history`.
2. **Trips that fragment**: a trip ends only on arrival at the destination or
   after `INTELLIGENCE_TRIP_END_STOP_SECONDS` parked. Short stops become stops
   (`INTELLIGENCE_STOP_MIN_SECONDS`), not new trips. Frequent `superseded`
   trip end reasons mean the movement snapshot and the trip rows disagreed
   (should not happen; collect the vehicle id and the event ids).
3. **Phantom stops in traffic**: raise `INTELLIGENCE_STATIONARY_RADIUS_METERS`
   or `INTELLIGENCE_STOP_MIN_SECONDS`.
4. Trip and stop ids are deterministic (vehicle and start time), so a replay of
   the same GPS reproduces the same rows rather than duplicating them.

---

## Runbook: Alert generation failure / delay surge

Signals: `FleetPulseSevereDelaysSurging`, evaluation DLQ growth
(`FleetPulseDeadLettersGrowing{consumer="evaluation"}`), or expected
`SHIPMENT_DELAY` / `PROLONGED_STOP` alerts missing.

1. **Surge**: check whether deadlines are real. A batch of shipments created
   with past `latest_delivery_at` values becomes `delayed`/`severely_delayed`
   on the first sweep. Correct the windows (`PATCH /api/v1/shipments/{id}`); the
   next evaluation recovers them (`shipment.delay_recovered`, alert resolved).
2. **Missing alerts**: delay alerts follow *status changes*. An operator who
   resolved a delay alert is not re-alerted until the status changes again
   (by design: no alert storms). At-risk alerts are off unless
   `INTELLIGENCE_AT_RISK_ALERTS_ENABLED=true`. A shipment with no vehicle
   assignment gets its status and events but no alert (alerts need a vehicle).
3. **Failures**: an evaluation that keeps failing is retried
   `KAFKA_MAX_PROCESSING_ATTEMPTS` times and dead-lettered to the evaluation
   DLQ; replay it after fixing the cause. Re-processing is idempotent (row
   watermarks, deterministic event and alert dedupe keys).
4. The durable record is `intelligence_events`
   (`GET /api/v1/shipments/{id}/intelligence/events`): if an event is there but
   an alert is not, the alert was deduplicated or resolved; check the alert's
   transitions.

