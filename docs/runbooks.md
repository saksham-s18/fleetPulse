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
4. After recovery, watch consumer lag drain. Expect a short spike in
   `fleetpulse_consumer_messages_total{outcome="duplicate"}`, because
   redelivered events hit the `event_id` constraint. That is normal.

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
