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
- [Worker stalled](#runbook-worker-stalled)
- [API errors or high latency](#runbook-api-errors-or-high-latency)
- [Database errors or exhausted connection pool](#runbook-database-errors-or-exhausted-connection-pool)
- [Background task failing](#runbook-background-task-failing)
- [Data retention failing](#runbook-data-retention-failing)
- [Migration failure](#runbook-migration-failure)
- [Database restore](#runbook-database-restore)
- [Backup failed or missing](#runbook-backup-failed-or-missing)
- [Component unavailable](#runbook-component-unavailable)
- [Release failed](#runbook-release-failed)
- [Device credential compromise](#runbook-device-credential-compromise)
- [Lost or stolen device](#runbook-lost-or-stolen-device)
- [Stop an organization's access](#runbook-stop-an-organizations-access)
- [Notifications delayed](#runbook-notifications-delayed)
- [E-mail delivery failing](#runbook-e-mail-delivery-failing)
- [Notification events set aside](#runbook-notification-events-set-aside)
- [Analytics slow or refused](#runbook-analytics-slow-or-refused)
- [Scheduled reports failing or late](#runbook-scheduled-reports-failing-or-late)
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

- `FleetPulsePostgresUnreachable` fires; `fleetpulse_dependency_up{dependency="database"}` is 0.
- `GET /health/ready` returns 503. `GET /health/live` stays 200: restarting
  the API would not bring the database back.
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

- `FleetPulseRedisUnreachable` fires.
- `FleetPulseRateLimitFallback` fires: limiters fell back to per-process
  budgets for 10 minutes.
- `fleetpulse_redis_operations_total{outcome="error"}` rises.
- `fleetpulse_gps_ingest_duplicates_total{outcome="guard_unavailable"}` rises.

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

- `FleetPulseKafkaUnreachable` (API) or `FleetPulseKafkaDisconnected`
  (a consumer) fires.
- `POST /api/v1/locations` returns 503 `service_unavailable` once the
  producer delivery timeout (`KAFKA_DELIVERY_TIMEOUT_SECONDS`) expires.
- `fleetpulse_gps_ingest_total{result="unavailable"}` rises.
- Kafka workers report `fleetpulse_kafka_connected 0` and are not ready. They
  stay live and reconnect by themselves.

**What clients see**

- A 503 on ingestion means the event was **not** acknowledged. Devices must
  retry with the **same** `event_id`.
- If an earlier attempt for the same `event_id` is still in flight, the API
  returns 409 `event_in_flight` with `Retry-After: 1`. After a successful
  attempt the resend is acknowledged as a duplicate.
- Reads are unaffected. So are notifications: they are read from PostgreSQL,
  not from Kafka.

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

Messages wait: `FleetPulseDeadLettersGrowing`, `FleetPulseDlqRegistryBacklog` and
`FleetPulseDlqOldestMessageStale`. Replaying them fails: `FleetPulseDlqReplayFailures`,
`FleetPulseDlqReplayPublicationFailures`, `FleetPulseDlqReplayLeaseExpired` and
`FleetPulseDlqReplayStalled`. They are not listed completely:
`FleetPulseDlqRegistryDegraded`.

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
5. `FleetPulseDlqReplayFailures` and `FleetPulseDlqReplayPublicationFailures`:
   `GET /api/v1/dlq/replays?status=failed` gives the reason of each. Fix it, then
   request the replay again.
6. `FleetPulseDlqReplayLeaseExpired`: a replay worker died or paused longer than its
   lease, and another one took over. Look for crashes and slow database calls.
7. `FleetPulseDlqRegistryDegraded`: the messages are safe in the dead-letter topic,
   but PostgreSQL did not record them, so the API does not list them. Restore
   PostgreSQL, then compare the topic with the list.

---

## Runbook: Worker crash or crash loop

- `FleetPulseWorkerRestarting`: the worker started more than twice in 15 minutes.
- `FleetPulseTargetDown`: Prometheus cannot reach the process, API or worker. If it
  runs, check the scrape address, `WORKER_METRICS_HOST` and the network policy.
- `FleetPulseConsumerErrors`: a consumer could neither process a message nor
  dead-letter it, and stopped without moving its offset. Restore what it needs
  (PostgreSQL, the dead-letter topic); after its restart it reads the message again.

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

## Runbook: Worker stalled

`FleetPulseWorkerStalled`: the process answers, but its main loop has made no
progress for longer than `fleetpulse_worker_stall_limit_seconds`
(`WORKER_STALL_SECONDS`, or three times the loop's own sleep if that is
longer). An outage of PostgreSQL, Redis or Kafka does **not** cause this: a
worker that waits for a dependency keeps beating and is only *not ready*.

1. Under Kubernetes the liveness probe restarts the container. Elsewhere restart
   the process. This is safe for every worker: Kafka offsets are committed only
   after the event is stored, and jobs are taken over when their lease expires.
2. Before you restart it by hand, collect a stack trace if you can
   (`py-spy dump --pid <pid>`): a stall is a defect, not an operating condition.
3. If it stalls again on the same event or job, take the event, partition and
   offset from the last log lines and file a bug.

---

## Runbook: API errors or high latency

`FleetPulseApiServerErrors` (more than 5% of answers are 5xx) and
`FleetPulseApiLatencyHigh` (p95 above one second for 10 minutes).

1. Split by status: `sum by (status, route) (rate(fleetpulse_http_requests_total{status=~"5.."}[5m]))`.
   - **503**: a dependency is down. `GET /health/dependencies` names it;
     follow that dependency's runbook.
   - **500**: a defect. Search the logs for the `correlation_id` that the
     response carries in `X-Correlation-ID`.
2. Split latency by route with `fleetpulse_http_request_duration_seconds`.
   One slow route points to a query; all routes point to the database, the
   connection pool or a CPU limit.
3. Did it start with a release? Roll back (see
   [Releases and rollback](operations.md#releases-and-rollback)).

---

## Runbook: Database errors or exhausted connection pool

`FleetPulseDatabaseErrors` and `FleetPulseDatabasePoolExhausted`.

1. The `kind` label says what fails:

   | kind | Meaning | Look at |
   |---|---|---|
   | `connection` | refused, dropped or out of slots | [PostgreSQL unavailable](#runbook-postgresql-unavailable), `max_connections` |
   | `timeout` | a statement passed `API_DB_STATEMENT_TIMEOUT_MS` | slow queries in `pg_stat_activity` |
   | `contention` | lock timeout, deadlock, serialization failure | long transactions, a running migration |
   | `constraint` | a lost race that the code handles; not alerted | nothing |
   | `other` | an unexpected SQL error | the component's logs |

2. Pool exhausted (`in_use` / `capacity` above 90%): requests wait for a
   connection. First look for sessions that hold one for long: `state = 'idle in
   transaction'` in `pg_stat_activity`. Only then raise `DB_POOL_SIZE` or
   `DB_MAX_OVERFLOW`, after checking that the sum over **all** processes stays
   below `max_connections`.

---

## Runbook: Background task failing

`FleetPulseBackgroundTaskFailing`. The `task` label names the work:

| task | Runs in | Effect while it fails |
|---|---|---|
| `alert_monitor_cycle` | alert monitor | silent vehicles are not reported |
| `intelligence_sweep` | alert monitor | quiet shipments keep an old ETA and delay status |
| `notification_dispatch` | notification worker | events wait for their notifications |
| `notification_conditions` | notification worker | maintenance, license and device conditions are not reported |
| `report_purge` | notification worker | report files are kept longer than `REPORT_RETENTION_DAYS`; tried again after an hour |

Each run starts from what PostgreSQL holds, so nothing is lost: the next
successful run catches up. Find the exception type in that worker's log and
continue with the matching runbook, usually *PostgreSQL unavailable* or
*Database errors or exhausted connection pool*.

---

## Runbook: Data retention failing

`FleetPulseRetentionRunFailed`, `FleetPulseRetentionPolicyFailures` and
`FleetPulseRetentionStalled`. Retention deletes in small committed batches: a
failure leaves expired rows behind, never half a batch.

1. `GET /api/v1/retention/runs?status=failed` shows the error code per policy.
2. `lock_timeout` or `statement_timeout`: retention competes with ingestion.
   Run it in a quiet period or lower the batch size.
3. Status `deferred`: a replay job is reading the telemetry. It is retried when
   the job ends; cancel the job if it hangs.
4. No run at all: check that the retention worker runs and that
   `RETENTION_ENABLED=true`.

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

## Runbook: Database restore

Full procedure, options and measured results: [`docs/backup-recovery.md`](backup-recovery.md).
In short:

1. Stop every writer: API, GPS worker, evaluation worker, alert monitor,
   notification worker, replay, DLQ replay and retention workers.
2. Restore into a **new, empty** database with `ops/backup/restore.sh --hold-email`.
   It refuses a target that already has tables and verifies checksum, schema
   revision and row counts.
3. Reset both GPS consumer groups to the time of the backup, so that Kafka fills
   the gap.
4. Point `DATABASE_URL` and the backups (`PGDATABASE` in the Secret
   `fleetpulse-backup`) at the new database, set `EMAIL_PROVIDER=disabled` and
   start everything. Keep the damaged database until the incident is closed.
5. When the consumer lag is 0, rebuild the live-location projection in Redis.
6. Work through [After a restore](backup-recovery.md#after-a-restore) **before**
   clients get access: revoked access is valid again. Then turn e-mail back on.

---

## Runbook: Backup failed or missing

**Signals**

- `FleetPulseBackupFailed`: the last run of the backup job ended with an error.
- `FleetPulseBackupMissing`: no success for 26 hours.

FleetPulse goes on working. Until this is solved, losing the database loses everything
since the last good backup, except positions that Kafka still holds. A failed run
deletes nothing.

1. Read the reason. The last line that starts with `ERROR` names it:
   ```bash
   kubectl -n fleetpulse get jobs -l app.kubernetes.io/component=backup
   kubectl -n fleetpulse logs job/<name of the failed job>
   ```
2. Act on it:

   | Message or state | Cause | Do |
   |---|---|---|
   | `password authentication failed`, `permission denied` | The role or `fleetpulse-backup` was changed | Correct the Secret; the role needs `pg_read_all_data` |
   | `could not translate host name`, a timeout | PostgreSQL or the network policy | [PostgreSQL unavailable](#runbook-postgresql-unavailable); `networkPolicy.egress.destinations.postgresql` |
   | `No space left on device` | The backup volume is full | Enlarge the claim, or keep fewer (`backup.keep`). Delete by hand only what `prune.sh --dry-run` names |
   | Pod evicted | The restored database does not fit in `backup.workVolume.sizeLimit` | Raise it |
   | `server version mismatch` | The server is newer than the tools | Raise `backup.image.tag` |
   | `differs from the manifest`, `cannot be read back` | **The backup is not usable** | Keep the file, look for storage errors, run again |
   | Pod `Pending` | The claim or the node | `kubectl describe pod` |
   | No job at all | The schedule is suspended or was missed | `kubectl get cronjob` (`SUSPEND`, `LAST SCHEDULE`) |
3. Run it again without waiting for the night, and follow it:
   ```bash
   kubectl -n fleetpulse create job fleetpulse-backup-manual --from=cronjob/fleetpulse-backup
   kubectl -n fleetpulse logs -f job/fleetpulse-backup-manual
   ```
   Both alerts end when a run succeeds, also one started this way.

---

## Runbook: Component unavailable

**Signals**

- `FleetPulseComponentUnavailable`: a component has had no ready pod for 5 minutes.
  For `fleetpulse-web` this is the only alert: people see an error of the ingress, while
  devices and workers go on.
- `FleetPulseContainerRestarting`: a container restarts again and again.
- `FleetPulseKubernetesStateMissing`: kube-state-metrics cannot be read, so the two
  alerts above, and the ones about backups and releases, are blind. Repair it first.

1. `kubectl -n fleetpulse get pods` and `kubectl -n fleetpulse describe pod <pod>`:

   | State | Do |
   |---|---|
   | `ImagePullBackOff` | The tag or digest does not exist, or `imagePullSecrets` is wrong. `helm rollback` |
   | `CreateContainerConfigError` | A key is missing in a Secret; the event names it |
   | `Pending` | No node has room for the requests, or a volume is not available |
   | `CrashLoopBackOff` | `kubectl logs --previous`. An invalid setting is named in the last line |
   | `OOMKilled` | Raise the memory limit, and find out what grew |
   | Running, not ready | A dependency: `/health/dependencies` and the dependency alerts |
2. The control tower writes `host not found in upstream` when the Service of the API does
   not exist. Its pods need the API only at `/api`, not to start or to be ready.
3. If all pods are ready but the address does not answer: the Ingress
   (`kubectl describe ingress`), the certificate, the ingress controller, and
   `networkPolicy.ingress.api.from`, which has to select that controller.

---

## Runbook: Release failed

**Signals**

- `helm upgrade` ends with an error, or a release stays in `pending-upgrade`.
- `FleetPulseReleaseHookFailed`: the migration or the topic job failed. Nothing was
  rolled out then; the previous version runs on the previous schema.

1. `helm -n fleetpulse status fleetpulse` and `helm history fleetpulse` show where it is.
2. **The migration failed**: `kubectl logs job/fleetpulse-migrations`, then
   [Migration failure](#runbook-migration-failure). Repeat `helm upgrade`.
3. **Pods do not become ready**: [Component unavailable](#runbook-component-unavailable).
   Old pods keep serving meanwhile, because a rolling update removes none before a new
   one is ready.
4. **Go back** to the last good revision. The schema stays: every release works with the
   schema of the next one.
   ```bash
   helm -n fleetpulse rollback fleetpulse <revision> --wait
   ```
   This is also the way out of `pending-upgrade`.
5. Release again only when the cause is known. Rules and order:
   [`docs/releases.md`](releases.md).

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

## Runbook: Notifications delayed

`FleetPulseNotificationEventsWaiting` (events), `FleetPulseEmailQueueStuck`
(messages) and `FleetPulseNotificationWorkerMissing` (no worker reports at all: the
first two are measured by the worker itself and stay silent without one). GPS ingestion and shipment evaluation are not affected: they only
write the event row and never wait for a notification.

1. **Does the worker run?** `fleetpulse_worker_up{worker="notification"}`. If
   not: [Worker crash](#runbook-worker-crash-or-crash-loop). No such series: it is
   not deployed, scaled to 0 or not scraped. If you do not want notifications, set
   `NOTIFICATIONS_ENABLED=false`; then no events are queued at all.
2. **Does it fail?** `fleetpulse_notification_events_total{outcome="retry"}`
   and the worker's log. A database failure stops the batch; it is repeated
   completely, without duplicates.
3. **Is it overloaded?** `fleetpulse_notification_queue{stage="event", state="pending"}`
   falls steadily while it works off a backlog. More replicas help: rows are
   claimed with `SKIP LOCKED`.
4. Only e-mails wait: see [E-mail delivery failing](#runbook-e-mail-delivery-failing).
   For bulk mail raise `EMAIL_CONCURRENCY`, within the provider's limit.
5. Events older than `NOTIFICATION_MAX_AGE_HOURS` are dropped as `stale` on
   purpose: a day-old "vehicle is late" would mislead.

---

## Runbook: E-mail delivery failing

`FleetPulseEmailProviderFailing`, `FleetPulseEmailDeadLettered` and
`FleetPulseEmailsRefused`. In-app notifications exist independently of e-mail.

1. List them: `GET /api/v1/notification-deliveries?status=dead` (or `failed`),
   per organization. `last_error` is one of:

   | last_error | Meaning | Action |
   |---|---|---|
   | `provider_unreachable`, `tls_failed`, `provider_capability_missing` | network, DNS, certificate, or a relay without STARTTLS or login | check `SMTP_HOST`, `SMTP_PORT`, `SMTP_SECURITY`, the egress policy |
   | `provider_auth_failed` | the provider refuses the credentials | rotate the SMTP credentials and restart the worker |
   | `sender_refused` | the provider does not accept `EMAIL_FROM_ADDRESS` | verify the sender domain with the provider |
   | `recipient_deferred`, `message_deferred`, `provider_error` | temporary answer | wait: retried with growing pauses |
   | `recipient_refused`, `invalid_address` | that address does not work | correct the user's address |
   | `message_refused` | refused for its content or as spam | read the provider's log |
   | `worker_lost` | the worker died during every attempt | read its logs around the attempts, then retry |
   | `internal_error` | a defect | the worker's log names the exception type |
   | `restored` | held back by a database restore | retry it if it still matters |

   `FleetPulseEmailProviderFailing` counts attempts, not messages. If all of them
   belong to one message with `recipient_deferred`, that one mailbox is the problem
   (full, or greylisting), not the provider.

2. Temporary errors are retried `EMAIL_MAX_ATTEMPTS` times with growing pauses.
   No message is lost during an outage that is shorter than that schedule; after
   it the message is `dead`.
3. After the cause is fixed, send a given-up message again:
   `POST /api/v1/notification-deliveries/{id}/retry` (audited). The worker checks
   membership, preference, age and invitation state again before it sends.
4. `accepted` means that the provider took the message. SMTP does not report
   whether it reached the inbox: bounces are in the provider's own log.
5. A worker killed between the provider's answer and its own commit sends that
   one message again, with the same `Message-ID`.

---

## Runbook: Notification events set aside

`FleetPulseNotificationEventsSetAside` and
`FleetPulseNotificationOwnershipMismatch`.

**Ownership mismatch**: an event names an organization that does not own its
vehicle, shipment or driver. FleetPulse writes the owner itself, from the
database, so this should be impossible. The event is refused and nobody is
notified. Treat it as a possible isolation incident:

1. Find the event id in the worker's log (`refused: ownership_mismatch`).
2. Read that `intelligence_events` row and the owner of its vehicle, shipment and
   driver. Was a resource moved between organizations by hand, or was the row
   written outside FleetPulse?
3. Do not requeue it before that is understood.

**Set aside after repeated errors**: a defect, or data that cannot be rendered.
Fix the cause (the log names the exception type and the event id), then:

```
python -m app.workers.notification_worker --requeue-failed
```

It prints how many events it queued. Repeating it is safe: a notification that
exists is not created twice.

---

## Runbook: Analytics slow or refused

`FleetPulseAnalyticsOverloaded`. Members see 503 for reports: `database_timeout`
(a query ran longer than `ANALYTICS_STATEMENT_TIMEOUT_MS`) or
`service_unavailable` (all `ANALYTICS_MAX_CONCURRENT` slots of the process stayed
taken for `ANALYTICS_QUEUE_TIMEOUT_SECONDS`). Vehicles, shipments and GPS are not
affected; that is what these limits are for.

1. **Which report, and why?** Dashboard row *Analytics and reports*, or
   `fleetpulse_analytics_query_seconds_count` by `report` and `outcome`.
2. **`timeout`, for one large organization**: long periods over many shipments. Let
   it ask for shorter periods, or raise the timeout after checking the CPU of
   PostgreSQL. `ANALYZE shipments, vehicle_trips, vehicle_stops,
   intelligence_events, status_changes;` helps if a bulk import made the planner's
   statistics wrong.
3. **`timeout`, for everybody**: PostgreSQL itself is slow. Continue with
   [Database errors](#runbook-database-errors-or-exhausted-connection-pool).
4. **`busy`**: many people at once, or few slow questions. Look at the hit rate of
   the cache first: `fleetpulse_analytics_cache_total{outcome="error"}` means that
   Redis is away and every answer is computed. Every slot holds one database
   connection: keep `ANALYTICS_MAX_CONCURRENT` well below `DB_POOL_SIZE`.

---

## Runbook: Scheduled reports failing or late

`FleetPulseReportsFailing` and `FleetPulseReportsWaiting`. Reports are produced by
the notification worker, one at a time per replica.

1. List them: `GET /api/v1/analytics/report-runs?status=failed`, per organization.
   `last_error` is one of:

   | last_error | Meaning | Action |
   |---|---|---|
   | `too_many_rows` | longer than `ANALYTICS_EXPORT_MAX_ROWS`; not retried | a more frequent schedule covers a shorter period; or raise the limit |
   | `database_timeout` | see [Analytics slow or refused](#runbook-analytics-slow-or-refused) | retried `REPORT_MAX_ATTEMPTS` times |
   | `invalid_period` | the period is longer than `ANALYTICS_MAX_RANGE_DAYS` | set it to 31 or more |
   | `worker_lost` | the worker died during every attempt | read its logs; look for memory limits |
   | `internal_error` | a defect | the worker's log names the exception type |
   | `schedule_disabled`, `organization_inactive` | switched off before it ran | none; not counted as failed |

2. A failed run is not repeated. The same figures are available at any time from
   `GET /api/v1/analytics/exports/{report}` with that period.
3. **Late**: does the notification worker run, and does its log show "Notification
   reports step failed"? After an outage only the latest period of each schedule is
   produced, on purpose.
4. The gauge comes from the worker itself. If no notification worker runs at all,
   this alert is silent; `FleetPulseNotificationWorkerMissing` is the one that fires.

---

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

Signals: `FleetPulseSevereDelaysSurging`, `FleetPulseAlertMonitorFailing` (the alert
monitor's cycles fail: silent vehicles are not reported and quiet shipments are not
evaluated again; its log names the exception, usually the database), evaluation DLQ growth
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

