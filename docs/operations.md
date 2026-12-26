# Operating FleetPulse

What runs, how to see whether it works, how it behaves when something fails, and
how large it has to be. Step-by-step instructions for incidents are in
[`runbooks.md`](runbooks.md), releases in [`releases.md`](releases.md), Kubernetes
details in [`deploy/README.md`](../deploy/README.md).

- [Processes and event flow](#processes-and-event-flow)
- [Health](#health)
- [Logs and traces](#logs-and-traces)
- [Metrics, dashboard and alerts](#metrics-dashboard-and-alerts)
- [Kafka topics at startup](#kafka-topics-at-startup)
- [Delivery guarantees of the workers](#delivery-guarantees-of-the-workers)
- [What each store keeps](#what-each-store-keeps)
- [Sizing and scaling limits](#sizing-and-scaling-limits)
- [Releases and rollback](#releases-and-rollback)
- [Production configuration checklist](#production-configuration-checklist)
- [Rehearsing a deployment and a recovery](#rehearsing-a-deployment-and-a-recovery)
- [What has not been proven](#what-has-not-been-proven)

## Processes and event flow

```mermaid
flowchart LR
  DEV[Devices] -- "HTTPS, device credential" --> ING{{Ingress}}
  BR[Browser] -- "HTTPS, one origin" --> ING
  ING -- "/" --> WEB[Control tower]
  ING -- "/api" --> API
  API -- "acks=all" --> K[[Kafka gps.events]]
  K --> GW[GPS worker] --> PG[(PostgreSQL<br/>source of truth)]
  GW --> R[(Redis<br/>live positions)]
  K --> EW[Evaluation worker] --> PG
  GW & EW -. "cannot be processed" .-> DLQ[[Dead-letter topics]] --> DR[DLQ replay worker] --> K
  AM[Alert monitor] <--> PG
  RW[Replay worker] -- "rebuild" --> R
  PG --> RW
  PG --> NW[Notification worker] --> MAIL[E-mail provider]
  RT[Retention worker] --> PG
  PG --> BK[Backup job] --> VOL[(Backup volume)]
  API <--> PG
  API --> R
```

PostgreSQL is the only store that must not be lost. Redis can be rebuilt from it.
Kafka carries GPS events and keeps them for `KAFKA_GPS_RETENTION_MS` (7 days),
which is also how far back a restored database can be filled up again.

## Health

| Endpoint | Meaning | Use |
|---|---|---|
| API `GET /health/live` | The process answers. Never checks a dependency | Liveness |
| API `GET /health/ready` | PostgreSQL answers. Without it nothing works | Readiness, load balancer |
| API `GET /health/dependencies` | Last observed state of database, Redis and Kafka: `ok`, `unavailable` or `disabled` | People, dashboards |
| Worker `GET /health/live` | The main loop made progress within `WORKER_STALL_SECONDS` | Liveness |
| Worker `GET /health/ready` | The worker reaches what it needs and does its work | Readiness, alerting |
| Control tower `GET /healthz` | nginx answers. Does not ask the API | Liveness, readiness |

- Redis or Kafka being down does not make the API unready: only live positions or
  ingestion stop, and taking every API pod out of service would stop the rest too.
- The answers contain component names and one word. Hosts, versions and error texts
  are in the logs only.
- A worker that waits for a dependency stays live. Restarting it would not bring
  the dependency back.

**Startup** fails with a message that names the setting if the configuration is
invalid or unsafe for `APP_ENV=staging` or `production` (see the
[checklist](#production-configuration-checklist)). Values are not printed.

**Shutdown** on SIGTERM: stop taking work, finish what was started, commit, exit 0.
The Kafka consumers and the notification worker stop waiting after
`WORKER_SHUTDOWN_GRACE_SECONDS`; what was not committed is processed again by the
next worker.

## Logs and traces

`LOG_FORMAT=json` writes one object per line. Work carries the same fields
everywhere: `correlation_id` from the HTTP request through the Kafka header into
the worker, and `event_id`, `organization_id`, `vehicle_id` and `shipment_id`
where they apply. To follow one position, take its `correlation_id` from the
response header `X-Correlation-ID` and search for it in all components. The control tower
shows that value as *Reference for support* when the API reports an error of its own (5xx).

Logs never contain credentials, tokens, e-mail addresses of recipients, message
bodies or driver messages from the database. Identifiers are in logs and traces
only, never in metric labels. With `TRACING_ENABLED=true` the same path is one
OpenTelemetry trace.

## Metrics, dashboard and alerts

- Every process serves `/metrics`: the API on its port, workers on
  `WORKER_METRICS_PORT`. Scrape configurations:
  [`ops/prometheus/prometheus.yml`](../ops/prometheus/prometheus.yml) (local) and
  [`deploy/prometheus/scrape-config.yaml`](../deploy/prometheus/scrape-config.yaml)
  (Kubernetes).
- The Grafana dashboard *FleetPulse - Operations* is provisioned from
  [`ops/grafana`](../ops/grafana). *Platform health* answers "is it running",
  the other sections answer "is it doing its work".
- Alert rules are in [`ops/prometheus/rules.yml`](../ops/prometheus/rules.yml).
  Every rule names its runbook. `promtool test rules ops/prometheus/rules.test.yml`
  proves that the new ones fire, and stay silent next to their condition.
- What only Kubernetes knows is watched by
  [`deploy/prometheus/kubernetes-rules.yml`](../deploy/prometheus/kubernetes-rules.yml):
  failed and missing backups, components without a ready pod (the only alert for the
  control tower), restarts, and failed migrations. It needs kube-state-metrics, and says
  so when that is missing.

| Question | Metric |
|---|---|
| Is a worker wedged? | `fleetpulse_worker_heartbeat_timestamp_seconds` against `fleetpulse_worker_stall_limit_seconds` |
| Is it in a crash loop? | changes of `fleetpulse_worker_start_timestamp_seconds` |
| Which dependency is down? | `fleetpulse_dependency_up`, `fleetpulse_kafka_connected` |
| Is the database the bottleneck? | `fleetpulse_db_pool_connections`, `fleetpulse_database_errors_total` |
| Do consumers keep up? | `fleetpulse_kafka_consumer_lag`, `fleetpulse_consumer_processing_seconds` |
| Do background tasks run? | `fleetpulse_background_task_seconds` |
| Do notifications arrive? | `fleetpulse_notification_*` |
| Are there backups? | `kube_cronjob_status_last_successful_time`, `kube_job_failed` |

Kafka, Redis and PostgreSQL are observed from the side of FleetPulse: reachable or not, lag,
errors, connections in use. Disks, replication and memory of these servers are the
business of their own monitoring.

FleetPulse ships rules, not a pager: connect Alertmanager to your on-call system,
`critical` to page somebody, `warning` to the working day. Thresholds are starting
points without production traffic behind them. Tune them.

## Kafka topics at startup

Every Kafka process makes sure at startup that its topics exist
(`KAFKA_TOPIC_CONFIG_MODE=reconcile`) or only checks them (`verify`, for staging
and production). Any number of them may start at the same moment.

*The defect this milestone fixed.* When several processes started together, one
created a topic and the others received "topic already exists". They took that as
"the topic is ready" and went on. It is not: the controller has accepted the
topic, but each broker learns about it on its own. In measurements against the
three-broker cluster single brokers answered *unknown topic* for up to 45 seconds
after that. A process that asked such a broker failed or saw a topic without
partitions. Running the test again usually hit a faster broker and passed.

*The fix.* Whoever creates a topic, and whoever finds it already created, waits
until **every** broker of the cluster describes it with all its partitions, within
one deadline, before it validates or uses it. This needs no lock and no order.

## Delivery guarantees of the workers

Processing is **at least once** with idempotent effects. Nothing in FleetPulse is
exactly-once end to end.

| Failure | Effect |
|---|---|
| Worker killed while it processes | The offset was not committed, the event is delivered again, and `event_id` absorbs the repetition |
| Rebalance, new or lost worker | Partitions move; the new owner starts at the last committed offset |
| Kafka unavailable | Ingestion answers 503 and devices repeat; consumers reconnect |
| PostgreSQL unavailable | Consumers retry without committing; nothing is skipped |
| A message that can never be processed | Dead-letter topic plus registry; the partition goes on |
| The dead-letter topic unavailable too | The consumer stops without committing, rather than losing the message |
| An event that names another organization's shipment | Refused by both consumers and dead-lettered; no row, no alert, no notification |

Order is guaranteed per vehicle (the partition key), not between vehicles. Late
events are stored but never overwrite a newer state.

## What each store keeps

| Store | Must survive | Setting |
|---|---|---|
| PostgreSQL | Yes. The only source of truth | Persistent storage, continuous archiving, and the [scheduled dump](backup-recovery.md) |
| Kafka | For 7 days: positions that are not stored yet, and the way back to them after a restore | Replication 3, `min.insync.replicas` 2, producers with `acks=all`. The loss of one broker of three is tested |
| Redis | No. Latest positions, counters for rate limits, the guard against repeated events | Any persistence, or none, but no eviction (`noeviction`), or positions vanish silently. [Rebuild](backup-recovery.md#rebuild-redis-from-postgresql) after a loss. Counters start at zero; PostgreSQL stops repeated events |

- **Topics** are created and checked by FleetPulse, never by the broker
  (`auto.create.topics.enable=false`). In `verify` mode a process refuses to start when a
  topic differs from the configuration.
- **Consumers** that lose the broker keep running and reconnect. Nothing is committed
  before it is stored.
- **Migrations** run once per release, in one job, and give up after waiting 5 seconds
  for a lock rather than blocking the application behind them.
- **No restart loops**: a dependency that is down makes a running process *not ready*. It
  is restarted only if it could not start, or if its own loop stands still.

## Sizing and scaling limits

Measured on one workstation, not on servers. Use them to choose a first size, then
measure yours ([`reliability.md`](reliability.md)).

| What | Figure | Follows |
|---|---|---|
| One GPS worker | about 70 positions/s | 700 vehicles that report every 10 s |
| One evaluation worker | about 30 positions/s | 300 such vehicles. It limits first |
| One stored position | about 350 bytes with indexes | 1,000 such vehicles write 3 GB a day. Decide on data retention (`retention.*`) before that matters |

**Limits that adding pods does not move:**

- *Partitions.* A consumer group uses at most one pod per partition of `gps.events`: with
  the 6 partitions of the production values, about 180 positions/s through the evaluation
  worker. More partitions change which one a vehicle uses, so choose them early.
- *PostgreSQL.* One server takes all writes. It is the final limit, and FleetPulse has no
  read replicas or sharding.
- *One vehicle* is handled by one worker, in order.
- *Alert monitor and retention worker* run once.

**Connections.** Every process has a pool of its own. The production values can open 184
connections during a rolling update; the default of PostgreSQL is 100. Set
`database.maxConnections`, and the chart refuses to install what does not fit. Pools of
the workers are small because each does one thing at a time. A pooler such as PgBouncer
was not tested.

**Requests and limits** in the values are starting points from a local cluster. Memory
limits end a process that leaks; CPU limits slow it down.

## Releases and rollback

The procedure, upgrade notes and the checklist are in [`releases.md`](releases.md). This
section is about the schema.

**Order.** Migrations first, then the API and the workers, in any order:

1. Back up the database ([`backup-recovery.md`](backup-recovery.md)).
2. `alembic upgrade head`. Helm runs it as a hook and stops the release if it fails.
3. Roll out the new image. Old and new pods may run at the same time: migrations
   only add, and the new columns have defaults that suit the old code.
4. Watch the dashboard until consumer lag is back to normal.

*M13* adds revision `c5a1d8f37e62`
([upgrade notes](releases.md#0130-m13-from-m12)) and no new process. *M12* added no
migration. *M10* added revision `b7e2f4a90c13` and no new process. The migration reads
`shipments` to build two indexes and blocks writes to it meanwhile; its head describes
how to avoid that on a large table. Status changes made through old pods during the
upgrade are missing from the status history
([`analytics.md`](analytics.md#migration-and-deployment)). Scheduled reports are
produced by the notification worker and exist only where somebody creates them.

*Coming from a release before M9*, revision `a4d9c1e7b256` also adds the notification
worker. Events recorded before the upgrade, or by old pods during it, notify
nobody. If you do not deploy the worker, set `NOTIFICATIONS_ENABLED=false`.
E-mail stays off until `EMAIL_PROVIDER` is set. That migration reads
`intelligence_events` once to build an index and blocks writes to it meanwhile; the
head of the migration file describes how to avoid that on a large table.

**Rollback.** Roll back the *application* only and leave the schema: the previous
release works with the new columns and tables. (Checked for M10: the
release before it passes 238 of its own integration tests, covering tenancy,
organizations, intelligence, notifications and retention, on the new schema.)

```bash
helm rollback fleetpulse <revision> --wait
```

Rolling back the schema (`alembic downgrade a4d9c1e7b256`) is needed only to remove
the feature for good. It refuses, changing nothing, while recorded status changes,
report schedules or notifications about reports exist, because the older schema
cannot hold them. Never downgrade without a fresh backup.

## Production configuration checklist

Refused at startup, and by the Helm chart when it renders, for `APP_ENV=staging`
and `production`:

| Setting | Rule |
|---|---|
| `AUTH_ENABLED`, `AUTH_JWT_SECRET` | Authentication on, with a secret of at least 32 characters |
| `ALLOWED_HOSTS` | Explicit host names, no `*` |
| `KAFKA_SECURITY_PROTOCOL` | Not `PLAINTEXT`, unless `KAFKA_ALLOW_PLAINTEXT=true` states that the network protects it |
| `KAFKA_SSL_CHECK_HOSTNAME` | Not `false` |
| `EMAIL_PROVIDER` | Not `capture` |
| `SMTP_SECURITY` | Not `none` |
| `APP_PUBLIC_URL` | `https` |
| `AUTH_SESSION_COOKIE_SECURE` | Not `false` |
| `TRUSTED_PROXY_CIDRS` | Not every address; with the Ingress of the chart, not empty |
| `ingress.tls.secretName`, `backup.existingSecret`, `backup.existingClaim` | Present, if the Ingress and backups are on (chart only) |

Your decision; FleetPulse cannot check it:

- **TLS** ends at the ingress. The API speaks HTTP and must not be reachable
  around the ingress.
- **`TRUSTED_PROXY_CIDRS`** must name exactly the ingress addresses, and those of the
  [web application's proxy](frontend.md#deploy) if it forwards `/api`. Empty: all
  clients share one address for rate limits. Too wide: clients can forge theirs.
- **`DATABASE_URL`, `REDIS_URL`**: use TLS (`?ssl=verify-full`, `rediss://`) if the
  connection leaves a trusted network.
- **`METRICS_AUTH_TOKEN`**, or keep `/metrics` off the public ingress.
- **`max_connections`** of PostgreSQL: see [Sizing](#sizing-and-scaling-limits).
- **Resource requests and limits** in the chart are starting values from a local
  cluster. Set them from your own measurements.

## Rehearsing a deployment and a recovery

```bash
python deploy/rehearsal/rehearse.py
```

builds the image, starts a complete FleetPulse in a Docker Compose project of its
own (own network, volumes and random credentials; nothing published except the API
on a free loopback port), checks it, breaks it, restores it, and removes the
project. It touches no other container, database or topic. It needs Docker and about
2 GB of memory. The steps and the recorded results are in
[`backup-recovery.md`](backup-recovery.md#recorded-rehearsal).

The same for Kubernetes and the Helm chart, including an upgrade from the previous
release and a rollback, is the [release test](releases.md#release-test).

## What has not been proven

- FleetPulse has not run in production. All results come from one workstation and
  from CI: single PostgreSQL and Redis, one or three Kafka brokers on one machine.
- Not rehearsed: loss of a Kubernetes node or zone, PostgreSQL failover, managed
  services, a restore of a large database, real e-mail delivery through a hosted
  provider.
- Tested with one ingress controller (Traefik) and one network plugin (that of Kind).
  Certificates were self-signed; renewal was not tested.
- FleetPulse as it is deployed has no high availability of its own for the alert monitor:
  while its node is replaced, alerts come later. Nothing is lost.
- There is no capacity figure for production. The local ones are in
  [`reliability.md`](reliability.md).
