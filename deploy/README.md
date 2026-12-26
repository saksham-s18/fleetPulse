# FleetPulse on Kubernetes

This directory holds everything for Kubernetes. To install, upgrade or roll back, start
with [`docs/releases.md`](../docs/releases.md); this is the reference.

| Path | Purpose |
| --- | --- |
| `../Dockerfile`, `../.dockerignore` | One image for the API, all workers and the migration Job |
| `../frontend/Dockerfile` | Image of the control tower (unprivileged nginx) |
| `helm/fleetpulse/` | Helm chart (no chart dependencies) |
| `helm/fleetpulse/values-{dev,staging,production}.yaml` | Environment overrides |
| `backup/` | Volume claim for backups, and the Job that restores one |
| `prometheus/` | Scrape configuration, and alerts from Kubernetes with their tests |
| `kind/` | Local Kind cluster: config, **dev-only** dependencies, values, scripts, and `release_test.py` |
| `local/` | The whole application on one computer with Docker Compose ([`docs/local.md`](../docs/local.md)) |
| `rehearsal/` | Deployment and recovery rehearsal with Docker Compose |

PostgreSQL, Kafka and Redis are **not** part of the chart. Production uses
managed or separately operated services; `kind/dependencies.yaml` provides
throwaway copies for local testing only.

---

## 1. Container image

```bash
docker build -t fleetpulse:<tag> .
```

* Multi-stage on `python:3.12-slim`. The builder creates `/opt/venv`, installs
  the runtime dependencies listed in `pyproject.toml` (a cached layer that only
  changes with `pyproject.toml`), then installs the `fleetpulse` package itself
  (`pip install --no-deps .`). New dependencies in `pyproject.toml` are picked
  up automatically.
* The runtime stage copies only `/opt/venv`, `alembic/` and `alembic.ini`. No
  compilers, no tests, no simulator, no `.env`.
* Runs as numeric user `10001:10001`; `PYTHONDONTWRITEBYTECODE=1`,
  `PYTHONUNBUFFERED=1`. Nothing is written to disk, so the chart mounts the root
  filesystem read-only (plus an `emptyDir` at `/tmp`).
* Default `CMD` starts the API (`uvicorn app.main:app --host 0.0.0.0 --port 8000`).
  Workers and migrations override the command. There is no Docker
  `HEALTHCHECK`: Kubernetes probes are authoritative, and the same image runs
  workers whose health endpoint is on their metrics port.
* `.dockerignore` is an allow-list (`pyproject.toml`, `README.md`, `app/`,
  `alembic/`, `alembic.ini`), so `.env`, `.venv`, `.git`, tests, caches and
  stray files never reach the build context.

## 2. Processes

| Component | Command | Backends | Scaling model |
| --- | --- | --- | --- |
| `api` | `uvicorn app.main:app --port 8000` | PostgreSQL, Kafka (producer), Redis | Stateless, N replicas, PDB |
| `gps-worker` | `python -m app.workers.gps_worker` | Kafka group `fleetpulse-gps-processors`, PostgreSQL, Redis | Kafka consumer group, KEDA-eligible |
| `evaluation-worker` | `python -m app.workers.evaluation_worker` (geofences, route deviation, shipment intelligence) | Kafka group `fleetpulse-evaluation`, PostgreSQL | Kafka consumer group, KEDA-eligible |
| `alert-monitor` | `python -m app.workers.alert_monitor` (inactivity, intelligence sweep) | PostgreSQL | **Singleton** (0/1 replica, `Recreate`) |
| `replay-worker` | `python -m app.workers.replay_worker` | PostgreSQL, Redis | Lease-based job runner, N replicas safe |
| `dlq-replay-worker` | `python -m app.workers.dlq_replay_worker` | PostgreSQL, Kafka (producer) | Lease-based job runner, N replicas safe |
| `retention-worker` | `python -m app.workers.retention_worker` | PostgreSQL | **Singleton**, disabled by default |
| `notification-worker` | `python -m app.workers.notification_worker` | PostgreSQL, SMTP server | Claims rows with `SKIP LOCKED`, N replicas safe |
| `migrations` (hook Job) | `alembic upgrade head` | PostgreSQL | Once per install/upgrade |
| `web` | nginx, image `fleetpulse-web`, port 8080 | None; `/api` goes to the API | Stateless, N replicas, PDB |
| `backup` (CronJob) | `scheduled.sh`, image `postgres:16-alpine` | PostgreSQL (read-only role) | One at a time |

Every worker gets `--metrics-port 9100` appended by the chart and
`WORKER_METRICS_HOST=0.0.0.0` from the ConfigMap; it serves `/metrics`,
`/health/live` and `/health/ready` there.

### Kafka consumer groups vs. lease-based workers

* `gps.events` has `kafka.gpsPartitions` partitions (default 3), keyed by
  `vehicle_id` (ordering is per vehicle only).
* **Each consumer group receives every event.** `gps-worker` (persistence +
  Redis projection) and `evaluation-worker` (geofences, route deviation) use
  different groups, so both see the full stream and a slow evaluator never
  delays persistence. The chart refuses to render if both group ids are equal.
* **Inside one group, partitions are divided between replicas.** With 3
  partitions, 1 replica reads 3 partitions, 3 replicas read one each, and a 4th
  replica gets nothing: it sits idle and only adds rebalances. Useful
  parallelism per group is therefore capped by the partition count. To go
  beyond it, increase the topic's partitions first (this changes the
  key-to-partition mapping for new events, so do it deliberately).
* Scaling or restarting a consumer triggers a group rebalance (a short pause of
  that group). The rollout strategy (`maxSurge: 1, maxUnavailable: 0`), PDB
  `maxUnavailable: 1` and the slow KEDA scale-down keep rebalances rare.
* **Lease-based workers are not consumer groups.** `replay-worker`,
  `dlq-replay-worker` and `retention-worker` claim rows in PostgreSQL with a
  lease (`locked_by`, expiry, extended at every checkpoint). Any number of
  replay/DLQ replicas is safe (a job is processed by one lease holder; a dead
  worker's lease expires and another resumes from the stored cursor), but their
  load is not measured by Kafka lag, so lag-based autoscaling does not apply.
* **Singletons.** `alert-monitor` scans the whole scope periodically; two copies
  would race on the same alerts. The retention worker is protected by a
  database constraint allowing one active run, so extra replicas would only
  wait. The chart fails if either has `replicaCount > 1` and uses the
  `Recreate` strategy so old and new pods never overlap during a rollout. No PDB
  is created for them (it would either block node drains forever or protect
  nothing).

## 3. Helm chart

```
helm/fleetpulse/
  Chart.yaml
  values.yaml                 # documented defaults
  values-dev.yaml / values-staging.yaml / values-production.yaml
  templates/
    _helpers.tpl              # names, labels, component registry, shared pod template, config validation
    deployments.yaml          # one Deployment per enabled component (range over the registry)
    services.yaml             # API ClusterIP + headless metrics Service per worker
    configmap.yaml            # non-secret settings
    secret-dev.yaml           # DEV ONLY (secret.create=true)
    serviceaccount.yaml       # automountServiceAccountToken: false
    pdbs.yaml                 # API + Kafka consumers
    networkpolicies.yaml      # default-deny ingress, API/web/metrics allow-lists, optional egress
    web.yaml                  # control tower: configuration, Deployment, Service, PDB
    ingress.yaml              # optional: /api to the API, everything else to the control tower
    backup.yaml               # optional: CronJob and its scripts (files/backup)
    migrations-job.yaml       # pre-install/pre-upgrade hook: alembic upgrade head
    keda-scaledobjects.yaml   # optional (keda.enabled)
    NOTES.txt
```

All seven processes share **one** pod template (`fleetpulse.podTemplate`) and a
component registry (`fleetpulse.componentDefs`). Each worker values block
inherits every top-level key it does not set from `workerDefaults` (shallow:
a worker that defines `probes` replaces the whole probes block). Adding a
worker = one registry entry + one values block.

Per component: `enabled`, `replicaCount`, `command`, `args`, `resources`
(requests and limits), `probes` (startup/liveness/readiness, each can be
`enabled: false`), `pdb`, `terminationGracePeriodSeconds`, `strategy`,
`extraEnv`, `podAnnotations`, `podLabels`, `nodeSelector`, `tolerations`,
`affinity`, `topologySpread` (soft spread over `kubernetes.io/hostname`).

### Install

The complete procedure with every prerequisite is in
[`docs/releases.md`](../docs/releases.md#first-installation). In short:

```bash
# 1. Secret, managed outside Git (External Secrets / Sealed Secrets / Vault /
#    kubectl). Never commit real values.
kubectl -n fleetpulse create secret generic fleetpulse-secrets \
  --from-literal=DATABASE_URL='postgresql+asyncpg://USER:PASSWORD@HOST:5432/fleetpulse' \
  --from-literal=REDIS_URL='redis://:PASSWORD@HOST:6379/0' \
  --from-literal=AUTH_JWT_SECRET="$(openssl rand -hex 32)" \
  --from-literal=INTERNAL_SERVICE_TOKEN="$(openssl rand -hex 24)" \
  --from-literal=METRICS_AUTH_TOKEN="$(openssl rand -hex 16)"

# 2. Release (the migration hook runs first; a failed migration aborts the upgrade)
helm upgrade --install fleetpulse deploy/helm/fleetpulse \
  --namespace fleetpulse --create-namespace \
  -f deploy/helm/fleetpulse/values-production.yaml \
  --set image.repository=registry.example.com/fleetpulse \
  --set image.digest=sha256:... \
  --wait --timeout 10m
```

### Configuration and secrets

* **ConfigMap** (`<release>-config`): everything in `config:` plus values derived
  from `kafka.*`, `tracing.*`, `retention.*`, and `WORKER_METRICS_HOST=0.0.0.0`.
  Pods carry a `checksum/config` annotation, so a config change rolls them.
* **Secret** (`secret.existingSecret`, default `fleetpulse-secrets`): loaded with
  `envFrom`, and `secret.requiredKeys` (DATABASE_URL, REDIS_URL,
  AUTH_JWT_SECRET) are also referenced explicitly so a missing key stops the pod
  with `CreateContainerConfigError`. Optional keys: `INTERNAL_SERVICE_TOKEN`,
  `METRICS_AUTH_TOKEN`, `AUTH_BOOTSTRAP_ADMIN_EMAIL`/`AUTH_BOOTSTRAP_ADMIN_PASSWORD`.
* `secret.create: true` is a **development-only** shortcut (values end up in a
  values file and in the Helm release record). It is rendered as a hook so the
  migration Job can use it, is not removed by `helm uninstall`, and the chart
  refuses it when `APP_ENV` is staging/production.
* Render-time validation mirrors the application's startup checks: secrets in
  `config:` are rejected; `ALLOWED_HOSTS` containing `*` is rejected for
  staging/production; equal consumer group ids are rejected; `tracing.enabled`
  needs `tracing.otlpEndpoint`; `alertMonitor` needs a scope
  (`scope.fleet: true` or `scope.vehicleIds`) because the process refuses to
  start without one.
* Tracing (`tracing.enabled`, default false) sets `TRACING_ENABLED`,
  `OTEL_EXPORTER_OTLP_ENDPOINT`, `OTEL_TRACES_SAMPLER_RATIO`, and a per-component
  `OTEL_SERVICE_NAME` (`fleetpulse-api`, `fleetpulse-gps-worker`, ...).
* Shipment intelligence: `config.INTELLIGENCE_ENABLED` (evaluation worker)
  and `config.INTELLIGENCE_SWEEP_ENABLED` (alert monitor) default to
  `"true"`. Set both to `"false"` to roll the code out dark, after the
  migration. Tuning thresholds default in the application. Add
  `INTELLIGENCE_*` overrides under `config` so that every pod sees the same
  values. See [`docs/intelligence.md`](../docs/intelligence.md).
* E-mail and notifications: `email.*` selects the provider (default `disabled`);
  `notificationWorker.enabled` (default true) deploys the worker and sets
  `NOTIFICATIONS_ENABLED`. SMTP credentials come from a Secret of their own,
  `email.smtp.existingSecret`, that only this worker receives. Do not put them in
  `fleetpulse-secrets`: every pod loads that one. With egress policies, set
  `networkPolicy.egress.destinations.smtp`. See
  [`docs/notifications.md`](../docs/notifications.md).
* Control tower and Ingress: `web.*` and `ingress.*`. One host serves both, because the
  API sends no CORS headers and the session cookie is `SameSite=Strict`. The host is
  added to `ALLOWED_HOSTS` and used as `APP_PUBLIC_URL`. In staging and production the
  chart refuses an Ingress without TLS or without `TRUSTED_PROXY_CIDRS`. `/metrics`,
  `/health` and the API documentation have no route from outside. The Ingress uses only
  `networking.k8s.io/v1`; annotations for your controller go to `ingress.annotations`.
* Backups: `backup.*`, see
  [`docs/backup-recovery.md`](../docs/backup-recovery.md#scheduled-backups-in-kubernetes).
* Database connections: workers use `<worker>.dbPool`, the API `config.DB_POOL_SIZE` and
  `DB_MAX_OVERFLOW`. With `database.maxConnections`, the chart adds up what all pods can
  open during a rolling update and refuses what the server cannot hold.
* Retention: `retention.enabled` -> `RETENTION_ENABLED` (default false);
  `retention.config` takes `RETENTION_*` overrides; `retentionWorker.enabled`
  (default false) deploys the worker.
* Device identity: per-device credentials are application data (rows in
  `device_credentials`, issued through the API by a `fleet_admin`), not chart
  secrets; nothing device-specific belongs in Helm values or Kubernetes
  Secrets. `config.GPS_INGEST_REQUIRE_DEVICE_CREDENTIALS` is `"false"` by
  default and `"true"` in the staging and production values, where only
  devices may report GPS (the `INTERNAL_SERVICE_TOKEN` then keeps only
  `vehicle:read`). Enrol every device before switching it on for an existing
  fleet, or its GPS is refused with `403`. Device rate limits, the failed-auth
  budget and the duplicate guard live in Redis, so they are shared by all API
  replicas; if Redis is unreachable they fall back to per-pod budgets.

### Probes

| | startup | liveness | readiness |
| --- | --- | --- | --- |
| API (port 8000) | `/health/live`, 24 x 5 s | `/health/live` every 10 s | `/health/ready` every 10 s (PostgreSQL check, 503 when not ready) |
| Workers (port 9100) | `/health/live`, 36 x 5 s | `/health/live` every 15 s | `/health/ready` every 10 s |

* The control tower answers `/healthz` itself (port 8080), so an API outage does not
  restart it.
* Liveness never depends on PostgreSQL, so a database outage removes API pods
  from the Service (readiness) instead of restarting them.
* A worker's liveness fails only when its main loop makes no progress for
  `WORKER_STALL_SECONDS` (default 300, or three times the loop's own sleep). A
  worker that waits for PostgreSQL, Redis or Kafka goes on beating: it is *not
  ready*, but it is not restarted, because a restart would not help.
* A worker opens its endpoint only after PostgreSQL/Kafka/Redis are connected;
  the startup probe allows 3 minutes. If a backend is missing at startup the
  worker exits non-zero and Kubernetes restarts it with back-off.
* The API rejects unknown `Host` headers when `ALLOWED_HOSTS` is not `*`. API
  probes therefore send `Host: <api.probeHostHeader>` (default: the first
  `ALLOWED_HOSTS` entry, so list a concrete host first).
* Graceful shutdown: API `preStop` sleeps 5 s (endpoint removal), then uvicorn
  drains with `--timeout-graceful-shutdown 20` inside a 30 s grace period.
  Workers finish the in-flight record/batch on SIGTERM. The Kafka consumers and
  the notification worker give up after `WORKER_SHUTDOWN_GRACE_SECONDS` (45): the
  uncommitted offset or the expired lease hands the work to another worker. Keep
  that value below the pod's grace period (60 s; retention 120 s).

### Security

* Pod: `runAsNonRoot`, `runAsUser/Group 10001`, `fsGroup 10001`,
  `seccompProfile: RuntimeDefault`, `enableServiceLinks: false`,
  `automountServiceAccountToken: false` (FleetPulse never calls the Kubernetes API).
* Container: `allowPrivilegeEscalation: false`, `capabilities.drop: [ALL]`,
  `readOnlyRootFilesystem: true`, `privileged: false`; `/tmp` is a 64 Mi `emptyDir`.
* These settings satisfy the Pod Security Standards `restricted` profile.

### Client addresses behind an ingress (required before go-live)

The API is started with `--no-proxy-headers` and trusts no proxy by default.

- **Set `config.TRUSTED_PROXY_CIDRS` to the source range of your ingress
  controller or load balancer.** You can find it from:
  - the ingress controller pods' CIDR
  - the load balancer's subnet
  - your CNI documentation

  The chart deliberately ships no value, because the right range depends on
  your cluster.
- `*`, `0.0.0.0/0` and `::/0` are refused at start-up.
- **If it is left empty,** every client appears to come from the ingress
  address. Login and device-auth failure limits are then shared by all
  clients, so one attacker can lock everyone out for the window.
- **If it is set too wide,** clients can forge `X-Forwarded-For` and evade
  per-IP limits.

Verify it after deploying. Log in from two different networks, then check
that the audit events record two different `ip` values.

### Rate-limit fallback sizing

The chart sets `RATE_LIMIT_FALLBACK_REPLICAS` to `api.replicaCount` plus the
rolling-update `maxSurge`, with percentages rounded up. Each API pod
enforces `limit / RATE_LIMIT_FALLBACK_REPLICAS` while Redis is unreachable.

If KEDA or an HPA can scale the API above that number, set
`config.RATE_LIMIT_FALLBACK_REPLICAS` to the autoscaler's maximum.

See `docs/runbooks.md` for the Redis outage procedure.

### Kafka security

`kafka.security` configures every Kafka client of the API, `gps-worker`,
`evaluation-worker` and `dlq-replay-worker`. Other components (alert monitor,
replay worker, retention worker, migrations) receive no Kafka credentials or
certificates.

* Non-secret settings (protocol, mechanism, literal username, TLS options) go
  to the ConfigMap. The SASL password, an optional username key and an
  optional client-key password come **only** from Secrets
  (`kafka.security.sasl.existingSecret`, `tls.keyPasswordSecret`) through
  `secretKeyRef`; a missing key stops the pod with `CreateContainerConfigError`.
  `KAFKA_SASL_PASSWORD` and `KAFKA_SSL_KEY_PASSWORD` are rejected in `config:`.
* TLS material (`kafka.security.tls.existingSecret`: CA, optional client
  certificate and key) is mounted read-only (mode 0440) at
  `/etc/fleetpulse/kafka-tls`.
* Render-time validation mirrors the application: PLAINTEXT is refused in
  staging/production unless `kafka.security.allowPlaintext: true`; SASL needs a
  mechanism, a Secret and a username; PLAIN over SASL_PLAINTEXT, a disabled
  hostname check in staging/production, settings for a protocol that ignores
  them, `minInsyncReplicas > gpsReplicationFactor` and too-short retention all
  fail the render.
* staging/production values use `SASL_SSL` + `SCRAM-SHA-512` with Secret
  `fleetpulse-kafka-user` (key `password`) and CA Secret
  `fleetpulse-kafka-cluster-ca` (key `ca.crt`), port 9093, replication 3 and
  `minInsyncReplicas: 2`. Both use `topicConfigMode: verify`: runtime pods only
  describe their topics and stop on any difference.
* **Topic provisioning** (`kafka.topicProvisioning.enabled`, on in staging and
  production): a pre-install/pre-upgrade hook Job (after migrations) runs
  `python -m app.workers.kafka_topic_admin apply` as a separate topic-admin
  principal (Secret `fleetpulse-kafka-topic-admin`, user
  `fleetpulse-topic-admin`; it must differ from the runtime user). It creates
  missing topics and applies safe changes. A data-loss change (shorter
  retention, lower `min.insync.replicas`) fails the Job with exit 3 and stops
  the release before any Deployment changes, unless the topic is listed in
  `kafka.topicProvisioning.approveDataLoss` for that one upgrade. Run
  `kafka_topic_admin plan` first to see what would change. Like the migrations
  Job, it loads the application Secret (settings validation needs
  `AUTH_JWT_SECRET`) but uses only Kafka.
* **ACLs**: `python -m app.workers.kafka_topic_admin acls --role <role>
  --principal User:<name> [--format strimzi]` prints the exact least-privilege
  ACLs per role (api, gps-worker, evaluation-worker, dlq-replay-worker,
  topic-admin, keda); see the README, "Least-privilege ACLs".
* **One principal per component**: `api`, `gpsWorker`, `evaluationWorker` and
  `dlqReplayWorker` accept `kafkaSasl` (username or usernameKey, existingSecret,
  passwordKey). The component then authenticates as its own principal and holds
  only its role's ACLs; without it, it uses `kafka.security.sasl`. Staging and
  production values use `fleetpulse-api`, `fleetpulse-gps-worker`,
  `fleetpulse-evaluation-worker`, `fleetpulse-dlq-replay-worker` (one Secret
  each, key `password`) plus `fleetpulse-keda` for KEDA and
  `fleetpulse-topic-admin` for provisioning. `kafka.security.sasl`
  (`fleetpulse-kafka-user`) remains the fallback identity. With Strimzi, the `KafkaUser` Secret and the
  `<cluster>-cluster-ca-cert` Secret live in the Kafka namespace: copy them into
  the release namespace (External Secrets, a reflector, or your secret manager).

#### Kafka credential and certificate rotation

The application reads the password and TLS files **when a Kafka client is
created**, i.e. at process start. Rotated values are not picked up by running
pods, so every rotation ends with a rollout. Set
`kafka.security.rotationToken` to a new value (e.g. the date) and `helm
upgrade`: the pod annotation `fleetpulse.io/kafka-credentials-rotation`
changes and every Kafka component rolls. Without a release change, `kubectl
rollout restart deployment -l app.kubernetes.io/instance=<release>` works too.

* **SASL password (SCRAM).** Zero-downtime rotation uses a second user:
  1. create user B with the same ACLs; 2. update the Secret with B's username
  (`usernameKey`, or change `kafka.security.sasl.username`) and password;
  3. roll the pods (rotation token); 4. once no client authenticates as A
  (broker metrics or logs), delete A. Changing A's password in place breaks
  running pods' **re-authentication** and new connections until they roll, so
  only do that inside a maintenance window. Strimzi `KafkaUser` regenerates its
  Secret when the password changes, after which step 3 is required.
* **Broker CA.** Publish a bundle containing the old and the new CA in the CA
  Secret, roll the pods, then switch the brokers to certificates from the new
  CA, then remove the old CA from the bundle and roll again. Never remove the
  old CA before the brokers stop serving its certificates.
* **Client certificate (mTLS).** Issue the new certificate from a CA the
  brokers already trust, update the TLS Secret, roll the pods. Keep the old
  certificate valid until the rollout completes.
* Verify after each step: pods Ready, `fleetpulse_kafka_topic_checks_total`
  incrementing with `created`/`unchanged`, no `KafkaConnectionError` or
  `SaslAuthenticationFailed` in the logs, consumer lag draining.

### Prometheus scraping

Prometheus discovers every replica by **pod IP**, and the API's TrustedHost
middleware refuses IP literals (`400 Invalid host header`) whenever
`ALLOWED_HOSTS` is an explicit list (always in staging/production). Pod IPs are
unstable, so they are never listed. Instead every pod is scraped under its
cluster DNS name `<a-b-c-d>.<namespace>.pod.<clusterDomain>`:

* With `metrics.allowPodDnsHosts: true` (default) the chart appends
  `*.<release namespace>.pod.<clusterDomain>` to an explicit `ALLOWED_HOSTS`
  list (rendered ConfigMap, e.g. `api.fleetpulse.example.com,...,*.fleetpulse.pod.cluster.local`).
  The wildcard covers only pods of the release namespace; IP literals, other
  namespaces and look-alike names are still rejected (unit-tested), and `*`
  lists are left untouched.
* [`deploy/prometheus/scrape-config.yaml`](prometheus/scrape-config.yaml)
  discovers EndpointSlices of the annotated Services, rewrites each target to
  its pod DNS name, and sends the `METRICS_AUTH_TOKEN` bearer token to the API
  job only (worker endpoints need no token). Jobs are `fleetpulse-api` and
  `fleetpulse-workers` with a `service` label, which the alert rules in
  `ops/prometheus/rules.yml` (`job=~"fleetpulse-.*"`) already match.
* The job `kube-state-metrics` feeds
  [`deploy/prometheus/kubernetes-rules.yml`](prometheus/kubernetes-rules.yml): backups,
  availability, restarts, failed hooks. Load both rule files. If your Prometheus reads
  kube-state-metrics already, keep that job and load only the rules.
* `/metrics` is still reachable only from `networkPolicy.ingress.metrics.from`
  peers (default: namespace `monitoring`) and, with `METRICS_AUTH_TOKEN`, only
  with the token. Do not route `/metrics` through a public ingress.
* Scraping the API **Service** name instead would pass the host check but hit a
  random replica per scrape, corrupting per-pod counters.

`bash deploy/kind/scripts/install-monitoring.sh` deploys a minimal Prometheus
(namespace `monitoring`, Role limited to the FleetPulse namespace) with that
config into Kind and fails unless every API and worker target is up.

### NetworkPolicies

* `<release>-default-deny-ingress` selects every pod of the release (including
  the migration Job): no ingress unless allowed.
* Per component: the API port accepts `networkPolicy.ingress.api.from` peers
  (default: namespace `ingress-nginx`); the API and worker metrics ports accept
  `networkPolicy.ingress.metrics.from` (default: namespace `monitoring`). The control
  tower accepts the same peers as the API, and may itself reach only the API.
* Egress (`networkPolicy.egress.enabled`, default false) is least-privilege per
  component: DNS plus only the backends that component uses (e.g.
  `alert-monitor` -> PostgreSQL only, `evaluation-worker` -> PostgreSQL + Kafka),
  plus OTLP (4317/4318) when tracing is on. Destinations take `cidrs`
  (`ipBlock`) and/or `to` (selectors); with neither, the port is open to any
  destination. NetworkPolicies match pod IPs after Service DNAT: use backend
  endpoint CIDRs or selectors, not ClusterIPs. Kafka clients connect to every
  broker's advertised address, so all broker IPs must be covered.
* `kubectl port-forward` and kubelet probes are not affected by these policies.

### Migrations hook

`migrations.enabled` (default true) runs `alembic upgrade head` as a
`pre-install,pre-upgrade` hook Job with the same image and Secret. Because the
release's ConfigMap and ServiceAccount do not exist during `pre-install`, the
Job receives the settings inline and runs under the namespace `default`
ServiceAccount (no token mounted). Helm waits for it (bounded by `--timeout`);
a failed migration stops the release before any Deployment changes. Successful
Jobs are deleted; failed ones remain for `kubectl logs` until the next attempt.
Migrations must stay backward compatible with the previous release, because
old pods keep running until the rollout replaces them. Release order, rollback and
the production checklist are in [`docs/operations.md`](../docs/operations.md).

## 4. Autoscaling with KEDA

`keda.enabled` (default **false**, so the chart installs on clusters without
KEDA CRDs) creates `ScaledObject`s **only** for `gps-worker` and
`evaluation-worker` (each also needs `<component>.keda.enabled: true`). Their
Deployments then omit `spec.replicas`, so Helm upgrades do not fight the HPA
that KEDA manages.

Trigger (`type: kafka`): `bootstrapServers`, `consumerGroup` (the matching group
id), `topic`, `lagThreshold`, `activationLagThreshold`,
`offsetResetPolicy: earliest` (matches the consumers' `auto_offset_reset`),
`allowIdleConsumers: "false"`, `scaleToZeroOnInvalidOffset: "false"`,
`limitToPartitionsWithLag: "true"`.

The math: desired replicas = ceil(total group lag / `lagThreshold`), clamped to
`[minReplicaCount, maxReplicaCount]` and, with `limitToPartitionsWithLag`, to
the number of partitions that actually have lag. Example with 6 partitions and
`lagThreshold: 200`: a lag of 900 asks for 5 replicas; if only 2 partitions are
lagging (hot vehicles), KEDA stops at 2 because more consumers could not help.

Guards (the chart fails to render otherwise):

* `maxReplicaCount <= kafka.gpsPartitions` (replicas above the partition count
  would sit idle);
* `minReplicaCount >= 1` (no scale-to-zero: an empty group would stop
  committing and hide lag);
* `minReplicaCount <= maxReplicaCount`.

`advanced.horizontalPodAutoscalerConfig.behavior` scales up by one pod per
minute and down by one pod per 5 minutes after a 10 minute stabilization
window, because each scale event rebalances the group. `pollingInterval`
(15 s) and `cooldownPeriod` (300 s) are configurable, but because
`minReplicaCount >= 1` the KEDA-created HPA drives scaling (it reads the lag
metric every HPA sync period, ~15 s, and applies `behavior`): `pollingInterval`
only matters with `keda.useCachedMetrics: true` (lag cached per interval, less
broker load), and `cooldownPeriod` only for scale-to-zero. KEDA 2.21's
admission webhook prints warnings saying exactly that; they are harmless.

SASL/TLS brokers: when `kafka.security.protocol` is not `PLAINTEXT` and
`keda.authenticationRef` is empty, the chart renders a `TriggerAuthentication`
(`<release>-kafka-keda`) that reads the same Secrets as the workers (SASL
password, optional username key, CA, client certificate/key) and adds `sasl`
(`scram_sha512`, `scram_sha256` or `plaintext` for PLAIN) and `tls: enable` to
the trigger. KEDA reads a username only from a Secret, so a literal
`kafka.security.sasl.username` is written to `<release>-kafka-keda-username`
(the username is not secret). Give KEDA its own least-privilege principal with
`keda.sasl.existingSecret` + `keda.sasl.username` (role `keda`: Describe on the
topic and both groups); otherwise it reuses `kafka.security.sasl`. KEDA's own
TLS settings (minimum version) are KEDA's defaults, not the application's; it
verifies the certificate and hostname. Verified against KEDA 2.21.1 in Kind by
`deploy/kind/scripts/verify-keda-sasl.sh`. Set
`keda.authenticationRef` to use your own `TriggerAuthentication` instead. The
KEDA operator connects from its own namespace: allow that in the brokers'
NetworkPolicies and ACLs (Describe on the topic and consumer groups).
`keda.bootstrapServers`
overrides the broker address KEDA's operator uses (it runs in its own
namespace; use a fully-qualified name).

**Never** autoscaled by KEDA: `alert-monitor` and `retention-worker`
(singletons), `replay-worker` and `dlq-replay-worker` (lease-based job runners
driven by PostgreSQL job rows, not Kafka lag; scale them manually with
`replicaCount`).

## 5. Environments

| | dev | staging | production |
| --- | --- | --- | --- |
| `APP_ENV` | development | staging | production |
| `LOG_FORMAT` | text (DEBUG) | json | json |
| `ALLOWED_HOSTS` | `*` | explicit | explicit |
| Ingress with TLS | off | on | on |
| Scheduled backups (daily/weekly/monthly kept) | off | on (3/1/0) | on (7/4/12) |
| API replicas | 1 | 2 (spread) | 3 (spread, PDB) |
| KEDA | off | off | values ready (min 2 / max 6 with 6 partitions); enable when KEDA is installed |
| Egress policies | off | on | on (example CIDRs: replace) |
| Kafka security | PLAINTEXT | SASL_SSL / SCRAM-SHA-512 (port 9093) | SASL_SSL / SCRAM-SHA-512 (port 9093) |
| Kafka replication / min ISR | 1 / 1 | 3 / 2 | 3 / 2 |
| Topic config mode | reconcile | reconcile | verify |

Replace every `example` host and CIDR in the staging/production files before
use, and keep `kafka.gpsPartitions` equal to the real topic partition count.

## 6. Local Kind cluster

Why separate dependencies? The Docker Compose Kafka advertises
`localhost:9092`; inside a pod `localhost` is the pod itself, so clients could
bootstrap but never produce or consume. Reusing the Compose services would also
put the developer's data at risk. `kind/dependencies.yaml` therefore deploys
**dev-only, ephemeral** PostgreSQL 16, Redis 7.4 (password protected) and Apache
Kafka 3.9.0 (single KRaft broker, advertised as
`kafka.fleetpulse-deps.svc.cluster.local:9092`, auto topic creation disabled)
into namespace `fleetpulse-deps`, all on `emptyDir`. The Compose stack is never
touched.

Prerequisites: Docker, `kind`, `kubectl`, `helm` (v3), `curl`, bash (Git Bash on
Windows) or PowerShell. Tool paths can be overridden with `KIND=`, `HELM=`,
`KUBECTL=`, `DOCKER=`. Every command is pinned to context `kind-fleetpulse`.

```bash
bash deploy/kind/scripts/up.sh                 # everything, then the smoke test
WITH_KEDA=1 bash deploy/kind/scripts/up.sh     # same, plus KEDA and ScaledObjects
```

```powershell
powershell -ExecutionPolicy Bypass -File deploy\kind\scripts\up.ps1 [-WithKeda]
```

Individual steps (bash):

| Script | Does |
| --- | --- |
| `create-cluster.sh` | `kind create cluster --name fleetpulse` (idempotent) |
| `build-load-image.sh` | `docker build`, tags `fleetpulse:sha-<image id>`, `kind load docker-image` (falls back to an image archive) |
| `install-deps.sh` | random dependency passwords (Secrets in `fleetpulse-deps`), applies `dependencies.yaml`, waits |
| `create-dev-secret.sh` | `fleetpulse/fleetpulse-secrets` from random values (reused on re-runs, never printed or written to the repo) |
| `install-keda.sh` | KEDA chart `kedacore/keda` (via `--repo`, version pinned) into namespace `keda` |
| `install-app.sh` | `helm upgrade --install` with `values-kind.yaml` (`WITH_KEDA=1`; `ENABLE_RETENTION_WORKER=1` deploys the worker while `RETENTION_ENABLED` stays false; `EXTRA_HELM_ARGS="..."`) |
| `install-monitoring.sh` | optional Prometheus in `monitoring` using `deploy/prometheus/scrape-config.yaml`; checks every target is up |
| `smoke-test.sh` | see below |
| `cleanup.sh` | `kind delete cluster --name fleetpulse` **only** |

The smoke test checks: every Deployment Available; `alembic current` at head;
API `/health/live` and `/health/ready` through a port-forward (plus a 400 for
an unlisted Host header and `/metrics` token enforcement); `/health/live` and
`/health/ready` of every worker (via `kubectl exec`); and an end-to-end run
inside the API pod (login as bootstrap admin, create vehicle, ingest a GPS
event, wait until the gps-worker has projected it into Redis). `SMOKE_E2E=0`
skips the last step.

Manual access:

```bash
kubectl --context kind-fleetpulse -n fleetpulse port-forward svc/fleetpulse-api 8000:8000
curl http://localhost:8000/health/ready
kubectl --context kind-fleetpulse -n fleetpulse port-forward deploy/fleetpulse-gps-worker 9100:9100
curl http://localhost:9100/health/ready
# bootstrap admin password (email admin@fleetpulse.dev)
kubectl --context kind-fleetpulse -n fleetpulse get secret fleetpulse-secrets \
  -o jsonpath='{.data.AUTH_BOOTSTRAP_ADMIN_PASSWORD}' | base64 -d
```

After application changes: `bash deploy/kind/scripts/build-load-image.sh &&
bash deploy/kind/scripts/install-app.sh && bash deploy/kind/scripts/smoke-test.sh`
(the content-addressed image tag rolls the pods automatically).

Clean up: `bash deploy/kind/scripts/cleanup.sh` (or `cleanup.ps1`) deletes only
the `fleetpulse` kind cluster. Docker volumes, Compose containers and other
clusters are untouched; the local `fleetpulse:*` images are kept.

**Release test.** `python deploy/kind/release_test.py` uses a cluster of its own with a
random name, installs the previous release and upgrades it to this one. See
[`docs/releases.md`](../docs/releases.md#release-test).

## 7. Chart validation

```bash
helm lint deploy/helm/fleetpulse [-f <values file>]
helm template fleetpulse deploy/helm/fleetpulse -f <values file> [--set keda.enabled=true] \
  | kubeconform -strict -summary -kubernetes-version 1.33.0 \
      -schema-location default \
      -schema-location 'https://raw.githubusercontent.com/datreeio/CRDs-catalog/main/{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json'
# Unsafe values (PLAINTEXT in production, missing Secrets, min ISR > RF, ...)
# must fail to render. `helm lint` reports template `fail` calls only as [INFO]
# and still passes, so CI renders instead:
bash deploy/helm/check-render-failures.sh [helm-binary]
# The partition guard:
helm template x deploy/helm/fleetpulse --set keda.enabled=true --set gpsWorker.keda.maxReplicaCount=4
# -> Error: gpsWorker.keda.maxReplicaCount (4) exceeds kafka.gpsPartitions (3) ...
```

## 8. Known limitations

* Pod DNS scraping needs IPv4 pods and cluster DNS pod records (CoreDNS
  `pods insecure`/`pods verified`, the default in kubeadm, Kind, EKS, AKS;
  check yours). Without them, set `metrics.allowPodDnsHosts=false` and scrape
  the API through a sidecar or an ingress-local path of your choice.
* No ServiceMonitor is rendered (no Prometheus Operator CRD dependency); the
  relabelling in `deploy/prometheus/scrape-config.yaml` translates directly to
  ServiceMonitor `relabelings`.
* The Kind dependencies are ephemeral (`emptyDir`): deleting their pods loses
  data. They are for local testing only.
* `secret.create` Secrets are hook resources and survive `helm uninstall`.
* Enabling KEDA on an existing release drops `spec.replicas` from the
  Deployments; Kubernetes resets them to 1 until the HPA acts (seconds).
