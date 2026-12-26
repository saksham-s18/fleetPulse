# Releasing FleetPulse

How a version is numbered, prepared, installed, upgraded and taken back, and what has to
be true before it goes to production.

- [Versions](#versions)
- [Prepare a release](#prepare-a-release)
- [First installation](#first-installation)
- [Upgrade](#upgrade)
- [Rollback](#rollback)
- [Upgrade notes](#upgrade-notes)
- [Release test](#release-test)
- [Release-readiness checklist](#release-readiness-checklist)

## Versions

One version covers the API, the workers, the control tower and the chart, because they
are tested together. It is written in `pyproject.toml`, `app/core/config.py`,
`frontend/package.json` and `Chart.yaml` (`version` and `appVersion`); a unit test fails
when they differ. Before 1.0, the second number is the milestone: M13 is `0.13.0`. The
third is for fixes without a migration.

A release consists of the commit on `main`, two images and the chart in that commit.
Refer to images by digest in production: a tag can be moved.

**Two rules make a rollback possible:**

1. **The schema only grows.** The previous release has to work on the new schema, because
   its pods run on it during every upgrade and after every rollback. Remove a column or
   table only in a release after the last one that used it.
2. **One release at a time.** Upgrades are tested from the previous release only. To skip
   one, install each in turn.

## Prepare a release

1. Raise the version in all places named above.
2. Set `PREVIOUS` in [`deploy/kind/release_test.py`](../deploy/kind/release_test.py) to the
   commit of the release that is in production.
3. Write the [upgrade notes](#upgrade-notes).
4. Merge when CI is green. It runs every test, scans dependencies, images, manifests and
   the history for secrets, and performs the [release test](#release-test).
5. Build both images from the merged commit, push them to your registry and note the
   digests:
   ```bash
   docker build --pull -t registry.example.com/fleetpulse:0.12.0 .
   docker build --pull -t registry.example.com/fleetpulse-web:0.12.0 frontend
   ```
6. Install it in staging and go through the [checklist](#release-readiness-checklist).

**Images age.** Release at least once a month even if nothing changed: a new build picks up
the security updates of its base images. CI fails when an image contains a critical or
high vulnerability for which an update exists. Findings without an update do not fail it;
the Debian base of the backend always has some. List them with
`grype fleetpulse:<version>` before you accept a release.

CI publishes nothing and deploys nothing. Both need credentials that this repository
does not have, and a decision by a person.

## First installation

Needed beforehand: PostgreSQL 16, Redis 7, Kafka 3.9 with three brokers, Kubernetes 1.27
or newer with a network plugin that enforces NetworkPolicies, an ingress controller,
Prometheus with kube-state-metrics, and a DNS name with a certificate. FleetPulse
installs none of them. [Sizing](operations.md#sizing-and-scaling-limits) says how large.

**1. Secrets.** Create them from your secret manager (External Secrets, Sealed Secrets,
Vault). Values never go into a values file or into Git.

| Secret | Keys | Read by |
|---|---|---|
| `fleetpulse-secrets` | `DATABASE_URL`, `REDIS_URL`, `AUTH_JWT_SECRET`; optional `METRICS_AUTH_TOKEN`, `INTERNAL_SERVICE_TOKEN`, `AUTH_BOOTSTRAP_ADMIN_EMAIL`, `AUTH_BOOTSTRAP_ADMIN_PASSWORD` | API, workers, migration |
| `fleetpulse-backup` | `PGHOST`, `PGDATABASE`, `PGUSER`, `PGPASSWORD` of a [read-only role](backup-recovery.md#scheduled-backups-in-kubernetes) | Backup job only |
| `fleetpulse-tls` | `tls.crt`, `tls.key` | Ingress controller |
| Kafka and SMTP credentials | See [`deploy/README.md`](../deploy/README.md#kafka-security) and [`notifications.md`](notifications.md) | Only the components that use them |

**2. The claim for backups**, `fleetpulse-backup`:
[Scheduled backups in Kubernetes](backup-recovery.md#scheduled-backups-in-kubernetes).

**3. Values.** Copy `values-production.yaml` and replace every example. These have no safe
default:

| Setting | Why |
|---|---|
| `ingress.host`, `ingress.tls.secretName` | The one address of the control tower and `/api`. Added to `ALLOWED_HOSTS`, and used for links in e-mails |
| `config.TRUSTED_PROXY_CIDRS` | The addresses of the ingress controller's pods. Wrong means that all clients share one sign-in limit, or can forge their address |
| `networkPolicy.ingress.api.from` | The namespace of the ingress controller (default `ingress-nginx`) |
| `networkPolicy.egress.destinations` | Addresses of PostgreSQL, Redis, Kafka and SMTP |
| `kafka.gpsPartitions` | The real number of partitions |
| `database.maxConnections` | `SHOW max_connections;`. The chart refuses values that could need more |
| `web.image`, `image` | Your registry, with digests |

The chart works with any ingress controller that supports `networking.k8s.io/v1`. The
release test uses Traefik. The community project ingress-nginx, the usual choice until
then, was retired in March 2026; do not start with it.

**4. Install:**

```bash
helm upgrade --install fleetpulse deploy/helm/fleetpulse -n fleetpulse --create-namespace \
  -f my-values.yaml --set image.digest=sha256:... --set web.image.digest=sha256:... \
  --wait --timeout 10m
```

The migration runs first. If it fails, nothing is started. Then make the first backup
by hand, sign in as the bootstrap administrator, create a personal administrator, and
remove `AUTH_BOOTSTRAP_ADMIN_PASSWORD` from the Secret.

## Upgrade

1. Read the [upgrade notes](#upgrade-notes) of the new version.
2. Make a backup now and wait for it. It is restored once before it counts:
   ```bash
   kubectl -n fleetpulse create job fleetpulse-backup-before-0-12 --from=cronjob/fleetpulse-backup
   kubectl -n fleetpulse wait --for=condition=complete --timeout=2h job/fleetpulse-backup-before-0-12
   ```
   Coming from a release without this job, use
   [`backup.sh`](backup-recovery.md#make-a-backup).
3. See what will change: `helm template` with the old and the new chart, compared with
   `diff`, or the plugin `helm-diff`.
4. Run the `helm upgrade` command above. The order is fixed: migration, Kafka topics, then
   the API, the workers and the control tower. A new pod has to be ready before an old one
   stops, except for the alert monitor and the retention worker, which pause for a few
   seconds because only one may run.
5. Watch the dashboard until the consumer lag is normal. Sign in, and look at the map.

A browser that has the application open keeps the old version until it is reloaded. That
works, because the API stays compatible with the previous release.

## Rollback

```bash
helm -n fleetpulse history fleetpulse
helm -n fleetpulse rollback fleetpulse <revision> --wait --timeout 10m
```

This takes back images, configuration and manifests. It does **not** take back the
schema, Secrets, Kafka topics or data, and it should not: the previous release works on
the newer schema.

- Prefer a rollback to a hurried fix. It is the same rolling update in the other direction.
- `alembic downgrade` is not part of a rollback. It destroys data
  ([`operations.md`](operations.md#releases-and-rollback)).
- If the new release has damaged data, a rollback does not repair it: stop the writers and
  [restore](backup-recovery.md#restore).

## Upgrade notes

### 0.13.0 (M13), from M12

One migration, `c5a1d8f37e62`: two columns with constant defaults on `geofences`, and an
index on `maintenance_records`, which blocks writes to that table for as long as reading it
once takes. The head of the migration file says how to avoid that on a large table.

| Change | What to do |
|---|---|
| Geofences, routes, maintenance of the fleet and the organization are managed in the control tower | Nothing. What a role may do has not changed |
| Crossing a geofence can notify people | Nothing. It is off for every existing geofence; switch it on where you want it |
| Crossings are recorded in the event log | Nothing. The previous release ignores these events, so a rollback stays possible |
| `/shipments/{id}/locations/history` also returns positions that name no shipment, reported by the assigned vehicle during the journey | Clients that expect only positions with a shipment should filter for it |
| E-mailed invitations link to `/invitation` in the control tower | Set `APP_PUBLIC_URL`, as before |
| The sign-in page offers to create an organization if `ORGANIZATION_SELF_REGISTRATION_ENABLED` is on | Decide whether it should be on. The default is off |

### 0.12.0 (M12), from M11

No migration. The schema stays at `b7e2f4a90c13`.

| Change | What to do |
|---|---|
| The chart installs the control tower (`web.enabled`, on by default) | Build and push `fleetpulse-web`, set `web.image` |
| The chart can create the Ingress (`ingress.enabled`; on in the staging and production values) | Set the host, the certificate and `TRUSTED_PROXY_CIDRS`, or leave it off and keep your own |
| `ALLOWED_HOSTS` in the staging and production values no longer names a host for the API alone | If your devices use such a name, keep it in the list and keep your Ingress for it |
| Scheduled backups (`backup.enabled`; on in the staging and production values) | Create the Secret and the claim, both `fleetpulse-backup` |
| Workers open far fewer database connections (`workerDefaults.dbPool`) | Nothing. Before, the production values could ask for about 540, more than most servers allow |
| New alerts in `deploy/prometheus/kubernetes-rules.yml` | Install kube-state-metrics and load the file |

A rollback to M11 removes the control tower, the Ingress and the backup job, because M11
had none in its chart. The claim with the backups stays. Until you upgrade again, publish
the API and the control tower the way you did before.

## Release test

```bash
python deploy/kind/release_test.py
```

creates a Kind cluster of its own, installs the previous release from its commit, and
puts this one through everything described above: upgrade, access over HTTPS, a change
under traffic, backups that succeed and fail, a rollback, the loss of PostgreSQL and
Redis, and a clean installation. Then it deletes the cluster. It touches no other
cluster, container or volume. It needs Docker, kind, Helm, kubectl, Git, OpenSSL and
about 4 GB of memory. CI runs it for every pull request.

**Recorded** on 25 December 2026, M11 (`0dbf6de`) to 0.12.0: one Windows workstation, one
Kind node with Kubernetes 1.37, PostgreSQL 16, Redis 7.4, one Kafka 3.9 broker, Traefik
3.8, two organizations. **47 of 47 checks passed in 338 s.**

| Step | Result |
|---|---|
| Upgrade from M11 | 23 s, no container restarted, all events from before stored once |
| Access over HTTPS | Control tower and `/api` on one host; HTTP redirected; metrics, health and API documentation not reachable; session cookie `Secure`, `HttpOnly`, `SameSite=Strict`; a forged client address did not get around the sign-in limit |
| Work of two organizations | Map, shipment, notification, analytics and CSV report; nothing visible to the other |
| Change of configuration under traffic | 560 requests during the rolling update, none failed |
| Backup | Made, restored in the job, marked as verified |
| Backup that cannot connect | Job failed; alert after 35 s; ended after the next success |
| Rollback to M11 | 14 s; M11 stored new events on the schema of this release |
| PostgreSQL and Redis lost | 36 s until it served again, all 64 events there; [details](backup-recovery.md#release-test) |
| Clean installation | 15 s, no container restarted |

These are times of an almost empty system on one machine. They show that the procedures
work, not how long yours will take, and nothing about availability.

## Release-readiness checklist

**The version**

- [ ] CI is green on the commit that is released, including the release test
- [ ] Upgrade notes written; migrations only add
- [ ] Images built from that commit, pushed, referred to by digest

**The environment** (once, and after every change to it)

- [ ] Secrets come from a secret manager. No default or example credential is in use
- [ ] The certificate is valid and renewed automatically
- [ ] `https://<host>/` shows the sign-in page; `http://` redirects; `/metrics` and `/docs`
      show the application, not the API
- [ ] Two sign-ins from different networks appear in the audit log with different
      addresses (`TRUSTED_PROXY_CIDRS`)
- [ ] NetworkPolicies are enforced: a pod in another namespace cannot reach
      `fleetpulse-api:8000`
- [ ] PostgreSQL: continuous archiving is on, `max_connections` fits, TLS is on
- [ ] Kafka: replication 3, `min.insync.replicas` 2, a principal per component
- [ ] Prometheus reads every target, and a test alert reached the person on call

**Recovery**

- [ ] The last scheduled backup is verified and younger than 26 hours
- [ ] A copy of it is outside this cluster and its provider account
- [ ] A backup of **this** environment was restored, and the time it took is written down
- [ ] Recovery targets are agreed with whoever answers for the data

**The people**

- [ ] Someone is on call, can reach the cluster, and has read [`runbooks.md`](runbooks.md)
- [ ] Someone decided on the release and knows the revision to go back to
