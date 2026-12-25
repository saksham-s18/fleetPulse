# Backup and recovery

What to back up, how to prove that a backup works, how to restore it, and what was
measured when we did.

| Store | Role | Backup | If it is lost |
|---|---|---|---|
| PostgreSQL | Source of truth | Required | Restore, then let Kafka fill the gap |
| Kafka | Buffer; keeps GPS events for 7 days (`KAFKA_GPS_RETENTION_MS`) | None; replication 3 in production | Events not yet stored are lost |
| Redis | Projection of the latest positions, rate-limit counters | None | [Rebuild](#rebuild-redis-from-postgresql) |

## Backup policy

FleetPulse does not run PostgreSQL in production: the Helm chart expects an existing
server. Use two independent kinds of backup.

| | Continuous archiving (primary) | Logical dump (second copy) |
|---|---|---|
| Made by | The provider's point-in-time recovery, or pgBackRest / WAL-G | `ops/backup/backup.sh` |
| Loses at most | Seconds to minutes | Everything since the last dump, except what Kafka still holds |
| Protects against | Server loss, mistakes noticed quickly | Loss of the provider account, corruption that archiving copied too |
| Frequency | Continuous | Daily, and before every migration |
| Keep | At least 7 days | 7 daily, 4 weekly, 12 monthly |

These periods are a starting point. Decide them with whoever answers for the data,
and remember that a backup keeps personal data beyond the deletion periods in
FleetPulse's own retention settings.

On Kubernetes the chart makes the daily dump ([below](#scheduled-backups-in-kubernetes)).
Elsewhere, run `ops/backup/scheduled.sh` from cron or your backup system, and alert when
it fails or when no new dump has appeared for 26 hours.

**Store dumps** encrypted, outside the database's own account or region, and
readable by few people. They contain e-mail addresses, positions, password hashes
and credential hashes. The scripts create the files readable by their owner only.

## Recovery targets

| | Target | Rests on |
|---|---|---|
| Positions lost (RPO) | None, if Kafka survives and the backup is younger than `KAFKA_GPS_RETENTION_MS` (7 days) | Tested: [release test](#release-test) and [rehearsal](#recorded-rehearsal) |
| Everything else lost (RPO), from a dump | Up to 26 hours: shipments, vehicles, members, preferences since the last dump | The daily schedule, and the alert on a missing backup |
| Everything else lost (RPO), with continuous archiving | What your provider guarantees | **Not part of FleetPulse and not tested here** |
| Time to recover (RTO) | 1 hour for a database of up to 10 GB | A target, not a measurement. Tests had a few megabytes. Measure it with your own data |

If losing a day of shipments is not acceptable, you need continuous archiving. FleetPulse
does not provide point-in-time recovery or high availability of PostgreSQL, Kafka or Redis;
the services you connect have to.

## Scheduled backups in Kubernetes

`backup.enabled=true` installs a CronJob (default 02:30 UTC). Every run

1. dumps the database with a role that can only read,
2. restores the dump into a PostgreSQL server that exists only inside the pod, and compares
   checksum, schema revision and the rows of every table,
3. marks the dump as verified, and only then deletes what retention no longer needs.

Any failure fails the job and deletes nothing. `FleetPulseBackupFailed` reports it, and
`FleetPulseBackupMissing` reports 26 hours without a success
([runbook](runbooks.md#runbook-backup-failed-or-missing)). Both need kube-state-metrics.

Once, before you enable it:

```sql
CREATE ROLE fleetpulse_backup LOGIN PASSWORD '...';
GRANT pg_read_all_data TO fleetpulse_backup;
```

Put the connection into the Secret `fleetpulse-backup` (`PGHOST`, `PGDATABASE`, `PGUSER`,
`PGPASSWORD`; optionally `PGPORT` and `PGSSLMODE`), and create the volume with
[`deploy/backup/claim.yaml`](../deploy/backup/claim.yaml):

```bash
kubectl apply -f deploy/backup/claim.yaml   # choose storage class and size first
```

The claim does not belong to the Helm release on purpose: upgrades, rollbacks and
`helm uninstall` cannot touch the backups.

| Setting | Default | Meaning |
|---|---|---|
| `backup.schedule` | `30 2 * * *` | UTC |
| `backup.keep.daily`, `weekly`, `monthly` | 7, 4, 12 | The newest verified dump of so many days, weeks and months |
| `backup.verify` | `true` | Restore every dump once |
| `backup.workVolume.sizeLimit` | `20Gi` | Room for the restored database |
| `backup.tls.caSecret` | none | Certificate authority of the server; turns on `verify-full` |

**One volume is one place.** It protects against a damaged or deleted database, not
against the loss of the cluster or the account. Copy the directory to storage elsewhere
(volume snapshots into another account, or an object-storage sync). FleetPulse does not
do that, and does not notice when it stops.

## Make a backup

The tools must be at least as new as the server. The `postgres:16-alpine` image has
all of them. Connection settings come from the usual `PG*` variables or `PGPASSFILE`,
never from arguments.

```bash
docker run --rm -v "$PWD/ops/backup:/scripts:ro" -v /srv/backups:/backups \
  -e PGHOST -e PGUSER -e PGPASSWORD -e PGDATABASE=fleetpulse \
  --entrypoint bash postgres:16-alpine /scripts/backup.sh /backups
```

This writes two files. The application can go on working meanwhile.

- `fleetpulse-<UTC time>.dump`: `pg_dump` custom format, compressed
- `fleetpulse-<UTC time>.manifest`: time, schema revision, exact number of rows in
  every table, server version and SHA-256 of the dump. The counts come from the same
  database snapshot as the dump.

The manifest is written last. A dump without one is an interrupted backup, and
`restore.sh` refuses it.

## Prove that backups work

```bash
PGDATABASE=fleetpulse ops/backup/rehearse.sh [file.dump]
```

restores a dump (a fresh one if you name none) into a database that the script
creates, compares schema revision and row counts, and drops that database. It only
reads the original. Do it monthly with a real backup, on a separate server, and
write down how long it took: that is your recovery time.

`python deploy/rehearsal/rehearse.py` rehearses the whole procedure below with a
complete, isolated FleetPulse. CI runs it for every pull request.

## Restore

Never restore over a database that exists. `restore.sh` refuses a target that
contains any table.

1. **Stop everything that writes**: the API and all workers. Kafka may keep running.
2. **Create a new database** next to the damaged one, and keep the damaged one until
   the incident is closed:
   ```sql
   CREATE DATABASE fleetpulse_restored TEMPLATE template0;
   ```
3. **Restore**. The script checks the checksum, restores in one transaction, and
   compares schema revision and row counts with the manifest:
   ```bash
   PGDATABASE=fleetpulse_restored ops/backup/restore.sh --hold-email /backups/<file>.dump
   ```
   In Kubernetes, do this [from the backup volume](#restore-from-the-backup-volume).
   With point-in-time recovery, use the provider's procedure instead and continue
   with step 4.
4. **Check the schema** with the release you are about to start: `alembic current`,
   then `alembic upgrade head` if the backup is older than the release, then
   `alembic check`.
5. **Fill the gap from Kafka** ([below](#fill-the-gap-from-kafka)), while the
   consumers are still stopped.
6. **Point `DATABASE_URL`** at the new database, and set `EMAIL_PROVIDER=disabled`
   for now. **Point the backups there too** (`PGDATABASE` in `fleetpulse-backup`), or they
   go on saving the damaged database, without an error.
7. **Start** the API and the workers. Wait until the lag of both consumer groups is 0.
8. **[Rebuild Redis](#rebuild-redis-from-postgresql)**.
9. Work through [After a restore](#after-a-restore). Then turn e-mail on again.

### Restore from the backup volume

In Kubernetes, steps 1 and 3 are:

```bash
kubectl -n fleetpulse scale deploy --replicas=0 -l app.kubernetes.io/instance=fleetpulse
kubectl -n fleetpulse create secret generic fleetpulse-restore --from-env-file=restore.env
kubectl apply -f deploy/backup/restore-job.yaml
kubectl -n fleetpulse logs -f job/fleetpulse-restore
```

`restore.env` holds `PGHOST`, `PGUSER` and `PGPASSWORD` of the role that owns the
application's database; the role for backups can only read. The job lists the volume and
restores the newest verified dump into `fleetpulse_restored`. To take another one, set
`DUMP` in [`restore-job.yaml`](../deploy/backup/restore-job.yaml).

Start the applications again (steps 6 and 7) with the usual `helm upgrade`, after
changing `DATABASE_URL` in `fleetpulse-secrets` and `PGDATABASE` in `fleetpulse-backup`.
Backups are named after their database, so retention leaves those of the old one alone;
delete them by hand when you no longer need them. It runs the migrations and brings back
the replicas. Afterwards delete the job, the Secret and `restore.env`. The
[release test](#release-test) follows exactly these steps.

### Fill the gap from Kafka

GPS events that arrived after the backup are still in Kafka, for as long as
`KAFKA_GPS_RETENTION_MS` allows. The consumer groups have already passed them, so
move both back to shortly before the backup (`created_at` in the manifest; the
margin covers clock differences):

```bash
for group in fleetpulse-gps-processors fleetpulse-evaluation; do
  kafka-consumer-groups.sh --bootstrap-server "$KAFKA" --group "$group" \
    --topic gps.events --reset-offsets --to-datetime 2026-01-31T01:59:00.000 --execute
done
```

Kafka refuses this while a consumer of the group is running. Use your own names if
`KAFKA_CONSUMER_GROUP_ID` or `KAFKA_EVALUATION_CONSUMER_GROUP_ID` are set. Events
that the backup already contains are recognized by their `event_id` and are not
stored twice.

### After a restore

The restored database does not know what happened after the backup.

- **Access that was withdrawn since is valid again.** This affects deactivated users,
  changed passwords and roles, removed members, suspended organizations, revoked
  device credentials and revoked invitations. Withdraw it again before you open the
  API to clients. The application logs of the period and the notes of your support
  team are the sources, because the audit log was restored too.
- **End all sessions**, because a sign-out since the backup is forgotten as well.
  Everyone has to sign in again:
  ```sql
  UPDATE refresh_tokens SET revoked_at = now() WHERE revoked_at IS NULL;
  UPDATE users SET token_version = token_version + 1;
  ```
- **E-mails queued at the time of the backup** have probably been sent since.
  `--hold-email` marks them `dead` with the reason `restored`, so that nobody gets
  them twice. An administrator can send a single one again.
- **Events from the gap are evaluated again** and create their notifications again.
  With `EMAIL_PROVIDER=disabled` until the lag is 0, they appear in the app only.
- **Changes made through the API since the backup are lost**: shipments, vehicles,
  assignments, members, preferences. Kafka carries positions only. Positions of a
  vehicle or an assignment created since the backup go to the dead-letter topic; enter
  the missing records again, then replay those messages
  ([Dead letters](runbooks.md#runbook-dead-letters-accumulating)).

## Rebuild Redis from PostgreSQL

Start a rebuild as a user with the platform role `replay_operator`; administrators do
not have this permission by default:

```bash
curl -X POST "$API/api/v1/replay-jobs" -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" -d '{"kind": "rebuild"}'
```

The replay worker fills a second namespace, checks it, and switches over atomically.
Positions that arrive meanwhile are written to both and never replaced by older ones.
Each position keeps its vehicle, and access is checked against PostgreSQL on every
request, so a rebuild cannot show it to another organization. Details:
["Safe full projection rebuild"](../README.md#safe-full-projection-rebuild).

Until the job has finished, `GET /locations/{vehicle_id}` answers 404 for vehicles
that have not reported since. Everything that reads PostgreSQL works.

## Recorded rehearsal

24 December 2026, `deploy/rehearsal/rehearse.py`, schema revision `b7e2f4a90c13`: one
Windows workstation with Docker Desktop; PostgreSQL 16, Redis 7.4 and one Kafka 3.9
broker; two organizations. **28 of 28 checks passed in 198 s.**

| Step | Result |
|---|---|
| Migration from an empty database, then a second time | Succeeded; the second run changed nothing |
| API and 6 workers started together | All ready |
| Position sent to the API → Kafka → PostgreSQL | 20 of 20 events stored once |
| GPS worker and evaluation worker killed (`SIGKILL`) while events arrived | All 100 events stored once, 9 s later |
| Kafka stopped | Ingestion refused events; no process restarted; reported as down, then as back 8 s after the restart; all 111 events stored once |
| Redis stopped | Ingestion continued, live positions answered 503; reported as down, then as back at once; 125 of 125 |
| PostgreSQL stopped | Not ready, but alive; reported as down, then as back 12 s after the restart; 135 of 135 |
| Redis emptied, projection rebuilt | Both organizations had their own positions again |
| Backup, 30 more events, database lost, restored | 135 of 165 events, as at the time of the backup; `alembic check` clean |
| Consumer groups moved back, applications started | All 165 events stored once; 16 s from the loss to ready |
| Organizations compared after the rebuild and after the recovery | Nothing mixed up |
| All processes stopped with `SIGTERM` | Exit code 0, within 3 s |

Backup scripts alone, with 300,000 positions (104 MB database, held in memory):
backup 2 s, file 25 MB; restore with verification 3 s; all 41 tables and 300,202 rows
equal. `ops/backup/check.sh` also confirms that a non-empty target, a missing
manifest, a damaged file and differing row counts are refused, and that a backup from
before the notification tables can be restored with `--hold-email`.

## Release test

25 December 2026, [`deploy/kind/release_test.py`](../deploy/kind/release_test.py) in
Kubernetes, with the Helm chart and the manifests of `deploy/backup`. The pods of
PostgreSQL and Redis were deleted with everything in them, 20 events after the last backup.

| | Measured |
|---|---|
| Backup job, with verification | 5 to 10 s |
| Restored from the volume | 44 of 64 events, as at the time of the backup |
| After Kafka filled the gap | 64 of 64, each stored once. No position lost |
| From the loss to serving requests again | 36 s, without the time a person needs to notice and decide |
| Live positions rebuilt in Redis | 33 s later |
| Next backup | Of the new database |

The database had a few megabytes. The time to restore grows with its size.

## Limitations

- The dump is the only copy that FleetPulse makes, on one volume. Copying it elsewhere,
  and noticing when that stops, is up to you.
- Outside Kubernetes nothing reports a missing or failed backup except the exit code of
  `scheduled.sh`.
- These databases were small and local. Do not derive a recovery time for production
  from them; rehearse with your own data.
- `restore.sh` restores in a single transaction, which rules out parallel restore. For
  databases of many gigabytes, rely on point-in-time recovery.
- Matching row counts and a checksum prove that a dump is complete, not that the data
  was right when it was dumped.
- Point-in-time recovery, failover and managed services were not rehearsed.
- Roles and grants are not part of a dump (`--no-owner --no-privileges`): create the
  application's database user on a new server first.
- Restoring the Kafka cluster itself is not covered. With replication 3 and
  `KAFKA_MIN_INSYNC_REPLICAS=2`, it tolerates the loss of one broker.
