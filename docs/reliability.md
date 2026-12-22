# API reliability, hardening and performance (Milestone 4)

This page describes the request-level guarantees added in Milestone 4: what
clients can rely on, what operators must configure, and what was measured
locally. For incident procedures see [`runbooks.md`](runbooks.md).

Everything here was verified on a single developer workstation against the
Docker Compose stack. **None of it is a production capacity or availability
claim.**

## API contract changes

### Breaking or behaviour-visible changes

| Change | Before | Now |
|---|---|---|
| `page` on every paged list (vehicles, drivers, shipments, assignments, alerts, geofences, replay jobs, users, audit events, live locations, GPS history) | Unbounded. `page=10**19` caused a 500 (integer overflow in `OFFSET`). | `1 ≤ page ≤ 10000`, otherwise 422 `validation_error`. OpenAPI advertises `maximum: 10000`. |
| Request body size | Unbounded: the whole body was buffered before validation. | Above `MAX_REQUEST_BODY_BYTES` (default 1 MiB): 413 `payload_too_large`. An oversized `Content-Length` is rejected before reading; a chunked body is cut off once it crosses the limit. |
| Database timeouts and outages | 500 `internal_error`. | 503 `database_timeout` or `database_unavailable` with `Retry-After: 2`. The driver message and host are never returned. |
| Device GPS resend while the first attempt is still being published | Both attempts could publish. | 409 `event_in_flight` with `Retry-After: 1`. Retry with the same `event_id`. |
| Response headers | — | `X-Content-Type-Options: nosniff` on every response. `Cache-Control: no-store` on `/api/` responses that do not set their own. |

Clients that page past 10,000 pages must switch to filtering. For example,
GPS history supports time windows.

### Error codes added

| Status | Code | Meaning | Retry? |
|---|---|---|---|
| 400 | `bad_request` | Malformed `Idempotency-Key`: not visible ASCII, or more than 200 characters. | No, fix the key. |
| 409 | `event_in_flight` | The same GPS `event_id` is being published by another request. | Yes, after `Retry-After`, with the same `event_id`. |
| 409 | `idempotency_resource_gone` | The key's original request created a resource that has since been deleted. `details` names it. | No. |
| 409 | `idempotency_replay_unavailable` | The original response held a secret that is shown only once (device credential issue). `details.credential_id` names the credential that was created. | No. Rotate that credential if the token was lost. |
| 413 | `payload_too_large` | The body exceeds `MAX_REQUEST_BODY_BYTES`. | No. |
| 422 | `idempotency_key_reused` | Same key, different request body or path. | No, use a new key. |
| 503 | `database_timeout` | A statement exceeded `API_DB_STATEMENT_TIMEOUT_MS`, or no pool connection became free within `DB_POOL_TIMEOUT_SECONDS`. | Yes, after `Retry-After`. |
| 503 | `database_unavailable` | PostgreSQL refused or dropped the connection, or is restarting. | Yes, after `Retry-After`. |

## Idempotency keys

`POST /api/v1/geofences` and
`POST /api/v1/vehicles/{vehicle_id}/device-credentials` accept an optional
`Idempotency-Key` header: 1–200 visible ASCII characters, such as a UUID.

**How it works**

- Keys are stored in PostgreSQL (`idempotency_keys`), so they survive restarts
  and are shared by every API process.
- A key is scoped to the authenticated caller **and** the operation. Two
  users, or the same user on two different operations, never collide.
- The first request inserts the key in the same transaction as the resource
  it creates.
  - If that request fails (any non-2xx), the transaction rolls back and the
    key is not recorded, so a retry runs normally.
  - Concurrent requests with the same key queue on the primary key. Exactly
    one creates the resource; the rest wait and then replay it. This was
    tested with 6 concurrent geofence creates and 4 concurrent credential
    issues.
- A replay returns 201 with `Idempotent-Replayed: true` and the **current**
  state of the resource that was created. It does not return a stored copy
  of the first response.
- A key is remembered for `IDEMPOTENCY_KEY_TTL_HOURS` (default 24). After
  that it can be reused. Expired rows are deleted in small batches as new
  keys are written, so no separate cleanup job is needed.

**What it does not do**

- It does not cover other endpoints.
- It does not make a request that is still running visible to a retry. A
  retry simply waits for the first request to commit or roll back.

## Trusted proxies and client addresses

Per-IP protections use the client address: login and device-auth failure
limits, and the audit `ip`.

- **No proxy is trusted by default.** The API process ignores
  `X-Forwarded-For` unless the connecting peer is inside
  `TRUSTED_PROXY_CIDRS`.
  - The Docker image and the Helm chart start uvicorn with
    `--no-proxy-headers`, so the server never applies forwarded headers by
    itself.
- **Set `TRUSTED_PROXY_CIDRS` to exactly your ingress or load-balancer
  source range.** The chart ships an empty value on purpose. The ranges that
  are right for your cluster are not something FleetPulse can know.
  - `*`, `0.0.0.0/0`, `::/0` and unparsable entries are rejected at start-up.
  - Only the right-most untrusted hop is used, so a client cannot forge its
    address by prepending its own `X-Forwarded-For` entry.
- **If you leave it empty behind an ingress,** every client appears to come
  from the ingress address and shares one failure budget. That is safe (no
  spoofing), but an attacker can then lock out legitimate users by burning
  the shared budget. The integration test
  `test_without_proxy_trust_every_client_behind_an_ingress_shares_one_budget` shows
  this.

## Database timeouts

The API engine sets these on every connection:

- `API_DB_STATEMENT_TIMEOUT_MS`: default 15 s.
- `API_DB_IDLE_IN_TRANSACTION_TIMEOUT_MS`: default 60 s.

A runaway query or a stuck transaction therefore cannot hold a pool
connection, or locks, indefinitely. Workers keep the database defaults (no
statement timeout), because batch operations such as retention and
remediation legitimately run longer.

## GPS duplicate guard (Redis)

The API's duplicate guard is now atomic, implemented as Lua scripts:

1. A request **claims** the `event_id` for `GPS_INGEST_DEDUPE_CLAIM_SECONDS`
   (default 60). The claim must exceed `KAFKA_DELIVERY_TIMEOUT_SECONDS`; the
   configuration enforces this.
2. It publishes to Kafka.
3. It **promotes** the claim to "accepted" for `GPS_INGEST_DEDUPE_TTL_SECONDS`.
   If publishing failed, it **releases** the claim so the device can retry at
   once.

A concurrent resend sees the claim and gets 409 `event_in_flight`. In a test
with 8 concurrent identical requests, exactly one event was published.

The guard is an optimisation, not the guarantee:

- If Redis is down or loses its keys, resends are published again.
- The GPS consumer's unique `event_id` constraint in PostgreSQL is what
  prevents a duplicate row.
- Delivery is at least once.

## Rate limits during a Redis outage

The shared Redis limiters fall back to an in-process limiter when Redis is
unreachable. Each process enforces `limit / RATE_LIMIT_FALLBACK_REPLICAS`
(at least 1), so the fleet-wide total stays near the configured limit.

- Set this to the maximum number of API processes that can run at once.
  The Helm chart derives it from `api.replicaCount` plus the rolling-update
  surge.
- The fallback is **bounded but not equivalent** to the distributed limiter:
  - Traffic spread over processes is counted separately.
  - Budgets reset when a process restarts.
- `fleetpulse_rate_limit_backend_fallbacks_total` counts fallback decisions.
  The `FleetPulseRateLimitFallback` alert fires after 10 minutes.
- GPS ingestion is deliberately **not** blocked during the outage.

## New configuration

| Variable | Default | Purpose |
|---|---|---|
| `MAX_REQUEST_BODY_BYTES` | `1048576` | Request body limit (1 KiB – 64 MiB). |
| `TRUSTED_PROXY_CIDRS` | empty | Comma-separated proxy ranges whose `X-Forwarded-For` is honoured. |
| `API_DB_STATEMENT_TIMEOUT_MS` | `15000` | Per-statement limit for API connections (0 disables). |
| `API_DB_IDLE_IN_TRANSACTION_TIMEOUT_MS` | `60000` | Idle-in-transaction limit for API connections. |
| `GPS_INGEST_DEDUPE_CLAIM_SECONDS` | `60` | In-flight claim lifetime. Must exceed the Kafka delivery timeout. |
| `RATE_LIMIT_FALLBACK_REPLICAS` | `1` (Helm: computed) | Divisor for per-process fallback budgets. |
| `IDEMPOTENCY_KEY_TTL_HOURS` | `24` | How long idempotency keys are remembered. |

## Observability added

`fleetpulse_db_pool_connections{component, state}` reports, at scrape time,
the pool of each process:

- `component`: `api` or `worker`.
- `state`:
  - `in_use`: checked out.
  - `idle`.
  - `overflow`: connections opened beyond `DB_POOL_SIZE`.
  - `capacity`: `DB_POOL_SIZE + DB_MAX_OVERFLOW`.

When `in_use` sits at `capacity`, requests queue for a connection and then
fail with 503 `database_timeout`. Before Milestone 4 there was no pool
visibility at all.

`fleetpulse_idempotency_requests_total{operation, outcome}` counts idempotent
requests:

- `operation`: `geofence.create` or `device_credential.issue`.
- `outcome`: `executed` (including an expired key reclaimed), `replayed` or `key_reused`.

## Local performance baseline

### What was measured and how

The harness is `loadtest/run_load.py`. It uses asyncio and `httpx2` and
needs no extra dependency. k6 is not installed here and the repository had no
k6 scripts. For each scenario it runs N concurrent virtual users in a closed
loop for 30 s, then reports:

- throughput
- p50, p95 and p99 latency
- status codes

Resources were sampled every 2 s:

- `docker stats` for the containers
- process CPU and RSS for the host processes
- `fleetpulse_db_pool_connections`
- `fleetpulse_kafka_consumer_lag`
- Redis `used_memory`

| Item | Value |
|---|---|
| Host | Intel i7-13700HX (24 logical CPUs), 15.7 GiB RAM, Windows 11 |
| Docker | Docker Desktop 29.6.2, WSL2 kernel 6.6.87; VM: 24 CPUs, 7.6 GiB. No container CPU or memory limits. |
| Dependencies | `postgres:16-alpine`, `redis:7.4.2-alpine`, `apache/kafka:3.9.0` (single broker, 3 partitions) from `compose.yaml` |
| API | One process, as in the Docker image. **Host runs:** Python 3.12.12 on Windows (asyncio Proactor loop), uvicorn 0.54. **Container run:** the `fleetpulse` image (Linux, uvloop and httptools), uvicorn 0.58. |
| Pools | `DB_POOL_SIZE=5`, `DB_MAX_OVERFLOW=10` (defaults) |
| Dataset | About 10,450 vehicles, 3,626 shipments, about 2,500 pre-existing telemetry rows. Each harness run adds 20 vehicles with device credentials. History and nearby read those vehicles after the ingest scenario populated them (about 12,000 events in total). |
| Isolation | Separate topic, consumer group and Redis prefix for the benchmark. Everything created was deleted afterwards. |
| Rate limits | Device ingest limit raised to 60,000/min so that the limiter does not cap throughput. All other settings were defaults. |

The scenarios, each with an authenticated admin JWT unless noted:

- `device_ingest`: device-token authentication, per-vehicle rate limit,
  atomic duplicate claim, Kafka publish with `acks=all`, then promotion of the
  claim.
- `vehicle_list` and `shipment_list`: page size 20.
- `nearby`: Redis GEO search, 10 km radius, up to 50 results.
- `history`: 50 rows for one vehicle.
- `login`: argon2 password verification.

### Results

**A. Host API, `DATABASE_URL` host = `localhost`.** p99 was about 2.15 s
in every scenario. The cause was not FleetPulse:

- On this Windows host `localhost` resolves to `::1` first. The refused IPv6
  connect takes about 2.05 s (measured directly) before IPv4 is tried.
- Each *new* pool connection therefore cost 2 s.
- With concurrency above `DB_POOL_SIZE`, overflow connections are opened and
  closed continuously, so many requests paid it.

See Troubleshooting in the README. Runs B and C use `127.0.0.1`.

**B. Host API on Windows, `127.0.0.1`.** Full scenario set, with the GPS
worker consuming:

| Scenario | c | req/s | p50 ms | p95 ms | p99 ms | errors |
|---|---|---|---|---|---|---|
| device_ingest | 10 | 73.7 | 132 | 184 | 220 | 0 |
| vehicle_list | 10 | 78.7 | 119 | 200 | 245 | 0 |
| shipment_list | 10 | 76.2 | 125 | 196 | 232 | 0 |
| nearby | 10 | 38.8 | 243 | 390 | 571 | 0 |
| history | 10 | 66.4 | 141 | 233 | 289 | 0 |
| login | 10 | 10.4 | 926 | 1311 | 1551 | 0 |
| device_ingest | 50 | 67.5 | 727 | 1012 | 1221 | 0 |
| vehicle_list | 50 | 78.0 | 551 | 1313 | 1924 | 0 |
| shipment_list | 50 | 83.1 | 526 | 1197 | 1636 | 0 |
| nearby | 50 | 40.6 | 1234 | 1443 | 1507 | 0 |
| history | 50 | 74.3 | 590 | 1330 | 1950 | 0 |
| login | 50 | 10.4 | 4364 | 7255 | 10269 | 0 |

**C. API in its Linux container image.** Read scenarios only (Kafka
disabled), reusing run B's vehicles:

| Scenario | c | req/s | p50 ms | p95 ms | p99 ms | API CPU | CPU per request |
|---|---|---|---|---|---|---|---|
| vehicle_list | 10 | 163.2 | 58 | 90 | 125 | 102% | 6.2 ms |
| shipment_list | 10 | 143.6 | 65 | 110 | 151 | 101% | 7.0 ms |
| nearby | 10 | 89.8 | 107 | 153 | 195 | 101% | 11.2 ms |
| history | 10 | 110.2 | 83 | 149 | 199 | 111% | 10.1 ms |
| login | 10 | 12.9 | 754 | 1038 | 1165 | 276% | 214 ms |
| vehicle_list | 50 | 148.0 | 240 | 868 | 1313 | 101% | 6.8 ms |
| shipment_list | 50 | 147.0 | 243 | 897 | 1321 | 101% | 6.8 ms |
| nearby | 50 | 88.4 | 539 | 759 | 832 | 100% | 11.3 ms |
| history | 50 | 152.4 | 259 | 787 | 1104 | 120% | 7.9 ms |
| login | 50 | 16.4 | 2806 | 5179 | 6855 | 299% | 182 ms |

Every request in every run succeeded: no 4xx or 5xx.

**Resources** (run B, then C):

- **API process:** at one core whenever it was busy (100–120% including I/O
  threads). Login reached 200–300%, because argon2 runs in threads. RSS was
  91–180 MiB.
- **PostgreSQL:** 15–20% CPU on average, peaking at 63% at 163 req/s of
  `vehicle_list`; 55–72 MiB.
- **Redis:** under 7% CPU and under 15 MiB used memory.
- **Kafka:** about 20–30% average, with short peaks near 200%; about 1.1 GiB.
- **API pool:** at c=10 about 7 of 15 connections in use, with overflow
  churning. At c=50 it was **saturated (15 of 15) for list and history
  scenarios.** Requests queued for a connection, but none waited past
  `DB_POOL_TIMEOUT_SECONDS`.

**D. Kafka lag and GPS worker throughput.** One worker, on the Windows host:

- During run B ingest (about 70 events/s) lag peaked at 662 messages and
  returned to 0 while ingest was still running.
- Drain test: the worker was stopped while 3,331 events were published, then
  started.
  - It joined the group after about 20 s.
  - It drained the backlog at about **67 events/s**: 2,905 events in 43.2 s,
    sequential processing with `max_poll_records=1`.
  - Lag finished at 0 on all 3 partitions.

### Interpretation

- **One API process is CPU-bound.** It uses one event loop and spends about
  6–11 ms of CPU per authenticated read on Linux; Windows host runs were about
  2× slower. More concurrency per process adds only queueing latency.
  Capacity scales with processes or replicas, which is what the Helm chart's
  `replicaCount` and HPA/KEDA are for.
- **Login is deliberately expensive.** It costs about 200 ms of CPU
  (argon2), which bounds a process to about 13–16 logins/s and also slows
  other requests on that process while it runs. Access tokens are meant to be
  reused, not re-obtained per request.
- **At high concurrency the default pool (5 + 10) saturates before
  PostgreSQL does.** Size `DB_POOL_SIZE` near the steady per-process
  concurrency to avoid overflow churn. Keep `replicas × (pool + overflow)`
  below PostgreSQL `max_connections`.
- **One GPS worker processes about 70 events/s on this host.** To ingest
  more, add workers up to the partition count, then add partitions.

**These numbers are a single-workstation baseline, not production
capacity.** Production differs in CPU class, network latency to managed
PostgreSQL and Kafka, TLS on every connection, replication (`acks=all` with
3 brokers) and container CPU limits. Repeat the harness in the target
environment before sizing it.

### Reproducing

```bash
# Against a running API; credentials only via environment variables
export LOADTEST_ADMIN_EMAIL=... LOADTEST_ADMIN_PASSWORD=...
python loadtest/run_load.py --base-url http://127.0.0.1:8000 \
  --scenarios device_ingest,vehicle_list,shipment_list,nearby,history,login \
  --concurrency 10 --duration 30 --vehicles 20 --output result.json
# Read-only rerun on the same vehicles
python loadtest/run_load.py --scenarios vehicle_list,history \
  --reuse-vehicles result.json --concurrency 50
```

The harness creates `LOAD-` vehicles, a shipment and device credentials, and
does not delete them. Run it against a disposable environment, or clean up
afterwards. Raise `DEVICE_INGEST_RATE_LIMIT_PER_MINUTE` and `_BURST` for
throughput runs, otherwise the per-vehicle limit (120/min) is what you
measure.
