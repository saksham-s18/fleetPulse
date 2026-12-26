# FleetPulse

FleetPulse is a Real-Time Fleet and Delivery Intelligence Platform. The
repository currently contains these milestones:

- **Milestone 1** — modular FastAPI application, Pydantic Settings, structured
  logging, health probes and a tested toolchain.
- **Milestone 2** — async PostgreSQL connectivity with SQLAlchemy 2.x, asyncpg,
  Alembic migrations and a Docker Compose development database.
- **Milestone 3** — core fleet domain models for vehicles, drivers, shipments
  and historical vehicle assignments.
- **Milestone 4** — versioned REST APIs, validation schemas, repositories,
  service-layer business rules, explicit shipment transitions and assignment
  concurrency protection.
- **Milestone 5A** — a validated GPS event contract and a standalone vehicle
  simulator with predefined routes, deterministic movement and HTTP publishing.
- **Milestone 5B** — a GPS ingestion endpoint (`POST /api/v1/locations`) that
  validates GPS events against the fleet domain.
- **Milestone 5C.1** — a KRaft-mode Apache Kafka broker in Docker Compose and a
  producer that publishes validated GPS events to Kafka before the API answers
  `202 Accepted`.
- **Milestone 5C.2** — a standalone consumer worker with manual offsets,
  in-memory deduplication, bounded retries and an explicit dead-letter topic.
- **Milestone 6.1** — Redis infrastructure and a live-location projection:
  shared async client lifecycle, namespaced latest-location hashes, a GEO
  index and an atomic out-of-order/idempotency contract.
- **Milestone 6.2** — Kafka consumer-to-Redis integration: every successfully
  consumed GPS event updates the live-location hash and GEO index through the
  existing `LiveLocationService`, with explicit applied/duplicate/stale
  handling and Redis failures routed through the existing retry/DLQ policy.
- **Milestone 6.3** — live-location REST APIs: single-vehicle lookup,
  deterministic pagination over the Redis GEO index, and nearby-vehicle
  search with unit conversion and optional stale filtering.
- **Milestone 7.1** — a durable `gps_telemetry` PostgreSQL model with
  `event_id` as the primary key, timezone-aware timestamps, range constraints
  and vehicle/shipment history indexes.
- **Milestone 7.2** — Kafka consumer-to-PostgreSQL persistence: each handled
  event is inserted idempotently before the Redis projection, offsets advance
  only after both stores succeed, and redelivery repairs a missing projection
  without duplicating the durable row.
- **Milestone 7.3** — durable GPS history REST APIs: vehicle and shipment
  history read exclusively from PostgreSQL with inclusive time filters,
  deterministic `recorded_at`/`event_id` ordering and stable pagination.

- **Milestone 7.4** — a standalone replay worker that re-applies durable
  PostgreSQL telemetry to the Redis live-location projection (incremental
  repair; see [GPS replay worker](#gps-replay-worker-milestone-74)).

- **Operational intelligence** — durable managed replay jobs and a safe full
  Redis projection rebuild, circle/polygon geofences with entry/exit detection,
  durable alerts with an acknowledge/resolve lifecycle (geofence, inactivity,
  route deviation), and Prometheus/Grafana observability (see
  [Operational intelligence](#operational-intelligence-replay-jobs-geofences-alerts-observability)).
- **Shipment intelligence (M5)** — versioned route plans, explainable ETAs
  with confidence, delivery-window classification with hysteresis (on time,
  at risk, delayed, severely delayed), trip and stop detection, a durable
  intelligence event log, delay and prolonged-stop alerts, and a deterministic
  scenario simulator that drives the real API. See
  [`docs/intelligence.md`](docs/intelligence.md).
- **Organizations (M6)** — several customers in one deployment with strict
  isolation: organizations, memberships, invitations, five roles, settings,
  lifecycle and an audit history each. See
  [`docs/organizations.md`](docs/organizations.md).
- **Fleet management (M7)** — vehicle and driver profiles, usual drivers,
  maintenance, a device registry with provisioning, health and suspicious-use
  reports, and activity histories. See
  [`docs/fleet-management.md`](docs/fleet-management.md).
- **Production operations (M8)** — worker heartbeats and stall detection,
  dependency reporting, alerts with a runbook each, verified backup and restore,
  and a repeatable deployment and recovery rehearsal. See
  [`docs/operations.md`](docs/operations.md) and
  [`docs/backup-recovery.md`](docs/backup-recovery.md).
- **Notifications (M9)** — in-app notifications and e-mail for fleet events, with
  roles, preferences, retries and delivery tracking, and e-mailed invitations.
  See [`docs/notifications.md`](docs/notifications.md).
- **Analytics and reports (M10)** — fleet use, delivery performance, drivers, routes
  and trends from recorded data, with stated denominators and a status history; CSV
  exports and scheduled reports. See [`docs/analytics.md`](docs/analytics.md).
- **Control tower (M11)** — the web application for dispatchers, fleet managers and
  analysts: overview, live map, shipments, fleet, alerts, notifications, analytics and
  reports, by role and organization. See [`docs/frontend.md`](docs/frontend.md).
- **Production readiness (M12)** — one Helm release with control tower, Ingress and
  verified scheduled backups, alerts from Kubernetes, security scans, and a test that
  installs, upgrades, rolls back, loses and recovers a release. See
  [`docs/releases.md`](docs/releases.md).
- **Complete product (M13)** — organizations, geofences, routes and the maintenance of the
  whole fleet in the control tower, and the complete application on one computer with one
  command. See [`docs/local.md`](docs/local.md).

## Try it

```bash
docker compose -f deploy/local/compose.yaml up -d --build --wait
```

starts everything — web application, API, workers, PostgreSQL, Kafka and Redis — on
<http://localhost:8080>. It needs Docker only. First steps, demo data, vehicles that move,
settings and troubleshooting: [`docs/local.md`](docs/local.md). The rest of this file is about working on
the code and operating it.

## Technology stack

| Concern            | Tool                                    |
| ------------------ | --------------------------------------- |
| Language           | Python 3.12                             |
| Web framework      | FastAPI                                 |
| Validation/models  | Pydantic v2 + Pydantic Settings         |
| Database           | PostgreSQL 16 (Docker Compose locally)  |
| ORM / database     | SQLAlchemy 2.x async API + asyncpg      |
| Migrations         | Alembic                                 |
| Live state         | Redis 7.4 (Docker Compose locally)      |
| Redis client       | redis-py asyncio (`redis.asyncio`)      |
| Message broker     | Apache Kafka 3.9 (KRaft, Docker Compose) |
| Kafka client       | aiokafka (async producer and consumer)  |
| ASGI server        | Uvicorn                                 |
| Linting/formatting | Ruff                                    |
| Static typing      | Mypy (strict)                           |
| Testing            | Pytest + pytest-asyncio + TestClient    |
| GPS simulation     | Python asyncio + standard-library HTTP  |
| Web application    | React 19, TypeScript, Vite, TanStack Query, Leaflet |
| Web tests          | Vitest, Testing Library, Playwright, axe |
| Project config     | `pyproject.toml`                        |

## Prerequisites

- Windows 10/11 with PowerShell 7+ (Windows PowerShell 5.1 also works)
- Python 3.12 installed and available as `py -3.12` or `python`
- Docker Desktop with Docker Compose v2
- Git
- Node.js 22.12 or later, for the web application

Optional: [uv](https://docs.astral.sh/uv/) for faster environment and dependency
management.

## Project layout

```text
fleetpulse/
|-- app/
|   |-- __init__.py
|   |-- main.py                  # App factory, lifespan, routers and handlers
|   |-- api/
|   |   |-- dependencies.py      # Session and service dependencies
|   |   |-- errors.py            # Consistent error envelope and handlers
|   |   |-- security.py          # Auth principal + permission dependencies
|   |   `-- routes/
|   |       |-- alerts.py        # List, inspect, acknowledge, resolve alerts
|   |       |-- assignments.py   # Assignment endpoints and history
|   |       |-- audit.py         # GET /audit-events (audit:read)
|   |       |-- auth.py          # Register, login, refresh, logout, me
|   |       |-- browser_session.py # Cookie session of the web application
|   |       |-- devices.py       # Device registry, provisioning, health
|   |       |-- drivers.py       # Driver endpoints
|   |       |-- fleet.py         # Overviews, activity, pairing, maintenance
|   |       |-- geofences.py     # Geofence CRUD, (de)activation, vehicle states
|   |       |-- health.py        # GET /health/live, GET /health/ready
|   |       |-- invitations.py   # Preview and accept invitations
|   |       |-- locations.py     # GPS ingestion + live-location read endpoints
|   |       |-- metrics.py       # GET /metrics (Prometheus)
|   |       |-- organizations.py # Organization, members, settings, audit
|   |       |-- platform.py      # Create, suspend, reactivate organizations
|   |       |-- replay_jobs.py   # Create, inspect, list, cancel replay jobs
|   |       |-- root.py          # GET /
|   |       |-- shipments.py     # Shipment endpoints and transitions
|   |       |-- users.py         # Admin user provisioning and roles
|   |       `-- vehicles.py      # Vehicle endpoints
|   |-- core/
|   |   |-- config.py            # Pydantic Settings (app + database)
|   |   |-- context.py           # Correlation id context variable
|   |   |-- exceptions.py        # Domain errors mapped to HTTP responses
|   |   `-- logging.py           # Text/JSON logging with correlation ids
|   |-- observability/
|   |   |-- http.py              # Correlation-id and request-metrics middleware
|   |   |-- metrics.py           # Private Prometheus registry and all metrics
|   |   `-- server.py            # /metrics and /health/* for workers
|   |-- infrastructure/
|   |   |-- __init__.py
|   |   |-- database.py          # Async engine, session factory, Base, probes
|   |   |-- kafka.py             # KafkaGpsEventPublisher and topic creation
|   |   |-- kafka_consumer.py    # KafkaGpsConsumer and DLQ transport
|   |   `-- redis.py             # Async Redis client lifecycle and readiness
|   |-- models/
|   |   |-- __init__.py          # Central model registration for Alembic
|   |   |-- enums.py             # Statuses, alert, geofence and job enums
|   |   |-- alert.py             # alerts and alert_transitions
|   |   |-- geofence.py          # geofences and geofence_vehicle_states
|   |   |-- replay_job.py        # replay_jobs (durable job + lease + cursor)
|   |   |-- user.py              # users, user_roles, refresh_tokens, audit_events
|   |   |-- vehicle.py
|   |   |-- driver.py
|   |   |-- shipment.py
|   |   `-- vehicle_assignment.py
|   |-- repositories/
|   |   |-- alert.py             # Idempotent alert creation and lifecycle writes
|   |   |-- assignment.py        # Assignment queries and active checks
|   |   |-- audit.py             # Audit event persistence and paging
|   |   |-- driver.py
|   |   |-- errors.py            # Integrity-error translation
|   |   |-- geofence.py          # Geofence persistence
|   |   |-- gps_telemetry.py     # Idempotent inserts + PostgreSQL history queries
|   |   |-- live_location.py     # Redis hashes, GEO index and atomic update
|   |   |-- projection.py        # Shadow/active namespace pointers and cleanup
|   |   |-- replay_job.py        # Lease-based claim and fenced checkpoints
|   |   |-- shipment.py
|   |   |-- user.py              # User and refresh-token queries
|   |   `-- vehicle.py
|   |-- schemas/
|   |   |-- assignment.py
|   |   |-- audit.py             # Audit event response models
|   |   |-- auth.py              # Login, refresh, logout and token models
|   |   |-- common.py            # Location, request base and Page[T]
|   |   |-- driver.py
|   |   |-- errors.py
|   |   |-- gps.py               # Broker-independent GpsEvent contract
|   |   |-- gps_history.py       # History query and telemetry response models
|   |   |-- health.py
|   |   |-- live_location.py     # Latest-location and GEO result models
|   |   |-- shipment.py
|   |   |-- system.py
|   |   |-- user.py              # User provisioning and read models
|   |   `-- vehicle.py
|   |-- services/
|   |   |-- alert.py             # Alert queries and acknowledge/resolve rules
|   |   |-- assignment.py        # Assignment business rules
|   |   |-- driver.py
|   |   |-- durable_gps_handler.py # PostgreSQL first, then Redis projection
|   |   |-- evaluation_handler.py # Geofence + route-deviation handler
|   |   |-- geofence.py          # Geofence CRUD rules
|   |   |-- geofence_evaluation.py # Per-event evaluation and alert creation
|   |   |-- geofence_state.py    # Pure enter/exit/dwell state machine
|   |   |-- geometry.py          # Haversine, circle, polygon, segment distance
|   |   |-- gps.py               # GPS ingestion: validate, then publish
|   |   |-- gps_consumer.py      # Dedup, retries and quarantine pipeline
|   |   |-- gps_history.py       # PostgreSQL-only history reads and 404 rules
|   |   |-- gps_publisher.py     # GpsEventPublisher protocol and errors
|   |   |-- gps_telemetry.py     # Commit-before-success persistence service
|   |   |-- inactivity_monitor.py # Vehicle-inactivity alerts
|   |   |-- live_location.py     # Validation, mapping and staleness
|   |   |-- live_location_handler.py # GPS event → Redis projection handler
|   |   |-- notifications/       # Dispatch, recipients, e-mail delivery, inbox
|   |   |-- pagination.py
|   |   |-- projection_rebuild.py # Shadow rebuild, verify, activate
|   |   |-- replay.py            # Batch replay of telemetry into Redis
|   |   |-- replay_context.py    # Checkpoint/cancel/stop contract of a job
|   |   |-- replay_jobs.py       # Job create/list/cancel rules
|   |   |-- replay_runner.py     # Claim and execute jobs under a lease
|   |   |-- route_deviation.py   # Corridor deviation and hysteresis
|   |   |-- shipment.py
|   |   |-- shipment_transitions.py
|   |   |-- transactions.py      # Commit/rollback and integrity translation
|   |   |-- audit.py             # Sanitised audit recording
|   |   |-- auth.py              # Login, refresh rotation, replay, logout
|   |   |-- bootstrap.py         # Optional first-run administrator
|   |   |-- users.py             # Admin provisioning and role changes
|   |   `-- vehicle.py
|   |-- security/
|   |   |-- context.py           # Request-scoped actor for attribution
|   |   |-- email.py             # Email normalisation and validation
|   |   |-- passwords.py         # Argon2id hashing and dummy verification
|   |   |-- permissions.py       # Roles, permissions and service grants
|   |   |-- principal.py         # Authenticated caller identity
|   |   |-- rate_limit.py        # In-process login failure limiter
|   |   `-- tokens.py            # JWT access + opaque refresh tokens
|   `-- workers/
|       |-- __init__.py
|       |-- alert_monitor.py     # python -m app.workers.alert_monitor
|       |-- evaluation_worker.py # python -m app.workers.evaluation_worker
|       |-- gps_replay.py        # python -m app.workers.gps_replay
|       |-- gps_worker.py        # python -m app.workers.gps_worker
|       |-- notification_worker.py # python -m app.workers.notification_worker
|       |-- replay_worker.py     # python -m app.workers.replay_worker
|       `-- runtime.py           # Shutdown handlers, worker id, metrics server
|-- alembic/
|   |-- env.py                   # Async migration environment
|   |-- script.py.mako
|   `-- versions/                # Migration revisions (baseline included)
|-- tests/
|   |-- test_api_errors.py       # Error envelope and OpenAPI tests
|   |-- test_auth_primitives.py  # Permissions, tokens, hashing, rate limits, config
|   |-- test_database.py         # Unit tests (no PostgreSQL required)
|   |-- test_dlq_unit.py         # Envelope, payload bounds, cursors, RBAC, replay plan
|   |-- test_gps_ingestion_api.py # GPS endpoint wiring (no PostgreSQL)
|   |-- test_durable_gps_handler.py # PostgreSQL-then-Redis ordering and failures
|   |-- test_gps_consumer_service.py # Dedup, retries and quarantine logic
|   |-- test_gps_live_location_handler.py # Consumer→Redis outcomes and failures
|   |-- test_gps_publish_service.py # Publish ordering and 503 mapping
|   |-- test_gps_history_schema.py # History query validation and serialisation
|   |-- test_gps_schema.py       # GPS contract validation tests
|   |-- test_gps_worker_redis.py # Worker Redis/Kafka lifecycle (no broker)
|   |-- test_health.py           # Unit tests (no PostgreSQL required)
|   |-- test_integrity_errors.py # Constraint translation tests
|   |-- test_kafka_consumer_infra.py # Offset commits and DLQ envelopes (mocked)
|   |-- test_kafka_publisher.py  # Producer config, keying, failures (mocked)
|   |-- test_lifespan_kafka.py   # Producer startup/shutdown lifecycle
|   |-- test_lifespan_redis.py   # Redis client startup/shutdown lifecycle
|   |-- test_live_location.py    # Live-location unit tests (fakeredis)
|   |-- test_live_location_api.py # Read API tests (fakeredis, no server)
|   |-- test_models.py           # Model metadata tests (no PostgreSQL required)
|   |-- test_redis_infrastructure.py # Redis client configuration and readiness
|   |-- test_schemas.py          # Request/response validation tests
|   |-- test_shipment_transitions.py
|   |-- test_simulator.py        # Movement, transport and shutdown tests
|   `-- integration/
|       |-- test_api.py          # REST API tests against real PostgreSQL
|       |-- test_assignment_concurrency.py
|       |-- test_auth_rbac_audit.py # Login, RBAC, audit, service and metrics auth
|       |-- test_database.py     # Real PostgreSQL integration tests
|       |-- test_dlq_registry_replay.py # Registry, replay worker, RBAC against PostgreSQL
|       |-- test_gps_history.py   # Repository + REST history against PostgreSQL
|       |-- test_gps_ingestion.py # GPS ingestion rules against PostgreSQL
|       |-- test_gps_consumer_kafka.py # Consumer, offsets and DLQ (marked kafka)
|       |-- test_gps_consumer_redis.py # Consumer→Redis flow (marked kafka_redis)
|       |-- test_gps_kafka_broker.py # Real broker round trip (marked kafka)
|       |-- test_gps_pipeline_smoke.py # API→Kafka→worker→PostgreSQL+Redis smoke
|       |-- test_gps_publish_api.py  # 202/503 publication semantics
|       |-- test_gps_telemetry_service.py # Durable insert/duplicate mapping
|       |-- test_gps_worker_durability.py # Kafka+PostgreSQL+Redis guarantees
|       |-- test_live_location_redis.py # Real Redis hashes, GEO, paging and freshness
|       |-- test_live_location_api_redis.py # Read API smoke tests against Redis
|       `-- test_models.py       # Constraints and relationship tests
|-- frontend/                    # Web application, its tests and container image
|-- ops/
|   |-- prometheus/              # prometheus.yml (scrape targets), rules.yml
|   `-- grafana/                 # Provisioned datasource and dashboard
|-- simulator/
|   |-- __init__.py
|   |-- __main__.py              # python -m simulator
|   |-- cli.py                   # Arguments, discovery and signal handling
|   |-- demo/                    # Demo data for an organization: seed, check, traffic, reset
|   |-- devices.py               # Device credentials for the time of a run
|   |-- generator.py             # Deterministic event generation
|   |-- geo.py                   # Haversine distance and bearing helpers
|   |-- routes.py                # Predefined routes and interpolation
|   |-- runner.py                # Tick loop, duration and graceful shutdown
|   |-- transport.py             # Publisher protocol, HTTP and dry-run transports
|   `-- vehicles.py              # Active-vehicle discovery via the REST API
|-- alembic.ini
|-- compose.yaml
|-- .env.example
|-- .gitignore
|-- pyproject.toml
`-- README.md
```

## Configuration

Configuration is read from environment variables, then from an optional `.env`
file. Environment variables take precedence. `DATABASE_URL` and `REDIS_URL` are
stored as `SecretStr`, so their values (including any password) are masked in
logs and representations.

| Variable                   | Default                                                  | Notes                                      |
| -------------------------- | -------------------------------------------------------- | ------------------------------------------ |
| `APP_NAME`                 | `FleetPulse API`                                         | FastAPI title                              |
| `APP_VERSION`              | `0.13.0`                                                 | Reported by the API and OpenAPI            |
| `APP_ENV`                  | `development`                                            | `development`, `staging`, `production`, `test` |
| `LOG_LEVEL`                | `INFO`                                                   | `DEBUG` … `CRITICAL`                       |
| `DATABASE_URL`             | `postgresql+asyncpg://fleetpulse@localhost:5432/fleetpulse` | Async DSN; set a password in `.env`     |
| `DB_POOL_SIZE`             | `5`                                                      | Persistent connection pool size            |
| `DB_MAX_OVERFLOW`          | `10`                                                     | Extra connections above the pool size      |
| `DB_POOL_TIMEOUT_SECONDS`  | `30`                                                     | Wait time for a pooled connection          |
| `DB_CONNECT_TIMEOUT_SECONDS` | `5`                                                    | Database connect timeout                   |
| `POSTGRES_DB`              | `fleetpulse`                                             | Docker Compose only                        |
| `POSTGRES_USER`            | `fleetpulse`                                             | Docker Compose only                        |
| `POSTGRES_PASSWORD`        | *(required by Compose)*                                  | Local development value only               |
| `POSTGRES_PORT`            | `5432`                                                   | Host port mapped to the container          |
| `KAFKA_ENABLED`            | `true`                                                   | When `true`, Kafka is required at startup; GPS ingestion publishes events. `false` runs without a broker (unit tests) and makes ingestion answer `503` |
| `KAFKA_PORT`               | `9092`                                                   | Host port mapped to the Kafka broker (Compose only) |
| `KAFKA_BOOTSTRAP_SERVERS`  | `localhost:9092`                                         | Broker address used by the GPS producer    |
| `KAFKA_GPS_TOPIC`          | `gps.events`                                             | GPS events topic (created explicitly at startup) |
| `KAFKA_GPS_PARTITIONS`     | `3`                                                      | Partition count for the GPS topic          |
| `KAFKA_GPS_REPLICATION_FACTOR` | `1`                                                   | Single-broker local replication factor     |
| `KAFKA_DELIVERY_TIMEOUT_SECONDS` | `30`                                                 | Upper bound for waiting on broker acknowledgement |
| `KAFKA_CONSUMER_GROUP_ID`  | `fleetpulse-gps-processors`                              | Consumer group used by the GPS worker      |
| `KAFKA_GPS_DLQ_TOPIC`      | `gps.events.dlq`                                         | Dead-letter topic (created explicitly)     |
| `KAFKA_MAX_PROCESSING_ATTEMPTS` | `3`                                                  | Handler attempts before dead-lettering     |
| `KAFKA_RETRY_DELAY_SECONDS` | `1.0`                                                   | Delay between handler attempts             |
| `KAFKA_CONSUMER_POLL_TIMEOUT_SECONDS` | `1.0`                                          | Blocking time per poll when no records arrive |
| `REDIS_ENABLED`            | `true`                                                   | API pings Redis at startup; the GPS worker always requires Redis and rejects `false` |
| `REDIS_PORT`               | `6380`                                                   | Host port mapped to the Redis container (Compose only; container stays on 6379) |
| `REDIS_URL`                | `redis://localhost:6380/0`                               | Async Redis URL; stored as `SecretStr`      |
| `REDIS_CONNECT_TIMEOUT_SECONDS` | `2`                                                  | TCP connect timeout                         |
| `REDIS_SOCKET_TIMEOUT_SECONDS` | `2`                                                   | Command socket timeout                      |
| `REDIS_MAX_CONNECTIONS`    | `20`                                                     | Maximum size of the shared connection pool  |
| `REDIS_KEY_PREFIX`         | `fleetpulse`                                             | Namespace for every live-location key        |
| `REDIS_LOCATION_STALE_AFTER_SECONDS` | `60`                                            | Age after which a location is marked stale   |
| `REDIS_LOCATION_MAX_PAGE_SIZE` | `100`                                                  | Maximum `page_size` for live-location lists  |
| `REDIS_LOCATION_NEARBY_MAX_RADIUS_KM` | `100`                                             | Maximum nearby search radius in kilometres   |
| `REDIS_LOCATION_NEARBY_MAX_LIMIT` | `500`                                                 | Maximum nearby result limit                  |
| `LOG_FORMAT`               | `text`                                                   | `text` or `json` (one object per line); both carry the correlation id |
| `METRICS_ENABLED`          | `true`                                                   | Serve `GET /metrics` and record request metrics |
| `WORKER_METRICS_HOST`      | `127.0.0.1`                                              | Bind address of worker `/metrics` and `/health/*` |
| `WORKER_METRICS_PORT`      | `0`                                                      | Worker endpoint port; `0` disables it (override with `--metrics-port`) |
| `KAFKA_EVALUATION_CONSUMER_GROUP_ID` | `fleetpulse-evaluation`                        | Consumer group of the evaluation worker; must differ from `KAFKA_CONSUMER_GROUP_ID` |
| `KAFKA_EVALUATION_DLQ_TOPIC` | `gps.events.evaluation.dlq`                            | Evaluation dead-letter topic; must differ from the GPS and GPS DLQ topics |
| `EVALUATION_CACHE_TTL_SECONDS` | `5`                                                  | Geofence/shipment definition cache; `0` disables |
| `ALERT_INACTIVITY_THRESHOLD_SECONDS` | `900`                                           | Silence after which a vehicle is inactive (min 60) |
| `ALERT_MONITOR_INTERVAL_SECONDS` | `60`                                                | Alert monitor cycle interval (must be shorter than the threshold) |
| `ALERT_MONITOR_VEHICLE_IDS` | empty                                                | Comma-separated vehicle UUIDs the monitor watches |
| `ALERT_MONITOR_FLEET_SCOPE` | `false`                                              | Opt in to watching every active vehicle (exclusive with the list) |
| `ALERT_INACTIVITY_MAX_AGE_SECONDS` | `86400`                                       | Vehicles silent longer are dormant and never alerted |
| `ALERT_MONITOR_STARTUP_GRACE_SECONDS` | `300`                                      | No new alerts this long after the monitor starts |
| `ALLOWED_HOSTS` | `*`                                                          | Accepted Host headers; `*` rejected in staging/production |
| `PUBLISH_HOST` | `127.0.0.1`                                                   | Interface Compose publishes PostgreSQL, Kafka and Redis on |
| `ROUTE_DEVIATION_ENABLED`  | `true`                                                   | Evaluate route deviation in the evaluation worker |
| `ROUTE_DEVIATION_THRESHOLD_METERS` | `2000`                                           | Distance from the route that counts as off route |
| `ROUTE_DEVIATION_MIN_CONSECUTIVE_EVENTS` | `3`                                        | Consecutive off-route events needed for an alert |
| `ROUTE_DEVIATION_CLEAR_RATIO` | `0.8`                                                 | Back on route at or below `threshold * ratio` |
| `REPLAY_JOB_LEASE_SECONDS` | `60`                                                     | Job lease; a dead worker's job is resumed after it expires |
| `REPLAY_JOB_POLL_INTERVAL_SECONDS` | `2`                                              | Idle poll interval (must be below the lease) |
| `REPLAY_JOB_MAX_ATTEMPTS`  | `3`                                                      | Attempts before a job fails after transient errors |
| `REPLAY_JOB_RETRY_BACKOFF_SECONDS` | `5`                                              | Delay before a re-queued job can be claimed |
| `PROJECTION_CATCHUP_MARGIN_SECONDS` | `300`                                           | Rebuild catch-up overlap before the watermark |
| `PROJECTION_CLEANUP_GRACE_SECONDS` | `30`                                             | Wait before the superseded namespace is deleted |
| `PROMETHEUS_PORT`, `GRAFANA_PORT`, `GRAFANA_ADMIN_PASSWORD` | `9090`, `3000`, `fleetpulse-local` | Optional observability profile (Compose only) |
| `AUTH_ENABLED` | `true` | Enforce authentication. Staging/production refuse to start when `false`; the legacy test suite sets it to `false` |
| `AUTH_JWT_SECRET` | ephemeral per process | HS256 signing secret, minimum 32 characters. Required in staging/production; development generates a random secret at startup, so tokens do not survive a restart |
| `AUTH_JWT_ALGORITHM` | `HS256` | Symmetric signing algorithm (must stay `HS256`/`HS384`/`HS512`) |
| `AUTH_JWT_ISSUER` | `fleetpulse` | `iss` claim; tokens with another issuer are rejected |
| `AUTH_JWT_AUDIENCE` | `fleetpulse-api` | `aud` claim; tokens for another audience are rejected |
| `AUTH_ACCESS_TOKEN_TTL_SECONDS` | `900` | Access-token lifetime (60 s … 24 h) |
| `AUTH_REFRESH_TOKEN_TTL_SECONDS` | `604800` | Refresh-token lifetime (5 min … 1 year); must exceed the access TTL |
| `AUTH_SESSION_COOKIE_SECURE` | `true` | `Secure` flag of the web application's session cookie. Staging/production refuse `false` |
| `AUTH_PASSWORD_MIN_LENGTH` | `12` | Minimum password length for registration and provisioning |
| `AUTH_LOGIN_RATE_LIMIT_ENABLED` | `true` | Enable the in-process login failure limiter |
| `AUTH_LOGIN_RATE_LIMIT_ATTEMPTS` | `5` | Failed logins per `client_ip\|email` key before `429` |
| `AUTH_LOGIN_RATE_LIMIT_WINDOW_SECONDS` | `60` | Sliding window for the login limiter |
| `AUTH_ALLOW_PUBLIC_REGISTRATION` | `false` | When `true`, `POST /api/v1/auth/register` creates `viewer` accounts; kept off for admin-provisioned deployments |
| `AUTH_BOOTSTRAP_ADMIN_EMAIL` | unset | Optional first-run administrator; only created when the `users` table is empty |
| `AUTH_BOOTSTRAP_ADMIN_PASSWORD` | unset | Password for the first-run administrator (must accompany the email) |
| `INTERNAL_SERVICE_TOKEN` | unset | Enables machine authentication through `X-Service-Token`; minimum 32 characters |
| `METRICS_AUTH_TOKEN` | unset | When set, `GET /metrics` requires `Authorization: Bearer <token>`; minimum 16 characters |

OpenAPI documentation (`/docs`, `/redoc`, `/openapi.json`) is enabled only when
`APP_ENV=development`.

Create your local environment file:

```powershell
Copy-Item .env.example .env
```

The example contains local-development credentials only. Never commit `.env`
or real secrets; it is already excluded by `.gitignore`.

## Authentication, authorization and audit

FleetPulse is a modular monolith, but every HTTP request still has an explicit
caller identity. Authentication is enforced by two reusable FastAPI
dependencies (`app/api/security.py`), not by per-route token parsing:

- `get_current_principal` validates the bearer token, checks the user and its
  `token_version` in PostgreSQL, and binds the actor for audit attribution.
- `require_permission(...)` / `require_any_permission(...)` implement
  default-deny authorization from an explicit permission set.

When `AUTH_ENABLED=false` (unit tests and local development only) a synthetic
principal with every permission is returned, which is why legacy tests keep
working. Staging and production configuration validation refuses to start with
authentication disabled. There is no "trusted network" bypass.

### Roles and permission matrix

The roles in this table are **platform roles**, for the operators of the
deployment. In fleet data they apply to the default organization only. Members of
an organization hold one of `owner`, `admin`, `fleet_manager`, `dispatcher` or
`analyst` instead; their matrix is in
[`docs/organizations.md`](docs/organizations.md#roles-and-permission-matrix).

Roles are bundles of permissions; a user may hold several roles and receives
the union. Every route below also requires an authenticated caller before its
permission is checked.

| Permission | `viewer` | `alert_operator` | `fleet_admin` | `replay_operator` | service token | device |
| ---------- | :------: | :--------------: | :-----------: | :---------------: | :-----------: | :----: |
| `vehicle:read`, `driver:read`, `shipment:read`, `assignment:read` | ✓ | ✓ | ✓ | ✓ | `vehicle:read` only | – |
| `location:read`, `history:read`, `geofence:read`, `alert:read` | ✓ | ✓ | ✓ | ✓ | – | – |
| `alert:acknowledge`, `alert:resolve` | – | ✓ | – | – | – | – |
| `vehicle:write`, `driver:write`, `shipment:write`, `assignment:write`, `geofence:write` | – | – | ✓ | – | – | – |
| `route:read`, `analytics:read` | ✓ | ✓ | ✓ | ✓ | – | – |
| `route:write`, `report:manage` | – | – | ✓ | – | – | – |
| `user:read`, `user:manage`, `audit:read` | – | – | ✓ | – | – | – |
| `device_credential:read`, `device_credential:manage` | – | – | ✓ | – | – | – |
| `device:read`, `organization:read` | ✓ | ✓ | ✓ | ✓ | – | – |
| `device:write`, `driver:availability`, `organization:update`, `organization:own`, `member:read`, `member:manage`, `platform:organizations` | – | – | ✓ | – | – | – |
| `replay:read`, `replay:write` | – | – | – | ✓ | – | – |
| `gps:ingest` | – | – | ✓¹ | – | ✓¹ | own vehicle only |

¹ Shared credentials (users, the service token) cannot report GPS for a vehicle
that has a usable device credential, and cannot report GPS at all when
`GPS_INGEST_REQUIRE_DEVICE_CREDENTIALS=true`. See
[Device identity and ingestion protection](#device-identity-and-ingestion-protection).

Route mapping (vehicles, drivers and devices in more detail:
[`docs/fleet-management.md`](docs/fleet-management.md); API paths are under `/api/v1`; `/metrics` is top-level):

| Route | Permission |
| ----- | ---------- |
| `POST /vehicles`, `PATCH /vehicles/{id}`, `PATCH /vehicles/{id}/status` | `vehicle:write` |
| `GET /vehicles`, `GET /vehicles/{id}` | `vehicle:read` |
| `GET /vehicles/{id}/locations/history`, `GET /shipments/{id}/locations/history` | `history:read` |
| `POST /drivers`, `PATCH /drivers/{id}`, `PATCH /drivers/{id}/status` | `driver:write` |
| `GET /drivers`, `GET /drivers/{id}` | `driver:read` |
| `POST /shipments`, `PATCH /shipments/{id}`, `PATCH /shipments/{id}/status` | `shipment:write` |
| `GET /shipments`, `GET /shipments/{id}` | `shipment:read` |
| `POST /routes`, `PATCH /routes/{id}`, `DELETE /routes/{id}`, `POST /routes/{id}/revisions` | `route:write` |
| `GET /routes`, `GET /routes/{id}`, `GET /routes/{id}/revisions/{revision}` | `route:read` |
| `GET /routes/{id}/shipments` | `route:read`, `shipment:read` and `vehicle:read` |
| `PUT /shipments/{id}/route`, `DELETE /shipments/{id}/route` | `shipment:write` |
| `GET /shipments/{id}/route`, `GET /shipments/{id}/route-history`, `GET /shipments/{id}/intelligence`, `GET /shipments/{id}/intelligence/events` | `shipment:read` |
| `GET /vehicles/{id}/intelligence` | `location:read` |
| `GET /vehicles/{id}/intelligence/events`, `GET /vehicles/{id}/trips`, `GET /vehicles/{id}/stops`, `GET /trips/{id}` | `history:read` |
| `POST /assignments`, `POST /assignments/{id}/end` | `assignment:write` |
| `GET /assignments`, `GET /assignments/{id}`, `GET /{vehicles,drivers,shipments}/{id}/assignments` | `assignment:read` |
| `POST /locations` | `gps:ingest` (+ device binding, see below) |
| `POST /vehicles/{id}/device-credentials`, `POST /device-credentials/{id}/rotate`, `POST /device-credentials/{id}/revoke` | `device_credential:manage` |
| `GET /vehicles/{id}/device-credentials`, `GET /device-credentials/{id}` | `device_credential:read` |
| `GET /locations`, `GET /locations/{vehicle_id}`, `GET /locations/nearby` | `location:read` |
| `POST /geofences`, `PATCH /geofences/{id}`, `POST /geofences/{id}/activate`, `POST /geofences/{id}/deactivate`, `DELETE /geofences/{id}` | `geofence:write` |
| `GET /geofences`, `GET /geofences/{id}`, `GET /geofences/{id}/vehicles` | `geofence:read` |
| `GET /alerts`, `GET /alerts/{id}` | `alert:read` |
| `POST /alerts/{id}/acknowledge` | `alert:acknowledge` |
| `POST /alerts/{id}/resolve` | `alert:resolve` |
| `POST /replay-jobs`, `POST /replay-jobs/{id}/cancel` | `replay:write` |
| `GET /replay-jobs`, `GET /replay-jobs/{id}` | `replay:read` |
| `POST /users`, `PATCH /users/{id}` | `user:manage` |
| `GET /users`, `GET /users/{id}` | `user:read` |
| `GET /audit-events` | `audit:read` |
| `/organizations`, `/invitations`, `/platform/organizations` | see [`docs/organizations.md`](docs/organizations.md#api) |
| `/devices`, `/maintenance`, vehicle and driver overviews, activity and pairing | see [`docs/fleet-management.md`](docs/fleet-management.md) |
| `/analytics` (figures, CSV exports, scheduled reports) | see [`docs/analytics.md`](docs/analytics.md#api-and-permissions) |
| `GET /metrics` | optional `METRICS_AUTH_TOKEN` (see below) |

Public routes are limited to `/`, `/health/live`, `/health/ready`,
`/api/v1/auth/register` (only when explicitly enabled), `/api/v1/auth/login`,
`/api/v1/auth/refresh`, `POST /api/v1/auth/session` and
`POST /api/v1/auth/session/refresh` (the web application's sign-in),
`/api/v1/organizations/register` (only when explicitly enabled), `/api/v1/invitations/preview` and `/api/v1/invitations/register` (both
need an invitation token), and the OpenAPI/docs routes when `APP_ENV=development`.
`/api/v1/auth/logout` and `/api/v1/auth/me` require a valid bearer token.
`/metrics` stays compatible with an unauthenticated Prometheus scrape by
default; setting `METRICS_AUTH_TOKEN` switches it to bearer authentication
without affecting the workers' own `/metrics` listeners.

### Token lifecycle

Access tokens are short-lived HS256 JWTs containing `sub`, `iss`, `aud`, `exp`,
`iat`, `jti`, `typ="access"` and `tv` (the user's `token_version`). Refresh
tokens are opaque 256-bit values; only their SHA-256 digest is stored, so a
database leak does not expose usable sessions.

- `POST /auth/login` verifies the Argon2id hash. Unknown email, wrong password
  and inactive users all return the same `401 Invalid email or password.`
- `POST /auth/refresh` rotates the refresh token. Reusing an already rotated
  token is treated as replay: every session of that user is revoked and
  `token_version` is incremented, invalidating outstanding access tokens too.
  Clients must serialize refresh calls: two concurrent uses of one token are
  indistinguishable from replay and revoke every session.
- `/auth/session` offers the same to the web application, with the refresh token in an
  `HttpOnly` cookie instead of a response body; see
  [`docs/frontend.md`](docs/frontend.md#sessions-and-security).
- `POST /auth/logout` revokes the current refresh token and bumps
  `token_version`, so the presented access token stops working immediately.
- Deactivating a user bumps `token_version` and revokes all their refresh
  tokens; inactive users are rejected on every request, not just at login.
- Changing a user's roles takes effect on the next request because roles are
  re-read from PostgreSQL for every call. Existing sessions stay valid; the
  new permissions apply immediately, including dropping removed ones.
- Access tokens are checked against PostgreSQL on each request, which is the
  price of immediate revocation in a single-service deployment.

The login limiter is keyed by `client_ip|email` and returns `429` with
`Retry-After`. With Redis enabled the failure budget is shared by every API
replica (a fixed window per key under `<REDIS_KEY_PREFIX>:ratelimit:login:`;
keys are SHA-256 hashed, so no email or address is stored in Redis). If Redis
is unreachable each process falls back to its own sliding window, so the limit
degrades to per-replica rather than disappearing. Metrics never use the email
or IP as a label.

### Provisioning and administration

Public self-registration is disabled by default. A `fleet_admin` provisions
accounts with `POST /api/v1/users` (one or more roles, initial password), lists
them with `GET /api/v1/users`, and changes roles, active status or password with
`PATCH /api/v1/users/{id}`. Passwords and hashes are never returned or logged.

On an empty `users` table, startup optionally creates the configured bootstrap
administrator (`AUTH_BOOTSTRAP_ADMIN_EMAIL` +
`AUTH_BOOTSTRAP_ADMIN_PASSWORD`). Existing users are never overwritten. Without
either bootstrap settings or an existing administrator there is no way to log
in, so provision one deliberately.

### Machine and worker access

Background workers (Kafka GPS consumer, evaluation worker, replay executor, alert
monitor) do not call the HTTP API and need no token. Clients that must call the
API without a human session (for example the GPS simulator or an external
ingestion gateway) use `X-Service-Token: $INTERNAL_SERVICE_TOKEN`. That token
grants only `vehicle:read` and `gps:ingest`; it cannot read alerts, users or
audit events. The simulator accepts either `--token <jwt>` or
`--service-token <token>` (mutually exclusive) for discovery and ingestion.
The service token is a shared credential: it cannot report GPS for a vehicle
that has a device identity. Real devices should use per-device credentials.

### Audit logging

`audit_events` records actor, action, resource type/id, timestamp, correlation
id, outcome and sanitized metadata. The following actions are covered: login
success/failure, refresh success/failure/replay, logout, user creation, role or
status changes, deactivation, vehicle/driver/shipment/assignment mutations,
geofence create/update/activate/deactivate/delete, alert acknowledge/resolve,
replay create/cancel, organization, member and invitation changes, device,
driver-pairing and maintenance changes, and authorization denials.
`GET /audit-events` returns the events of the organization the caller acts in.

Audit rows are written in the same transaction as the business mutation where
possible. Sanitization removes credentials, tokens, hashes and sensitive
nested keys; metadata is bounded. Alert acknowledgement and resolution now
store `acknowledged_by_user_id` / `resolved_by_user_id` and transition
`actor_user_id` alongside the historical free-text actor, using the
authenticated `user:<uuid>` label when available. Existing rows are preserved;
the migration adds nullable columns and never rewrites old data.

### Device identity and ingestion protection

Every telematics device can hold its own credential, bound to exactly one
vehicle. A `fleet_admin` issues it; the device sends it as
`X-Device-Token: fpd_<key id>.<secret>`.

- **Storage.** The 16-hex-character key id is public (it identifies the
  credential in logs, audit rows and rate limits). The 256-bit secret is shown
  once in the issue/rotate response (`Cache-Control: no-store`); only its
  SHA-256 digest is stored in `device_credentials`. A slow password hash is not
  needed because the secret is random, not chosen by a person.
- **Authentication.** Each request looks the credential up by key id and
  compares digests in constant time (unknown key ids are compared against a
  dummy digest). Revoked, expired, unknown and malformed credentials all get the
  same `401 Invalid device credential.` Revocation applies on the very next
  request on every replica: there is no credential cache. `last_used_at` is
  written at most once per `DEVICE_CREDENTIAL_LAST_USED_RESOLUTION_SECONDS`.
- **Authorization.** A device principal holds only `gps:ingest`, and only for
  its own vehicle: an event for another vehicle is refused with `403` and
  audited (`gps.ingest_denied`, reason `vehicle_mismatch`). Every other route
  answers `403`.
- **No spoofing with shared credentials.** Once a vehicle has a usable device
  credential, the service token and human users can no longer report GPS for
  it (`403`, reason `vehicle_has_device_identity`). Vehicles without one keep
  the existing service-token behaviour, so gateways and the simulator keep
  working during enrolment. `GPS_INGEST_REQUIRE_DEVICE_CREDENTIALS=true`
  (staging and production values) accepts GPS only from devices.
- **A device token is never combined with another credential.** A request that
  carries `X-Device-Token` together with a bearer or service token is refused
  with `401`.

Lifecycle (all audited in the same transaction as the change):

| Operation | Endpoint | Notes |
| --------- | -------- | ----- |
| Issue | `POST /vehicles/{id}/device-credentials` | `label`, `expires_in_days` (default `DEVICE_CREDENTIAL_DEFAULT_TTL_DAYS`, max `DEVICE_CREDENTIAL_MAX_TTL_DAYS`). At most `DEVICE_CREDENTIAL_MAX_ACTIVE_PER_VEHICLE` current credentials; the vehicle row is locked, so concurrent issues cannot exceed it. |
| List / get | `GET /vehicles/{id}/device-credentials`, `GET /device-credentials/{id}` | Status `active`, `rotating`, `expired` or `revoked`; never the secret or digest. |
| Rotate | `POST /device-credentials/{id}/rotate` | Issues a successor and returns its token once. `grace_seconds` (≤ `DEVICE_CREDENTIAL_ROTATION_MAX_GRACE_SECONDS`) keeps the old one working while the device switches; `0` revokes it at once. |
| Revoke | `POST /device-credentials/{id}/revoke` | `reason` is required and recorded; effective immediately. |

Audit actions: `device_credential.issue`, `device_credential.rotate`,
`device_credential.revoke`, `device.auth_failed` (only for a real credential:
wrong secret, revoked, expired; unknown key ids are metrics-only so an
unauthenticated client cannot write audit rows), `gps.ingest_denied` and
`gps.ingest_conflict`.

**Shared rate limiting (Redis).** Device submissions are limited per vehicle
with GCRA (`DEVICE_INGEST_RATE_LIMIT_PER_MINUTE` sustained,
`DEVICE_INGEST_RATE_LIMIT_BURST` instantaneous); one Lua script reads and
updates a single key atomically using the Redis server clock, so every replica
draws from one budget. Failed device authentications are limited per
(key id, client address): the key id is public, so limiting on it alone would
let anyone lock a real device out. Limited requests get `429` with
`Retry-After`. If Redis is unavailable, limiters fall back to per-process state
(`fleetpulse_rate_limit_backend_fallbacks_total`) and ingestion continues.

**Duplicates and replays.** For device submissions, Redis remembers each
accepted `event_id` (per vehicle) with a payload digest for
`GPS_INGEST_DEDUPE_TTL_SECONDS`. A resend with the same payload is answered
`202` with `"duplicate": true` and is not published again; the same id with a
different payload is refused with `409` and audited. The event is remembered
only after Kafka acknowledged it, so a failed publish can always be retried.
This is an optimisation and a tamper signal; durable idempotency remains the
`event_id` primary key in PostgreSQL (delivery is at-least-once).

Metrics: `fleetpulse_device_authentications_total{result}`,
`fleetpulse_device_credential_events_total{event}`,
`fleetpulse_rate_limit_decisions_total{limiter,result}`,
`fleetpulse_rate_limit_backend_fallbacks_total{limiter}`,
`fleetpulse_gps_ingest_duplicates_total{outcome}` and the new
`fleetpulse_gps_ingest_total{result="forbidden"|"conflict"}` values.

Example:

```bash
# fleet_admin issues a credential (the token is shown once)
curl -s -X POST "$API/api/v1/vehicles/$VEHICLE_ID/device-credentials" \
  -H "Authorization: Bearer $ADMIN_JWT" -H 'Content-Type: application/json' \
  -d '{"label": "tracker-1", "expires_in_days": 90}'
# the device reports its own vehicle
curl -s -X POST "$API/api/v1/locations" -H "X-Device-Token: $DEVICE_TOKEN" \
  -H 'Content-Type: application/json' -d @event.json
```

Limitations: credentials are bearer secrets (no mutual TLS or request
signing), so TLS termination in front of the API is required; the duplicate
guard covers device submissions only and only within its TTL; a
credential's vehicle binding cannot be changed (revoke and issue a new one).

### Security configuration rules

Staging and production refuse to start when: authentication is disabled, the
JWT secret is missing or the development placeholder, the access TTL is longer
than the refresh TTL, the bootstrap email has no password, or the optional
service/metrics tokens are too short. Secrets are held as `SecretStr` and are
masked in logs.

Known limitations: the access-token revocation check adds one database
round-trip per authenticated request; while Redis is unreachable the
login and device limiters fall back to per-process budgets; there is no MFA or password reset-by-email flow;
audit retention is not automated; and the ephemeral development JWT secret
means tokens are invalid after a restart. First-run bootstrap is not coordinated
across replicas: if several instances start against an empty `users` table at
once, one may lose the unique-email race and fail startup, then succeed on
restart once the administrator exists. Pre-provision the admin or start one
instance first. See `tests/test_auth_primitives.py`
and `tests/integration/test_auth_rbac_audit.py` for the executable security
contract.

## Local PostgreSQL, Kafka and Redis with Docker Compose

Start the development services:

```powershell
docker compose up -d postgres kafka redis
docker compose ps
```

Wait until all services report `healthy` (the compose health checks use
`pg_isready`, `kafka-broker-api-versions.sh` and `redis-cli ping`).

**PostgreSQL** stores fleet data in the named volume
`fleetpulse_fleetpulse_postgres_data`.

**Kafka** runs as a single KRaft broker (no ZooKeeper) from the pinned
`apache/kafka:3.9.0` image, with the combined broker+controller role, a
PLAINTEXT listener on `localhost:${KAFKA_PORT:-9092}` and persistent storage in
the named volume `fleetpulse_fleetpulse_kafka_data`. Broker auto-topic creation
is disabled (`KAFKA_AUTO_CREATE_TOPICS_ENABLE=false`): the application creates
its GPS topic explicitly at startup.

**Redis** runs from the pinned `redis:7.4.2-alpine` image on
`localhost:${REDIS_PORT:-6380}` (the container still listens on 6379, so a
local Redis on 6379 does not clash), with a persistent named volume
`fleetpulse_fleetpulse_redis_data`. AOF (`appendfsync everysec`) and RDB
snapshots (`save 60 1`) are enabled. Memory is capped at 256 MB with
`maxmemory-policy noeviction`: live vehicle positions are never silently
evicted; when the limit is reached Redis rejects writes instead. Redis is a
rebuildable projection, not the source of truth — see "Redis persistence and
recovery" for what survives a restart or volume loss.

Follow logs or manage the services:

```powershell
docker compose logs -f postgres kafka redis
docker compose stop kafka        # stop, keep container and data
docker compose start kafka       # start again
docker compose down              # remove containers and network, keep data
docker compose down -v           # remove containers AND volumes (destructive)
```

## Setup (Windows PowerShell)

From the repository root:

```powershell
# Create and activate a Python 3.12 virtual environment
py -3.12 -m venv .venv
.\.venv\Scripts\Activate.ps1

# If script execution is blocked, allow it for this PowerShell session only:
# Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass

# Install the project with development dependencies
python -m pip install --upgrade pip
pip install -e ".[dev]"

# Create local configuration
Copy-Item .env.example .env
```

### Setup with uv (optional)

```powershell
uv venv --python 3.12
uv pip install -e ".[dev]"
Copy-Item .env.example .env
```

## Database migrations

Alembic reads `DATABASE_URL` through the application settings. No credentials
are stored in `alembic.ini`. The declarative `Base` uses a stable constraint
naming convention and is ready for SQLAlchemy 2.x typed models.

```powershell
alembic current
alembic upgrade head
alembic revision --autogenerate -m "describe your change"
alembic downgrade -1
alembic history
```

The baseline revision `05a337c43e7f` creates the four core tables. Alembic
imports `app.models`, whose `__init__.py` is the central registration point, so
new model modules must be imported there before autogenerating a migration.

Revisions `e1a5c7d93f20` (organizations) and `f2b6d8e04a31` (fleet management)
move existing data into a default organization without rewriting it. Read
[Migration and operations](docs/organizations.md#migration-and-operations) before
applying them to a running deployment.

## Domain models

| Entity              | Key fields and constraints                                                        |
| ------------------- | --------------------------------------------------------------------------------- |
| `Vehicle`           | UUID id, unique registration number, unique optional device id, status check      |
| `Driver`            | UUID id, unique license number, unique optional phone, status check               |
| `Shipment`          | UUID id, unique reference, JSONB origin/destination, status check                 |
| `VehicleAssignment` | UUID id, vehicle/driver/shipment foreign keys, assigned/ended timestamps           |
| `Organization`      | UUID id, unique slug, status, settings; owns every row above                       |
| `OrganizationMembership`, `OrganizationInvitation` | One role per user and organization; token digest only |
| `Device`            | Serial number unique per organization, at most one vehicle, status                 |
| `DriverVehicleAssignment` | Usual driver of a vehicle over time, one open row per vehicle and per driver |
| `MaintenanceRecord` | Kind, status and times, one in progress per vehicle                                |
| `StatusChange`      | When a shipment or vehicle changed status; written with the change                |
| `ReportSchedule`, `ReportRun` | Scheduled reports; one run, with its file, per schedule and period      |

"Unique" means unique within an organization.

Database-level guarantees:

- Status columns are `VARCHAR(32)` with named `CHECK` constraints for allowed values.
- `vehicle_assignments.ended_at` must be `NULL` or greater than or equal to
  `assigned_at`.
- Three PostgreSQL partial unique indexes prevent more than one active
  (`ended_at IS NULL`) assignment per vehicle, driver and shipment.
- Foreign keys use `ON DELETE RESTRICT`, and parent relationships use
  `passive_deletes=True`, so vehicles, drivers and shipments with assignment
  history cannot be deleted and history is never cascaded away.
- Non-unique indexes on the three assignment foreign keys support historical
  lookups; the partial unique indexes cover the active subset.

Timestamps use PostgreSQL `TIMESTAMP WITH TIME ZONE`. Model classes use
SQLAlchemy 2.x typed `Mapped[...]` / `mapped_column(...)` declarations.

## GPS event contract

`app/schemas/gps.py` defines `GpsEvent`, the validated payload shared by the
simulator and future ingestion components. It imports nothing from Kafka,
SQLAlchemy or the web layer, so the same contract can be used by a device
gateway, an HTTP endpoint or a message consumer.

| Field            | Type             | Rules                                                        |
| ---------------- | ---------------- | ------------------------------------------------------------ |
| `event_id`       | UUID             | Required; unique per observation                              |
| `vehicle_id`     | UUID             | Required; identifies an existing FleetPulse vehicle            |
| `shipment_id`    | UUID or `null`   | Optional; the contract does not enforce a foreign key          |
| `latitude`       | float            | Required; `-90` through `90` inclusive; NaN and infinity rejected |
| `longitude`      | float            | Required; `-180` through `180` inclusive; NaN and infinity rejected |
| `speed_kmph`     | float            | Required; `>= 0`; NaN and infinity rejected                     |
| `heading`        | float or `null`  | Optional; `0` through `360` inclusive; `360` is north          |
| `recorded_at`    | datetime         | Required; must be timezone-aware and is normalised to UTC      |
| `schema_version` | string           | Defaults to `1.0`; 1–32 characters                             |

Example payload:

```json
{
  "event_id": "6f1c2b1e-9f7a-4b1a-9c2d-3a4b5c6d7e8f",
  "vehicle_id": "0b6f2c9a-1d2e-4f3a-8b7c-9d0e1f2a3b4c",
  "shipment_id": null,
  "latitude": 52.5219,
  "longitude": 13.4132,
  "speed_kmph": 32.4,
  "heading": 87.5,
  "recorded_at": "2026-01-01T12:00:00Z",
  "schema_version": "1.0"
}
```

Validation behaviour:

- Naive timestamps such as `2026-01-01T12:00:00` are rejected. Offset-aware
  values are converted to UTC, so `14:00+02:00` becomes `12:00Z`.
- Coordinates, speed and heading are checked inclusively at their boundaries.
  NaN and infinite floats are rejected rather than silently persisted.
- Unknown fields are rejected, matching the strict request-model convention.
- `GpsEvent.model_dump(mode="json")` produces a JSON-safe document with string
  UUIDs and ISO-8601 timestamps.

## Event-time integrity (Milestone 1)

A device clock can be wrong. Before this milestone, one observation dated in the
future (for example `2099-01-01`) became the "latest" position of its vehicle
and froze the Redis live location, the geofence state and route-deviation
checks, because every later, correct observation looked older.

**Rule.** An observation is invalid when
`recorded_at > received_at + GPS_MAX_FUTURE_SKEW_SECONDS` (default 300 s, at
most 3600 s) or `speed_kmph > GPS_MAX_SPEED_KMH` (default 400). Both boundaries
are inclusive: exactly +300 s and exactly 400 km/h are valid; one millisecond
or any fraction more is not. The rule lives in `app/services/event_time.py`
and is enforced at every entry point and every reader:

| Where | Behaviour on a violation |
| ----- | ------------------------ |
| `POST /api/v1/locations` | `422 validation_error`; `details[0].type` is `invalid_event_time` or `invalid_speed`; nothing is published |
| GPS worker and evaluation worker | dead-lettered once (`attempts=1`, `error_type` `invalid_event_time`/`invalid_speed`, registry category `schema_validation`); the handler never runs, so nothing is persisted, projected or evaluated |
| DLQ replay | the replay fails permanently with that error code and nothing is republished |
| Redis live-location script | the write is refused; a *stored* entry that violates the rule never wins a comparison, so the next valid event recovers the vehicle |
| Projection rebuild / replay / route deviation "has newer" / retention keep-latest | rows violating the rule are ignored |
| PostgreSQL | `ck_gps_telemetry_recorded_at_not_future`: `recorded_at <= received_at + 1 hour` (added `NOT VALID`) |

History endpoints still show legacy future-dated rows until remediation
quarantines them, so nothing disappears silently.

### Timestamp trust contract

`received_at` is never read from a device payload.

- The API stamps each published record with the Kafka header
  `x-fleetpulse-ingested-at` (UTC ISO-8601) when it accepts the request.
- Consumers validate against `min(header, consumer clock)`. A header can only
  make validation **stricter**: a forged future header is capped by the
  consumer clock, and a record without the header (a direct Kafka producer, or
  an API pod older than this contract) is validated against the consumer clock.
  Direct producers therefore get no extra latitude, whatever headers they send.
- The DLQ keeps the reference time (`dlq_messages.original_ingested_at`, the
  envelope field `original_ingested_at`; rows registered earlier fall back to
  the server-side `quarantined_at`). A replay re-validates against it and
  re-publishes it in the header, so an event never becomes valid just because
  it waited in the DLQ. Redeliveries only ever move it earlier.
- `gps_telemetry.received_at` remains PostgreSQL's `now()`.

### Metrics

- `fleetpulse_gps_event_time_rejections_total{source, reason}`: `source` is
  `api`, `gps`, `evaluation`, `dlq_replay` or `redis`; `reason` is
  `invalid_event_time` or `invalid_speed`.
- `fleetpulse_geofence_evaluations_total{result="healed"}`: geofence state
  repaired on the fly by the evaluator.
- `fleetpulse_telemetry_remediation_total{step, outcome}`: `step` is
  `quarantine`, `geofence_state` or `redis`.

No label carries an identifier.

### Remediation of legacy data

`python -m app.workers.telemetry_remediation` repairs data written before this
milestone. A **dry run is the default** and only reads (PostgreSQL in a
`READ ONLY` transaction, Redis with scans). It prints one JSON summary:

```powershell
python -m app.workers.telemetry_remediation
python -m app.workers.telemetry_remediation --execute --confirm --operator jane.doe --reason "INC-123"
python -m app.workers.telemetry_remediation --validate-constraint --confirm
```

An execution:

1. moves each violating `gps_telemetry` row, unchanged, into
   `gps_telemetry_quarantine` (with `reason`, `detail`, the skew used,
   `run_id` and `quarantined_at`) and deletes it **in the same transaction**,
   in batches of `--batch-size` rows (`FOR UPDATE SKIP LOCKED`);
2. heals geofence state whose `last_recorded_at`, `pending_since` or
   `state_changed_at` is in the future: progress falls back to the baseline,
   a pending transition that started in the future is dropped, and a
   plausible pending transition and the current zone are kept, so no
   duplicate enter/exit alert can result;
3. scans every Redis namespace (legacy, active, shadow) and replaces each
   still-poisoned entry with the vehicle's newest valid PostgreSQL row, or
   removes it when there is none. The Lua script re-checks atomically that the
   entry is still poisoned, so a concurrent valid write always wins.

It is serialised by an advisory lock, recorded in `telemetry_remediation_runs`
and audited (`telemetry_remediation.started/completed/failed`,
`telemetry_remediation.constraint_validated`). Every step is idempotent: after a
crash or `--max-batches`, rerun the same command (exit code 3 means
"incomplete, rerun"). A run left `running` by a killed process is marked
`interrupted` by the next one. `--validate-constraint` exits 4 without changing
anything while a violating row remains.

The Alembic downgrade restores every quarantined row into `gps_telemetry`
before dropping the table and refuses to proceed if any row cannot be restored.

### Safe deployment sequence

Old workers know nothing about the rule, so order matters:

1. **Migrate first** (Helm runs it as a pre-upgrade hook). From this moment
   PostgreSQL refuses rows more than one hour ahead. An old GPS worker writes
   Redis only after its PostgreSQL insert committed, so it can no longer put
   such an event into Redis either; the event is retried and dead-lettered.
2. **Deploy the API and every worker** (GPS, evaluation, DLQ replay, replay
   job, retention). Set `GPS_MAX_FUTURE_SKEW_SECONDS`/`GPS_MAX_SPEED_KMH` in
   the shared ConfigMap (`config:` in the Helm values) so every pod agrees.
3. **Wait until no old pod is left**, then run the remediation **dry run**,
   review it, and execute it.
4. **Validate the constraint** (`--validate-constraint --confirm`). It scans the
   table under a lock that does not block reads or writes.

Residual risk during step 2 (until old pods are gone): an old pod can still
accept an event between +5 minutes and +1 hour ahead (allowed by the database
ceiling), and old evaluation, rebuild or replay workers do not apply the
rule. The new Redis script treats such stored entries as poisoned and the new
evaluator heals such geofence state on the next event; step 3 cleans up the
rest. Keep the window short and do not start a projection rebuild while it is
open.

## Vehicle GPS simulator

`simulator/` is a standalone asyncio program that generates GPS updates for
existing FleetPulse vehicles. It needs no physical device and no database
connection of its own: it discovers active vehicles through the REST API (or
accepts explicit IDs) and publishes events over a pluggable transport.

Inspect the options:

```powershell
python -m simulator --help
```

Generate and log events without sending them:

```powershell
python -m simulator --dry-run --vehicles 3 --interval 1 --duration 30 --seed 42
```

Publish to the HTTP ingestion endpoint (the default URL):

```powershell
python -m simulator --vehicles 5 --interval 2 --duration 120
```

Or point it explicitly:

```powershell
python -m simulator --ingestion-url http://127.0.0.1:8000/api/v1/locations `
  --vehicles 5 --interval 2 --duration 120
```

Simulate one known vehicle until interrupted:

```powershell
python -m simulator --dry-run --vehicle-id 0b6f2c9a-1d2e-4f3a-8b7c-9d0e1f2a3b4c `
  --duration 0
```

| Option            | Default                                  | Purpose                                              |
| ----------------- | ---------------------------------------- | ---------------------------------------------------- |
| `--api-url`       | `http://127.0.0.1:8000`                  | FleetPulse API used to discover active vehicles       |
| `--ingestion-url` | `/api/v1/locations` of `--api-url`       | HTTP endpoint that receives GPS events               |
| `--vehicles`      | `5`                                      | Maximum number of active vehicles to simulate        |
| `--interval`      | `1.0`                                    | Seconds between GPS updates                          |
| `--duration`      | `60`                                     | Total run time; `0` runs until interrupted           |
| `--seed`          | none                                     | Random seed for reproducible movement                |
| `--vehicle-id`    | none                                     | Repeatable explicit UUID; bypasses API discovery     |
| `--timeout`       | `10`                                     | HTTP timeout for discovery and publishing            |
| `--dry-run`       | off                                      | Log events instead of sending HTTP requests          |
| `--email`         | none                                     | Signs in as this member and reports as the devices of the vehicles; password from `FLEETPULSE_PASSWORD` or a prompt |
| `--token`         | none                                     | Bearer access token for a FleetPulse user            |
| `--service-token` | none                                     | `X-Service-Token` for a machine client; mutually exclusive with `--token` |
| `--log-level`     | `INFO`                                   | `DEBUG` through `CRITICAL`                           |

When `AUTH_ENABLED=true`, discovery and ingestion require credentials. Vehicles of an
organization accept positions from their own devices only. For them, name a member who may
manage devices (owner, admin or fleet manager). The simulator issues every vehicle a
credential for this run and revokes it at the end:

```powershell
python -m simulator --email you@example.com --vehicles 5 --duration 120
```

For the default organization a platform account's access token from
`POST /api/v1/auth/login` or the internal service token works too:

```powershell
python -m simulator --vehicles 5 --duration 120 --token $env:FLEETPULSE_TOKEN
python -m simulator --vehicles 5 --duration 120 --service-token $env:INTERNAL_SERVICE_TOKEN
```

`--vehicle-id` bypasses discovery but still needs credentials for ingestion.

How the simulation works:

- Active vehicles are loaded from
  `GET /api/v1/vehicles?status=active&page_size=100`, following API pagination.
  If fewer vehicles exist than `--vehicles`, all available vehicles are used
  with a warning; if none exist, the simulator exits with status `1`.
- Every vehicle is assigned a closed route from `simulator/routes.py`. Routes
  are shuffled with the seed, so a seed also reproduces route assignment.
- Each tick advances every vehicle by `speed × elapsed time` along its route.
  Speed is smoothed inside the route's realistic range, and heading is the
  compass bearing to the next waypoint.
- One event is emitted per vehicle per tick. Event IDs are random UUID4 values,
  and timestamps are timezone-aware UTC.
- A seed reproduces coordinates, speeds, headings, timestamps and route
  assignment for the same vehicle order and tick schedule. Event IDs are
  intentionally **not** reproducible so repeated runs do not reuse IDs.
- `SIGINT` and `SIGTERM` request a graceful stop. The current tick finishes, the
  publisher is closed, and a summary is logged. On Windows the simulator falls
  back to `signal.signal` because `loop.add_signal_handler` is unavailable.
- Publishing is isolated behind the `EventPublisher` protocol.
  `HttpEventPublisher` uses the standard library, while `DryRunPublisher` logs
  events. A future Kafka publisher can replace them without changing the
  generator or the tick loop.
- Transport failures are logged and counted. The process exits with status `1`
  if any event could not be published.

Known limitations as of Milestone 7.2:

- The HTTP ingestion endpoint validates an event and publishes it to Kafka
  before answering `202`. The standalone worker persists it asynchronously, so
  a `202` is a broker acknowledgement, not a synchronous PostgreSQL durability
  guarantee; `persisted` stays `false` (see "GPS ingestion" below). When Kafka
  is unavailable the endpoint answers `503`, which the simulator counts as a
  failed publication.
- GPS history is read-only and paginated; retention and partitioning are not
  implemented (Redis repair is covered by the replay worker).
- There are no retries, backoff, batching or TLS client settings in the HTTP
  transport.
- Vehicle discovery requires a running API and database. `--vehicle-id` allows
  the simulator to run without them.
- The simulator is a repository tool and is not part of the installed wheel
  (`packages = ["app"]`); run it from the repository root.

## Core fleet API

All business endpoints are versioned under `/api/v1`. List endpoints accept
`page` (default `1`) and `page_size` (default `20`, maximum `100`) and return
`items`, `total`, `page`, `page_size` and `pages`.

| Method | Path                                      | Purpose                                      |
| ------ | ----------------------------------------- | -------------------------------------------- |
| POST   | `/api/v1/vehicles`                        | Create a vehicle                             |
| GET    | `/api/v1/vehicles`                        | List vehicles; filters in [`docs/fleet-management.md`](docs/fleet-management.md) |
| GET    | `/api/v1/vehicles/{vehicle_id}`           | Get a vehicle                                |
| GET    | `/api/v1/vehicles/{vehicle_id}/locations/history` | Vehicle GPS history from PostgreSQL |
| PATCH  | `/api/v1/vehicles/{vehicle_id}`           | Update a vehicle                             |
| PATCH  | `/api/v1/vehicles/{vehicle_id}/status`    | Change vehicle status                        |
| POST   | `/api/v1/drivers`                         | Create a driver                              |
| GET    | `/api/v1/drivers`                         | List drivers; filters in [`docs/fleet-management.md`](docs/fleet-management.md) |
| GET    | `/api/v1/drivers/{driver_id}`             | Get a driver                                 |
| PATCH  | `/api/v1/drivers/{driver_id}`             | Update a driver                              |
| PATCH  | `/api/v1/drivers/{driver_id}/status`      | Change driver status                         |
| POST   | `/api/v1/shipments`                       | Create a shipment                            |
| GET    | `/api/v1/shipments`                       | List shipments; filter `status`, search `q` in the reference |
| GET    | `/api/v1/shipments/{shipment_id}`         | Get a shipment                               |
| GET    | `/api/v1/shipments/{shipment_id}/locations/history` | Shipment GPS history from PostgreSQL |
| PATCH  | `/api/v1/shipments/{shipment_id}`         | Update a shipment                            |
| PATCH  | `/api/v1/shipments/{shipment_id}/status`  | Apply an allowed status transition           |
| POST   | `/api/v1/assignments`                     | Assign a vehicle and driver to a shipment    |
| GET    | `/api/v1/assignments`                     | List assignments; filter IDs and `active`    |
| GET    | `/api/v1/assignments/{assignment_id}`     | Get an assignment                            |
| POST   | `/api/v1/assignments/{assignment_id}/end` | End an assignment and preserve history       |
| GET    | `/api/v1/vehicles/{vehicle_id}/assignments` | Vehicle assignment history                 |
| GET    | `/api/v1/drivers/{driver_id}/assignments` | Driver assignment history                    |
| GET    | `/api/v1/shipments/{shipment_id}/assignments` | Shipment assignment history              |
| POST   | `/api/v1/locations`                     | Publish a validated GPS event to Kafka    |
| GET    | `/api/v1/locations`                     | List live locations; filter `is_stale`, `vehicle_id` |
| GET    | `/api/v1/locations/{vehicle_id}`        | Get one vehicle's latest live location    |
| GET    | `/api/v1/locations/nearby`              | Find vehicles near a point via Redis GEO  |

Shipment status transitions are explicit:

| Current      | Allowed targets             |
| ------------ | --------------------------- |
| `created`    | `assigned`, `cancelled`     |
| `assigned`   | `in_transit`, `cancelled`   |
| `in_transit` | `delivered`, `cancelled`    |
| `delivered`  | none                        |
| `cancelled`  | none                        |

Assignment rules:

- The vehicle and driver must exist and be `active`; the driver must be
  `available` and their license not expired.
- The shipment must be in `created` status.
- A vehicle, driver and shipment may each have at most one active assignment.
  PostgreSQL partial unique indexes are the final protection for concurrent
  requests.
- Creating an assignment and changing the shipment to `assigned` happen in one
  transaction. Ending an assignment sets `ended_at`, keeps the row as history,
  and releases an `assigned` shipment back to `created`.
- Ending an assignment twice returns `409 Conflict`.
- No delete endpoints are exposed. Historical assignments cannot be removed,
  and `ON DELETE RESTRICT` protects vehicles, drivers and shipments at the
  database level.

### Error responses

Every error uses one envelope and never exposes SQL, credentials or internal
exception details:

```json
{
  "error": {
    "code": "conflict",
    "message": "The vehicle already has an active assignment.",
    "details": null
  }
}
```

| Status | Code               | Typical cause                              |
| ------ | ------------------ | ------------------------------------------ |
| 400    | `bad_request`      | Empty PATCH payload, data constraint or malformed `Idempotency-Key` |
| 400    | `organization_required` | The caller belongs to several organizations; send `X-Organization-ID` |
| 403    | `organization_inactive` | The organization is suspended or closed |
| 404    | `not_found`        | Unknown entity or route, or an entity of another organization |
| 404    | `invitation_invalid` | Unknown, used, revoked or expired invitation token |
| 409    | `conflict`         | Duplicate value, active assignment or invalid transition |
| 409    | `stale_update`     | Somebody changed the record after it was read (`expected_updated_at`, `based_on_revision`) |
| 409    | `event_in_flight`  | The same GPS `event_id` is still being published (`Retry-After`) |
| 409    | `idempotency_resource_gone` / `idempotency_replay_unavailable` | Idempotent replay cannot return the original result |
| 413    | `payload_too_large` | Body larger than `MAX_REQUEST_BODY_BYTES`  |
| 422    | `validation_error` | Schema or query validation failure, including `page` > 10000 |
| 422    | `idempotency_key_reused` | Same `Idempotency-Key`, different request |
| 500    | `internal_error`   | Unexpected server failure                  |
| 503    | `service_unavailable` | Kafka delivery failed or is disabled, or a backing service is unreachable |
| 503    | `database_timeout` / `database_unavailable` | PostgreSQL slow, pool exhausted or unreachable (`Retry-After: 2`) |

The Milestone 4 contract (pagination bound, body limit, idempotency keys,
trusted proxies, database timeouts) is described in
[`docs/reliability.md`](docs/reliability.md); incident procedures are in
[`docs/runbooks.md`](docs/runbooks.md).

## GPS ingestion

`POST /api/v1/locations` accepts the `GpsEvent` contract described above. The
route handler only parses the payload with the existing `GpsEvent` schema;
all business rules live in `app/services/gps.py` (`GpsIngestService`), which
publishes validated events through the `GpsEventPublisher` protocol
(`app/services/gps_publisher.py`).

| Condition                                                     | Status | Error code           |
| ------------------------------------------------------------- | ------ | -------------------- |
| Valid event, published to Kafka                               | `202`  | —                    |
| Kafka delivery failed or Kafka disabled                       | `503`  | `service_unavailable` |
| Unknown `vehicle_id`                                          | `404`  | `not_found`          |
| Vehicle exists but is not `active`                            | `409`  | `conflict`           |
| Unknown `shipment_id`                                         | `404`  | `not_found`          |
| Shipment is not on the vehicle's current active assignment     | `409`  | `conflict`           |
| Payload fails `GpsEvent` validation                           | `422`  | `validation_error`   |

Behaviour (order matters):

1. Validate the payload against the `GpsEvent` schema.
2. Verify the vehicle exists and is `active`.
3. If the event references a `shipment_id`, verify the shipment exists and sits
   on the vehicle's **current** active assignment (`ended_at IS NULL`); events
   referencing a past assignment are rejected.
4. Publish the event to Kafka and wait for the broker acknowledgement.
5. Return `202 Accepted` only after the acknowledgement; never before.

A successful response is:

```json
{
  "event_id": "6f1c2b1e-9f7a-4b1a-9c2d-3a4b5c6d7e8f",
  "vehicle_id": "0b6f2c9a-1d2e-4f3a-8b7c-9d0e1f2a3b4c",
  "shipment_id": null,
  "status": "accepted",
  "persisted": false
}
```

Validation failures never reach the publisher, and a delivery failure can never
produce `202`: it maps to the standard error envelope with `503` and
`service_unavailable`. The response contains no broker address, client error or
stack trace — those details stay in server-side logs.

**`persisted: false` remains accurate.** A Kafka acknowledgement means the
broker durably accepted the event under `acks=all`; it does *not* mean the
event is already stored in PostgreSQL. Since Milestone 7.2 the worker inserts
the event into `gps_telemetry`, but that happens asynchronously after the API
has answered, so the synchronous response cannot promise persistence.

## Kafka ingestion (producer and consumer)

Kafka is the hand-off point between the HTTP API and the processing stages of
the platform: the API validates a GPS event and streams it into `gps.events`,
and the standalone worker consumes that topic, inserts each event into the
durable `gps_telemetry` table and projects it into Redis live state. Geofencing,
alerts, replay/backfill and retention belong to later milestones.

### Topic design

| Setting                   | Value / default            | Purpose                                    |
| ------------------------- | -------------------------- | ------------------------------------------ |
| `KAFKA_GPS_TOPIC`         | `gps.events`               | GPS events topic name                      |
| `KAFKA_GPS_PARTITIONS`    | `3`                        | Partition count (local-development default) |
| `KAFKA_GPS_REPLICATION_FACTOR` | `1`                    | Single-broker local environment            |
| Message key               | `vehicle_id` (string UUID) | Deterministic partition assignment         |

- The topic is created **explicitly at application startup** with the configured
  partitions and replication factor; broker auto-topic creation is disabled in
  Compose, so nothing depends on implicit broker behaviour.
- The message key is `vehicle_id`. Kafka's default partitioner hashes the key,
  so every event of one vehicle lands on the same partition and events for that
  vehicle keep their relative order. Events of different vehicles may interleave
  across partitions.
- The value is compact UTF-8 JSON produced from `GpsEvent.model_dump(mode="json")`
  and preserves `event_id`, `vehicle_id`, optional `shipment_id`, coordinates,
  speed, heading, `recorded_at` and `schema_version`.

### Producer lifecycle

- One `KafkaGpsEventPublisher` (`app/infrastructure/kafka.py`) is created and
  started in the FastAPI lifespan when `KAFKA_ENABLED=true`, stored on
  `app.state.gps_publisher` and shared by all requests through dependency
  injection; it is closed during shutdown. No producer is created per request
  or stored in a global module variable.
- The producer uses `acks=all` and `enable_idempotence=True`
  (aiokafka `AIOKafkaProducer`). aiokafka retries retriable errors indefinitely
  and has no delivery timeout, so `KAFKA_DELIVERY_TIMEOUT_SECONDS` caps the
  total wait for the acknowledgement; exceeding it fails the publication
  (`503`) instead of hanging the request.
- If Kafka is required but the producer cannot start, application startup fails
  with a clear error instead of serving an API that silently drops events.
- When `KAFKA_ENABLED=false` (the default for the unit suite), no broker is
  needed: an in-memory placeholder publisher rejects every publication, so
  GPS ingestion answers `503` instead of pretending acceptance.

### Acknowledgement is not persistence

A `202` response means: *validated, published, broker-acknowledged*. It does
not mean the event is queryable yet: the worker persists it asynchronously, so
`persisted` stays `false` in the API response. If the broker is unavailable at
any point, the API answers `503 service_unavailable` (the simulator counts it as
a failed publication and exits non-zero); requests are not retried, buffered or
queued by the API.

### Current limitations

- The worker persists handled events into PostgreSQL and projects them into
  Redis. Historical reads are exposed by the GPS history API documented below.
- If the delivery timeout elapses, the API answers `503` (delivery not
  confirmed). The producer may still deliver that event once the broker
  recovers; idempotence prevents duplicates, but clients must treat `503` as
  "unknown", not "definitely not delivered".
- No batching or compression is configured for the producer. The default
  local broker is a single KRaft node with PLAINTEXT listeners; TLS/SASL and a
  three-broker durability and ACL cluster are described in
  [Kafka security and durability](#kafka-security-and-durability-milestone-2).
- No schema registry: the JSON contract is versioned by `schema_version` only.

## Kafka security and durability (Milestone 2)

Every Kafka client of the application (the API producer, the GPS and DLQ
consumers, both DLQ producers, the DLQ reader and topic administration) is
built from one `KafkaSecurity` object (`app/infrastructure/kafka_security.py`)
via `**security.client_kwargs()`. A unit test parses `app/` and fails if any
`AIOKafka*` client is constructed without it, so producers, consumers and
admin clients cannot drift apart.

### Transport security

| Setting | Default | Notes |
| --- | --- | --- |
| `KAFKA_SECURITY_PROTOCOL` | `PLAINTEXT` | `PLAINTEXT`, `SSL`, `SASL_SSL`, `SASL_PLAINTEXT` |
| `KAFKA_SASL_MECHANISM` | unset | `SCRAM-SHA-512` (recommended), `SCRAM-SHA-256`, `PLAIN` |
| `KAFKA_SASL_USERNAME` / `KAFKA_SASL_PASSWORD` | unset | password only from the environment / a Secret |
| `KAFKA_SSL_CAFILE` | system trust store | PEM CA bundle of the brokers |
| `KAFKA_SSL_CERTFILE` / `KAFKA_SSL_KEYFILE` / `KAFKA_SSL_KEY_PASSWORD` | unset | mutual TLS (set together) |
| `KAFKA_SSL_CHECK_HOSTNAME` | `true` | `false` is refused in staging/production |
| `KAFKA_SSL_MINIMUM_VERSION` | `TLSv1.3` | `TLSv1.2` for brokers that cannot negotiate 1.3 |
| `KAFKA_ALLOW_PLAINTEXT` | `false` | required to run PLAINTEXT in staging/production |

Rules enforced at startup (and mirrored at Helm render time):

- SASL protocols need a mechanism, a username and a non-empty password.
  `PLAIN` over `SASL_PLAINTEXT` (cleartext password) is refused.
- SASL or TLS settings given for a protocol that would ignore them are refused
  rather than silently dropped.
- TLS always verifies the broker certificate (`CERT_REQUIRED`); only the
  hostname check can be disabled, and only outside staging/production.
- Kafka processes run a pre-flight check before connecting (password present,
  TLS files readable and parseable) and exit with a log-safe reason. Processes
  that never use Kafka (alert monitor, migrations, replay, retention) do not
  need the Kafka credential Secret.
- Passwords are `SecretStr` and never appear in logs, `repr`, or settings
  validation errors (`hide_input_in_errors`). Startup logs describe the
  posture only, e.g. `SASL_SSL sasl=SCRAM-SHA-512 ca=custom client_cert=no
  hostname_check=on min_tls=TLSv1.3`.

Authorization (Kafka ACLs) is not configured by FleetPulse. The application user
needs: Write and Describe on `gps.events` and the DLQ topic, Read on
`gps.events`, Read on both consumer groups, Read on the DLQ topic for
inspection/replay, and Create/DescribeConfigs on the topics (plus AlterConfigs
in `reconcile` mode).

### Topic durability

| Setting | Default (dev) | Production | Purpose |
| --- | --- | --- | --- |
| `KAFKA_GPS_REPLICATION_FACTOR` | `1` | `3` | replicas per partition |
| `KAFKA_MIN_INSYNC_REPLICAS` | `1` | `2` | replicas that must hold an `acks=all` write; applied to `gps.events` and both DLQ topics |
| `KAFKA_GPS_RETENTION_MS` | 7 days | 7 days | redelivery / rebuild horizon (min 1 h) |
| `KAFKA_DLQ_RETENTION_MS` | 30 days | 30 days | dead letters outlive the events they describe (min 1 day) |
| `KAFKA_TOPIC_CONFIG_MODE` | `reconcile` | `verify` (staging too) | see below |

- `KAFKA_MIN_INSYNC_REPLICAS` may not exceed the replication factor (startup
  and render fail). Replication 3 / min ISR 2 tolerates one broker down without
  refusing writes and without acknowledging a write held by a single replica.
- Topic creation is idempotent and race-safe (several workers starting at once
  is fine). An existing topic's partitions and replication factor must match;
  a mismatch stops the process — FleetPulse never repartitions a topic.
- Every difference is planned first (read-only) and classified:
  `safe` (longer retention), `availability` (higher `min.insync.replicas`:
  writes are refused sooner, nothing is lost) or `data-loss` (shorter
  retention, after which the broker deletes older records; lower
  `min.insync.replicas`; or a value that cannot be read).
- `verify` (staging and production): a process only describes its topics. A
  missing topic, a shape mismatch or **any** difference stops it, and it never
  creates or alters anything, so runtime principals need no Create or
  AlterConfigs ACL.
- `reconcile` (local development): a process creates a missing topic and
  applies `safe`/`availability` changes, preserving other dynamic overrides.
  A `data-loss` change is refused and the topic is left untouched.
- Provisioning is a separate, privileged step:
  `python -m app.workers.kafka_topic_admin plan` (read-only; `--check` exits 3
  on any difference) and `... apply` (creates topics, applies safe changes).
  A data-loss change is applied only with explicit per-topic approval,
  `apply --approve-data-loss <topic>`; without it the command exits 3 and
  changes nothing on that topic. Helm runs `apply` as a pre-install/pre-upgrade
  Job with a dedicated topic-admin principal (`kafka.topicProvisioning`).
- Results are counted in `fleetpulse_kafka_topic_checks_total{outcome}`
  (`created`, `unchanged`, `reconciled`, `mismatch`, `error`; a refused
  data-loss change counts as `mismatch`).

### Least-privilege ACLs

`app/infrastructure/kafka_acls.py` derives every principal's ACLs from the
settings (topic and group names). Print them for an administrator or a Strimzi
`KafkaUser`:

```bash
python -m app.workers.kafka_topic_admin acls --role gps-worker --principal User:fleetpulse-gps-worker
python -m app.workers.kafka_topic_admin acls --role keda --principal User:fleetpulse-keda --format strimzi
```

| Role | Data access | Also |
| --- | --- | --- |
| `api` | Write `gps.events`; Read both DLQ topics (group-less inspection) | Describe/DescribeConfigs `gps.events` |
| `gps-worker` | Read `gps.events` in its group; Write `gps.events.dlq` | Describe/DescribeConfigs both |
| `evaluation-worker` | Read `gps.events` in its group; Write the evaluation DLQ | Describe/DescribeConfigs both |
| `dlq-replay-worker` | Read both DLQ topics (group-less); Write `gps.events` | Describe |
| `topic-admin` | none | Create, Describe, DescribeConfigs, AlterConfigs on the three topics |
| `keda` | none | Describe `gps.events` and both consumer groups (lag only) |

No role gets `All`, Delete, Alter (ACL changes), cluster permissions or
wildcard resources. With `KAFKA_TOPIC_CONFIG_MODE=reconcile` the runtime roles
also get Create and AlterConfigs on their own topics. Idempotent producers need
no cluster ACL on Kafka 3.x (Write implies IdempotentWrite).

### Behaviour when replicas are missing (at-least-once, never exactly-once)

All producers use `acks=all` with idempotence. When fewer than
`min.insync.replicas` replicas are in sync, the broker refuses the write
(`NOT_ENOUGH_REPLICAS`) and nothing is acknowledged:

- API: the publication fails within `KAFKA_DELIVERY_TIMEOUT_SECONDS` and the
  request answers `503`. The record stays buffered in the producer and may still
  be written once replicas return — treat `503` as "unknown", never as "lost".
  Idempotence prevents a duplicate of that buffered record.
- Consumer workers: when a dead letter cannot be written, the worker stops
  without committing the offset (fail-stop) and exits non-zero. After a restart
  the event is redelivered, so nothing acknowledged is lost and nothing is
  skipped. Redelivery is at-least-once; duplicate persistence is prevented by
  the durable idempotency table, not by Kafka.

### Secure local cluster

`docker compose --profile kafka-secure` runs a separate three-broker SASL_SSL
cluster with ACL authorization (deny by default) and local-only certificates
and credentials, alongside the default PLAINTEXT broker, which is unchanged. See
[ops/kafka-secure/README.md](ops/kafka-secure/README.md). The integration
tests for it are marked `kafka_secure` (excluded by default, included by
`pytest -m ""`):

- `tests/integration/test_kafka_security.py`: TLS 1.3, SCRAM-SHA-512/256, PLAIN
  and mutual TLS round trips; rejection of wrong passwords, unknown users, the
  wrong mechanism, an untrusted CA, a wrong hostname, plaintext clients and mTLS
  without a client certificate, each checked on the client and the broker side
  and for password leaks.
- `tests/integration/test_kafka_durability.py`: idempotent and concurrent topic
  creation, safe reconciliation, verify mode (never creates or alters), refusal
  of data-loss changes and the approved provisioning path, shape mismatches;
  replication factor 3 / `min.insync.replicas=2` with one broker down (writes
  acknowledged) and two down (nothing acknowledged), recovery with exact
  consumer-group offsets; producer and consumer recovery across a broker
  restart; DLQ delivery during a broker outage.
- `tests/integration/test_kafka_acls.py`: each role's real clients work with
  exactly its generated ACLs, and everything outside the role (other groups and
  topics, producing where only reading is allowed, creating, altering or
  deleting topics) is refused by the broker; a principal without ACLs is
  refused everything; runtime roles cannot create missing topics.
- `deploy/kind/scripts/verify-keda-sasl.sh` (not part of pytest; needs the Kind
  cluster with KEDA): the chart's TriggerAuthentication against real KEDA over
  SASL_SSL with KEDA's own least-privilege principal; scale up on lag and back
  down; wrong password, missing Secret and untrusted CA never scale.

## Kafka GPS consumer worker

The consumer is an **independent process**, never started by the FastAPI
lifespan. Since Milestone 7.2 it requires PostgreSQL (durable telemetry), Redis
(live projection) and Kafka:

```powershell
docker compose up -d postgres kafka redis   # worker infrastructure
alembic upgrade head                        # gps_telemetry table
python -m app.workers.gps_worker            # consumes until Ctrl+C / SIGTERM
```

For the complete API → Kafka → worker → PostgreSQL + Redis flow, also start the
API (`uvicorn app.main:app`) plus the simulator. Useful options:

| Option              | Default | Purpose                                          |
| ------------------- | ------- | ------------------------------------------------ |
| `--duration-seconds` | `0`     | Stop gracefully after N seconds; `0` until stopped |
| `--log-level`       | settings `LOG_LEVEL` | `DEBUG` through `CRITICAL`      |

Architecture: `app/infrastructure/kafka_consumer.py` owns fetching, manual
offset commits and the DLQ producer; `app/services/gps_consumer.py` owns
validation, retries and the handler boundary;
`app/services/durable_gps_handler.py` enforces PostgreSQL first and Redis
second; `app/services/gps_telemetry.py` commits one event through the
`GpsTelemetryRepository`; `app/services/live_location_handler.py` maps one
validated event onto `LiveLocationService.update_from_event`; and
`app/workers/gps_worker.py` wires the transport, database engine, Redis client
and handlers together and handles signals.

The worker creates exactly one async SQLAlchemy engine/session factory and one
`RedisClient`/connection pool per process. It checks PostgreSQL readiness before
starting Redis, Kafka and the consumer, and disposes the engine, Redis client
and DLQ producer on shutdown independently of the FastAPI lifespan. A missing
PostgreSQL or Redis is a startup failure (exit code `1`), not a per-message
surprise. No connection, engine or pool is created per event.

### Event processing order and outcomes

For each validated event the worker:

1. inserts the event into `gps_telemetry` with PostgreSQL
   `INSERT ... ON CONFLICT (event_id) DO NOTHING` and commits the transaction;
2. applies the event to Redis through `LiveLocationService`, whose repository
   runs the atomic Lua compare-and-set for the location hash and GEO index;
3. reports success to the Kafka transport only after both stores succeed;
4. lets the transport commit `record.offset + 1` afterwards.

| Stage | Result | Meaning | Kafka offset |
| ----- | ------ | ------- | ------------ |
| PostgreSQL | `inserted` | A new durable row was committed | Continue to Redis |
| PostgreSQL | `duplicate` | `event_id` already exists; no row changed | Continue to Redis (projection repair) |
| PostgreSQL | failure | Connection, timeout or constraint error | Not committed; retried, then DLQ |
| Redis | `applied` | A strictly newer observation was written to hash + GEO | Committed |
| Redis | `duplicate` | The same `event_id` is already stored; nothing is written | Committed |
| Redis | `stale` | A newer `(recorded_at, event_id)` is already stored; nothing is written | Committed |
| Redis | failure | Redis was unreachable, timed out or rejected the write (including OOM) | Not committed; retried, then DLQ |

PostgreSQL failures are translated to the retryable `GpsHandlerError` with
`failure_kind="postgres"` and `error.type="postgres_error"` in the DLQ. They
stop processing before Redis is touched. Redis failures use
`failure_kind="redis"` and `error.type="redis_error"`; they are never classified
as invalid GPS payloads. If the bounded retry budget is exhausted, the original
payload is quarantined and the offset advances only after the DLQ broker
acknowledgement.

A PostgreSQL duplicate never prevents the Redis step. That is what allows a
redelivery after a durable commit to repair a lost or flushed live projection.
Within one worker process the composite handler always runs PostgreSQL first on
each retry; across restarts the durable primary key, not an in-memory cache, is
the idempotency source.

### Consumer group and ordering

- `KAFKA_CONSUMER_GROUP_ID` defaults to `fleetpulse-gps-processors`. Multiple
  worker instances can share partitions through normal Kafka rebalancing;
  durable idempotency lives in PostgreSQL and is shared by all instances.
- Messages are processed **one at a time**, and `max_poll_records=1` prevents
  concurrent handling inside a partition. Because producers key by
  `vehicle_id`, all events of a vehicle share a partition and keep their order.
  Concurrency across independent partitions can be added later.
- `KAFKA_GPS_TOPIC` and `KAFKA_GPS_DLQ_TOPIC` are created explicitly at worker
  startup with the configured partitions and replication factor.

### Manual offsets and at-least-once delivery

- Automatic commits are disabled (`enable_auto_commit=False`). The worker
  commits `record.offset + 1` for the record's partition only after the service
  reports success (PostgreSQL committed and Redis applied, duplicate or stale),
  a PostgreSQL duplicate, or a dead-letter acknowledgement.
- A failed PostgreSQL write, a failed Redis update or a failed DLQ publication
  never commits: the worker retries, then dead-letters and commits only after
  the DLQ acknowledges the original payload.
- Processing is therefore **at-least-once**, not exactly-once. A crash between
  the PostgreSQL commit and the offset commit replays the event. The durable
  primary key reports a duplicate, Redis still gets the chance to repair a
  missing projection, and no second telemetry row is created.

### Durable idempotency (PostgreSQL)

- `gps_telemetry.event_id` is the primary key and therefore the durable
  idempotency key. `GpsTelemetryRepository` uses PostgreSQL-native
  `INSERT ... ON CONFLICT (event_id) DO NOTHING RETURNING event_id`, so a
  duplicate leaves the transaction usable instead of poisoning it with a
  duplicate-key exception.
- The worker injects `NoopEventDeduplicator`: redeliveries are never suppressed
  in memory, because PostgreSQL and Redis are the idempotent stores and a
  suppressed redelivery could leave a missing Redis projection unrepaired.
- `InMemoryEventDeduplicator` remains available behind the
  `EventDeduplicator` protocol for other pipelines and unit tests, but it is not
  the source of durable idempotency.

### Retries and dead-letter handling

- Invalid JSON, an empty value, or a payload that fails `GpsEvent` validation
  is quarantined immediately (no handler call, no silent discard).
- Handler failures, including PostgreSQL unavailability, Redis unavailability,
  timeouts and rejected writes, are retried up to
  `KAFKA_MAX_PROCESSING_ATTEMPTS` (default `3`) with
  `KAFKA_RETRY_DELAY_SECONDS` (default `1.0`). Exhausted attempts are
  quarantined.
- Quarantine publishes to `KAFKA_GPS_DLQ_TOPIC` (default `gps.events.dlq`) and
  waits for the broker acknowledgement **before** the original offset is
  committed. If the DLQ publish fails, nothing is committed.
- The DLQ envelope carries `original_topic`, `original_partition`,
  `original_offset`, `original_timestamp_ms`, the original key (also used as
  the DLQ message key), `event_id` when known, the raw payload as UTF-8 or
  base64 (`payload_encoding`), and `error: {type, message}`. PostgreSQL
  failures use `error.type="postgres_error"`, Redis failures
  `error.type="redis_error"`; messages stay log-safe and never include the
  database or Redis URL or credentials.

### Statistics and logging

The worker summary distinguishes `received`, `processed`,
`telemetry_inserted`, `telemetry_duplicates`, `telemetry_failures`, `applied`,
`duplicates` (in-memory), `location_duplicates` (Redis), `stale`, `invalid`,
`handler_failures`, `redis_failures`, `retries` and `quarantined`. Failure
counters are per handler attempt, so a single message retried three times
increments the relevant failure counter three times. Logs include the event ID
and vehicle ID for handler outcomes; full GPS payloads, database URLs and Redis
credentials are never logged. Prometheus metrics are intentionally deferred to
a later milestone.

### Shutdown and logging

`SIGINT` and `SIGTERM` set a stop event: the worker stops fetching, finishes
and commits the record in flight, closes the consumer, DLQ producer and Redis
client, disposes the SQLAlchemy engine, and logs the counter summary. No
consumer runs inside the API process, and the worker is not a Compose service
because the repository has no application image (Compose provides PostgreSQL,
Kafka and Redis; API, simulator and worker run on the host).

## Dead-letter inspection and controlled replay

The DLQ topics remain the transport-level quarantine. A second, durable
PostgreSQL registry (`dlq_messages`, `dlq_replays`) records what is in them so
operators can list, inspect and replay a message without consuming the DLQ
topics. Inspection never joins the DLQ consumer group, assigns partitions
manually and never commits an offset, so it cannot move the quarantine
position or re-deliver a message.

Every GPS/evaluation DLQ publication normally follows one order:

1. the pending registry row is committed (identity, original coordinates,
   bounded payload copy, failure category);
2. the envelope is published to the DLQ topic and the broker acknowledges it;
3. the acknowledged DLQ coordinates are stored on the same row;
4. only then does the consumer commit the original offset.

The registry is an inspection aid, not the durability boundary. If PostgreSQL
is unavailable while a record is quarantined - often the very failure that
produced the record - the publisher still writes the envelope to Kafka and
commits the offset, increments
`fleetpulse_dlq_registry_degraded_total{consumer,stage}` and logs the gap.
Blocking instead would wedge the consumer and turn a database outage into a
total ingestion outage. The Kafka envelope remains the durable copy; an
operator can inspect the DLQ topic directly, and the record appears in the API
only after it has been reconciled into the registry. A broker failure after
the pending row is committed leaves that row in place and Kafka redelivers the
record, so the row is updated rather than duplicated. The registry row identity
is the original
`(consumer_group, original_topic, original_partition, original_offset)`, so a
retry after an ambiguous acknowledgement updates one row instead of creating
duplicates. Distinct messages that reuse the same `event_id` are still
distinct rows.

### Registry contents and retention

Stored metadata: consumer/group, original and DLQ topic/partition/offset,
event and vehicle ids, failure category and truncated error, quarantine and
registration timestamps, payload size/SHA-256, status, replay count and
discard attribution. Inline payload copies are limited to
`DLQ_PAYLOAD_MAX_BYTES` (default 256 KiB); larger payloads stay only in the
Kafka envelope and are referenced by their DLQ coordinates. Inline bytes are
purged after `DLQ_PAYLOAD_RETENTION_DAYS` (default 30) while the metadata row
is kept. **Expiry impact:** once both the inline copy and the Kafka record are
gone, the message can still be inspected but cannot be replayed. Size the
registry retention against Kafka's retention for the DLQ topics; the registry
is not a replacement for broker retention. The API never returns the original
key or payload in list responses, and payload content is only available
through the dedicated, audited endpoint.

| Variable | Default | Purpose |
| --- | --- | --- |
| `DLQ_REGISTRY_ENABLED` | `true` | Write registry rows from the GPS/evaluation DLQ publishers |
| `DLQ_PAYLOAD_MAX_BYTES` | `262144` | Inline payload cap; larger payloads stay only in Kafka |
| `DLQ_PAYLOAD_RETENTION_DAYS` | `30` | Age after which inline payload bytes are purged |
| `DLQ_REPLAY_LEASE_SECONDS` | `60` | Replay claim lease; a dead worker's replay is taken over after expiry |
| `DLQ_REPLAY_POLL_INTERVAL_SECONDS` | `2` | Idle poll interval of the replay worker |
| `DLQ_REPLAY_MAX_ATTEMPTS` | `5` | Publication attempts before a transient replay fails |
| `DLQ_REPLAY_BACKOFF_SECONDS` | `2` | Initial exponential retry delay |
| `DLQ_REPLAY_BACKOFF_MAX_SECONDS` | `60` | Retry delay cap |
| `DLQ_REPLAY_CONFIRMATION_INTERVAL_SECONDS` | `5` | Downstream verification poll interval |
| `DLQ_REPLAY_CONFIRMATION_TIMEOUT_SECONDS` | `300` | Time to wait for a downstream verifier |

### Endpoints

| Method | Path | Permission | Purpose |
| --- | --- | --- | --- |
| GET | `/api/v1/dlq/topics` | `dlq:read` | DLQ topics with counts and time bounds |
| GET | `/api/v1/dlq/messages` | `dlq:read` | Filter by consumer, topic, group, event id, category, status and quarantine time; opaque cursor pagination |
| GET | `/api/v1/dlq/messages/{id}` | `dlq:read` | Safe metadata plus replay history |
| GET | `/api/v1/dlq/messages/{id}/payload` | `dlq:inspect_payload` | Original bytes (UTF-8 or base64), audited |
| POST | `/api/v1/dlq/messages/{id}/replay` | `dlq:replay` | Dry-run plan, or request with `confirm=true` and an idempotency key |
| POST | `/api/v1/dlq/messages/{id}/discard` | `dlq:manage` | Keep the record, drop the payload, prevent replay |
| GET | `/api/v1/dlq/stats` | `dlq:read` | Backlog and replay counters |
| GET | `/api/v1/dlq/replays` | `dlq:read` | Replay history (filter by message/status) |
| GET | `/api/v1/dlq/replays/{id}` | `dlq:read` | One replay with its message summary |
| POST | `/api/v1/dlq/replays/{id}/cancel` | `dlq:replay` | Cancel a queued replay or flag an in-flight one |

A dry run (`dry_run=true`) validates the message, target topic and payload
availability and returns a plan with HTTP 200 without publishing. A real
replay requires `confirm=true`, returns HTTP 202 and is executed by the
worker. An `Idempotency-Key` header (or `idempotency_key` in the body) is
mandatory and must be 8-128 characters; repeating the same key returns the
existing replay instead of creating a second one.

### Replay worker and guarantees

Run the worker with:

```powershell
python -m app.workers.dlq_replay_worker
```

It uses PostgreSQL `FOR UPDATE SKIP LOCKED` plus a time-limited lease
(`DLQ_REPLAY_LEASE_SECONDS`). The `attempts` counter doubles as a fencing
token: progress writes only apply while the worker and attempt still match,
so a worker that lost its lease cannot overwrite its successor. A crashed
worker's expired publication is retried by another worker from the persisted
state. Retries use bounded exponential backoff with jitter for transient
broker failures; validation, missing payloads, discarded messages and
exhausted attempts fail permanently. `SIGINT`/`SIGTERM` stop before the next
claim; a message already handed to the broker cannot be recalled.

The replayed bytes are the original payload, unmodified, published to the
original topic with `vehicle_id` as the key and a correlation-id header. The
normal pipeline therefore applies its usual validation and PostgreSQL/Redis
idempotency. Replay is **at-least-once**: an ambiguous Kafka acknowledgement
may result in a duplicate publication, which is safe because the handler is
idempotent by `event_id`, but it is not exactly-once. Only per-vehicle order
is preserved by the key; there is no global ordering guarantee. The lifecycle
is `requested` → `publishing` → `published`, then `processing`/`completed`
where a downstream verifier exists (currently GPS telemetry); `published`
honestly means "broker acknowledged" when no verifier is available.
`failed`, `cancelled` and `discarded` are terminal. Clients poll
`GET /api/v1/dlq/replays/{id}` for the durable outcome.

Only one replay may be active per message (partial unique index); terminal
replays remain as history. The worker also purges expired inline payloads
without touching metadata.

### Lifecycle, retention and operational safety

- **Message lifecycle:** `registered` → `replay_requested` → `replayed` or
  `replay_failed`, or `discarded`. A replay has its own lifecycle:
  `requested` → `publishing` → `published` → `processing` → `completed`, with
  `failed`/`cancelled` terminal. A `published` replay means the broker
  acknowledged the record; it does not prove the consumer processed it.
- **Metadata vs payload retention:** metadata rows are kept after the inline
  payload is purged so an incident can still be reviewed. Nothing in the DLQ
  API deletes message or replay history; resolved history is pruned only by
  the audited retention worker (see "Data lifecycle and retention").
- **Replayability window:** a message can be replayed only while the inline
  copy or the original Kafka DLQ envelope still exists. Kafka topic retention
  (broker `retention.ms`, Kafka's default unless the broker overrides it) is
  the outer bound; the registry never extends it. Size
  `DLQ_PAYLOAD_RETENTION_DAYS` and the DLQ topic retention together, and see
  the expiry impact in "Registry contents and retention".
- **Offset safety:** inspection uses a group-less reader, never joins a
  consumer group, never commits a DLQ offset and never re-delivers a quarantined
  record. Replay publishes to the original topic through the normal consumer
  pipeline; it does not mutate PostgreSQL telemetry or Redis directly.
- **Duplicate publication:** replay is at-least-once. An ambiguous broker
  acknowledgement can publish the same bytes twice; the downstream handler is
  idempotent by `event_id`, so the durable effect stays single. This is not an
  exactly-once claim.
- **Batch replay is deliberately not offered.** The API accepts one message
  per request, requires `confirm=true` and an idempotency key, and records one
  audit trail and one outcome row per publication. A batch endpoint would
  multiply the blast radius of an ambiguous publication and make per-message
  confirmation, authorization and idempotency ambiguous. Repeat single requests
  with distinct idempotency keys instead.

### Authorization and audit

`dlq:read` is granted to `fleet_admin` and `replay_operator`; `fleet_admin`
also has `dlq:manage`. `replay_operator` has `dlq:inspect_payload` and
`dlq:replay`. `viewer` and `alert_operator` have no DLQ permission. All
payload inspections, replay requests, dry runs, cancellations, discards and
worker outcomes are audited with the actor, correlation id, target, action,
outcome and sanitized metadata; payload bytes, keys and error bodies are not
copied into audit details.

### Metrics

Low-cardinality only: `fleetpulse_dlq_messages_registered_total{consumer,category}`,
`fleetpulse_dlq_registry_messages{consumer,status}`,
`fleetpulse_dlq_oldest_message_age_seconds{consumer}`,
`fleetpulse_dlq_replay_jobs{status}`,
`fleetpulse_dlq_replay_lease_expirations_total{phase}`,
`fleetpulse_dlq_replay_publication_failures_total{reason}`,
`fleetpulse_dlq_registry_degraded_total{consumer,stage}`,
`fleetpulse_dlq_replays_total{status}`,
`fleetpulse_dlq_replay_duration_seconds`,
`fleetpulse_dlq_payload_inspections_total{result}` and
`fleetpulse_dlq_payloads_purged_total`. Event ids, message ids, user ids,
consumer-group names and resource ids are never labels. The replay worker
refreshes the backlog, oldest-age and replay-state gauges from durable rows
every maintenance interval, so alerts do not depend on somebody calling the
stats endpoint. Grafana has a "Dead letters" row and Prometheus alerts cover
backlog, oldest-message age, registry degradation, permanent replay failures,
publication failures, lost replay leases and stalled replay requests.

### Replay lineage and re-quarantine detection

A replayed record carries two metadata headers next to the correlation id and
the W3C trace context: `x-fleetpulse-dlq-message-id` (the registry row being
replayed) and `x-fleetpulse-dlq-replay-id` (this replay attempt). The payload
bytes and key are never changed. If a consumer fails on the replayed record
again, it quarantines it as a **new** DLQ row (new offset, so a new registry
identity) and stores both ids as `replay_of_message_id`/`replay_id`, plus the
`trace_parent` of the consumer span that gave up. While a replay is in
`processing`, the worker checks for such a row **in the original consumer
group**; if one exists the replay ends `failed` with `error_code=requarantined`
and the original message returns to `replay_failed` (unresolved, never removed
by retention). A failure in a *different* group does not fail the replay: a
replay re-enters the topic, so every consumer group (GPS processors and the
evaluation worker) sees it again; both are idempotent by `event_id`. Lineage to
a row that retention already removed is stored as `NULL` instead of failing the
registration.

Payload reads from the DLQ topic distinguish a **missing** record (offset
outside the partition's retained range: permanent, `payload_unavailable`) from
an **unreachable** broker (transient: the replay is retried with backoff and
the inspection API answers 503).

## Data lifecycle and retention

PostgreSQL stays the source of truth, so its growth is managed explicitly by
`python -m app.workers.retention_worker` (one container/Deployment, a
singleton by design; extra replicas are safe but idle).

| Policy | Rows | Age column | Protected (never removed) | Default |
| --- | --- | --- | --- | --- |
| `gps_telemetry` | GPS history | `recorded_at` **and** `received_at` | newest row per vehicle; events with an active DLQ replay; whole policy **defers** while a queued/running replay job may read older data | 90 d |
| `alerts` | resolved alerts + their transitions | `resolved_at` | open/acknowledged alerts | 180 d |
| `audit_events` | audit trail | `occurred_at` | – | 365 d |
| `dlq_messages` | `replayed`/`discarded` messages + replay history | last activity | unresolved (`registered`, `replay_failed`, in-flight) | 90 d |
| `replay_jobs` | terminal replay jobs | finish time | queued/running jobs | 30 d |
| `retention_runs` | terminal retention runs | finish time | the running run | 30 d |

`0` keeps a data set forever; minimum periods are enforced at startup. Inline
DLQ payload copies are purged earlier and separately (`DLQ_PAYLOAD_RETENTION_DAYS`).
`RETENTION_GPS_TELEMETRY_ACTION=archive` copies rows into
`gps_telemetry_archive` (same transaction, idempotent) before deleting them.

**How a run executes.** A run (scheduled every `RETENTION_INTERVAL_SECONDS`, or
requested by an administrator) is claimed with `FOR UPDATE SKIP LOCKED` under a
lease whose `attempts` counter is a fencing token; a partial unique index allows
one queued/running run fleet-wide and a transaction-level advisory lock keeps
schedulers from double-queuing. Each policy freezes its **cutoff once from the
database clock** (`now() - interval`), so worker clocks and time zones never
move the boundary and a resumed run keeps it. Rows are walked in indexed
`(timestamp, id)` keyset order; every batch is one short transaction
(`SET LOCAL lock_timeout=5s, statement_timeout=120s`) that renews the lease,
deletes at most `RETENTION_BATCH_SIZE` re-checked, row-locked rows and commits
the new cursor and counters **atomically** with the deletion. There is never an
unbounded `DELETE`.

- **Crash:** the lease expires, another worker claims the run (`attempts+1`)
  and resumes after the last committed batch; totals stay exact. A worker that
  lost its lease is fenced out before it deletes anything.
- **SIGTERM:** the in-flight batch finishes, the run is handed back as `queued`.
- **Cancel:** a queued run is cancelled immediately; a running one stops after
  its current batch.
- **Errors:** a batch that fails (lock timeout, deadlock, ...) is rolled back
  and retried 3 times, then that policy is marked `failed` (driver error type
  and SQLSTATE only) and the run continues with the next policy.
- **Bounded work:** after `RETENTION_MAX_BATCHES_PER_POLICY` a policy is
  `truncated`; the next run continues.
- **Replay safety:** creating a replay job or DLQ replay takes a shared
  advisory lock that each telemetry deletion batch takes exclusively, so a
  replay is either visible to retention (which then defers) or created after
  the batch committed.

**Administration** (all audited; `retention:read` / `retention:execute`, both
granted to `fleet_admin` only):

| Endpoint | Permission | Purpose |
| --- | --- | --- |
| `GET /api/v1/retention/status` | read | policies, active/last/last-successful run, last success per policy |
| `GET /api/v1/retention/preview?policy=...` | execute | bounded dry-run counts (capped at 50 000) |
| `POST /api/v1/retention/runs` | execute | queue a run; `dry_run` defaults to `true`; a real run needs `dry_run=false`, `confirm=true` and `RETENTION_ENABLED=true` (202; 409 if one is active) |
| `GET /api/v1/retention/runs` | read | history (keyset cursor) |
| `GET /api/v1/retention/runs/{id}` | read | per-policy cutoff, cursor, counters, status and failure detail |
| `POST /api/v1/retention/runs/{id}/cancel` | execute | cancel |

CLI equivalents (actor `cli:retention`): `--preview`, `--request dry-run`,
`--request execute --confirm`, `--once`, `--policy NAME` (repeatable).
Metrics: `fleetpulse_retention_records_total{policy,outcome}`,
`fleetpulse_retention_runs_total{status,mode}`,
`fleetpulse_retention_policy_results_total{policy,status}`,
`fleetpulse_retention_failures_total{policy,reason}`,
`fleetpulse_retention_batch_duration_seconds{policy}`,
`fleetpulse_retention_last_success_timestamp_seconds{policy}`,
`fleetpulse_retention_enabled{policy}`; alerts for failed runs, repeated batch
failures and policies that have not completed for three days.

### Why `gps_telemetry` is not partitioned

Declarative partitioning by `recorded_at` would make retention a cheap
`DETACH/DROP PARTITION`, but PostgreSQL requires every unique constraint on a
partitioned table to include the partition key. The table's primary key is
`event_id` alone, and global deduplication depends on it
(`INSERT ... ON CONFLICT (event_id) DO NOTHING` in the consumer, the replay
verifier and the history API). A key of `(event_id, recorded_at)` would let the
same event with a different (or corrected) device timestamp be stored twice,
silently breaking at-least-once idempotency. The safe choice is therefore
bounded, index-driven batch deletion as above. Revisit partitioning only
together with a separate global dedup table (`event_id` primary key) or once
`recorded_at` is guaranteed immutable per event; the batched design is
sufficient for the volumes this service targets and costs a vacuum cycle, not
a schema migration.

## Distributed tracing (OpenTelemetry)

Tracing is opt-in (`TRACING_ENABLED=false` by default: no exporter, no headers,
no measurable cost). When enabled, every process exports OTLP/HTTP to
`OTEL_EXPORTER_OTLP_ENDPOINT` with `ParentBased(TraceIdRatioBased)` sampling
(`OTEL_TRACES_SAMPLER_RATIO`), so a trace is either complete or absent.

What is traced:

- **API**: a `SERVER` span per request named after the route template
  (`POST /api/v1/gps/events`), continuing an incoming W3C `traceparent`.
  Health probes and `/metrics` are not traced.
- **Kafka**: a `PRODUCER` span per publication; `traceparent`/`tracestate`
  travel in **Kafka headers** (never in the event payload). Each consumer
  opens a `CONSUMER` span (`process gps.events`) as the child of the producer
  span, with topic, partition, offset and consumer group attributes; handler
  retries are span events; child spans cover the PostgreSQL insert and the
  Redis projection.
- **DLQ**: the quarantine publication is a producer span; the registry row
  stores the `trace_parent` of the failing consumer span.
- **Asynchronous hand-offs**: replay jobs and DLQ replays store the request's
  `traceparent` in PostgreSQL; the worker span continues that trace. A DLQ
  replay span also **links** to the trace in which the message originally
  failed, and its republication carries a fresh trace context to the consumers.
- **Workers**: `replay_job ...`, `dlq.replay publish`, `retention.run` and
  `retention.batch ...` spans.

Hygiene: route templates only (no query strings, headers or bodies), no
coordinates, payloads, keys, tokens or SQL text; exceptions are recorded by
**type** only. The `X-Correlation-ID` mechanism is unchanged; spans carry it as
`fleetpulse.correlation_id`, and JSON log lines carry `trace_id`/`span_id`
whenever a span is active. Trace, event and correlation ids are never metric
labels.

### Local backend

```powershell
docker compose --profile observability up -d   # Prometheus, Grafana, OTel Collector, Jaeger
# in the shell running FleetPulse processes:
$env:TRACING_ENABLED = "true"
```

The collector listens on `127.0.0.1:4317` (gRPC) and `127.0.0.1:4318` (HTTP),
scrubs sensitive attribute keys defensively (`ops/otel/collector.yaml`) and
forwards to Jaeger (in-memory; UI at <http://127.0.0.1:16686>). Prometheus and
Grafana are unchanged. Nothing requires a cloud account.

### How to

- **Find the trace of a GPS event:** in Jaeger search service `fleetpulse-gps`,
  tag `fleetpulse.event_id=<uuid>`; or take `trace_id` from any JSON log line
  of the request (or search tag `fleetpulse.correlation_id=<X-Correlation-ID>`).
- **Follow API → Kafka → workers:** open the trace of the `POST
  /api/v1/gps/events` span: `send gps.events` (producer) has two consumer
  children, `process gps.events` in `fleetpulse-gps` (with
  `INSERT gps_telemetry` and `live_location apply`) and in
  `fleetpulse-evaluation`.
- **Investigate a failed DLQ replay:** `GET /api/v1/dlq/replays/{id}` shows the
  status and `error_code` (`requarantined`, `payload_unavailable`, ...). In
  Jaeger, the `dlq.replay publish` span (service `fleetpulse-dlq-replay`) sits in
  the trace of the API request that asked for the replay, links to the original
  failure trace, and its producer span leads to the consumer spans of the
  replayed record, including the failing one and its `handler.attempt_failed`
  events. The re-quarantined row's `trace_parent` points at that same span.

## Kubernetes, Helm, KEDA and Kind

A Dockerfile (non-root, read-only root filesystem compatible) and a Helm chart for
the API, all workers, the control tower, the Ingress and scheduled backups live under
[`deploy/`](deploy/README.md), together with KEDA lag-based autoscaling (GPS and
evaluation consumer groups only, capped at the partition count) and Kind scripts for a
local cluster with smoke tests. Installation, upgrades, rollback and the
release-readiness checklist: [`docs/releases.md`](docs/releases.md). Details:
[deploy/README.md](deploy/README.md).

## Redis live-location projection (Milestones 6.1–6.3)

Redis stores the current position of every reporting vehicle so later
milestones can answer "where is it now?" and "what is nearby?" without
scanning PostgreSQL. It is a **rebuildable projection**: PostgreSQL remains
the durable domain store and Kafka remains the event log. Redis is not the
source of truth.

Milestone 6.1 introduced the repository, service and atomic update contract.
Milestone 6.2 connects the standalone Kafka worker to
`LiveLocationService.update_from_event`. Milestone 6.3 adds the read endpoints
documented above. Durable PostgreSQL persistence (Milestone 7.2) and the
PostgreSQL-only history API (Milestone 7.3) are documented separately.

### Key naming and data structures

Every key is namespaced by `REDIS_KEY_PREFIX` (default `fleetpulse`):

| Key                                  | Type            | Purpose                                      |
| ------------------------------------ | --------------- | -------------------------------------------- |
| `{prefix}:live:location:{vehicle_id}` | hash           | Latest observation for one vehicle           |
| `{prefix}:live:geo`                   | GEO sorted set | Vehicle coordinates for radius queries       |

The latest-location hash fields are:

| Field            | Stored as                    | Notes                                   |
| ---------------- | ---------------------------- | --------------------------------------- |
| `vehicle_id`     | UUID string                  | Hash owner and GEO member               |
| `event_id`       | UUID string                  | Idempotency and tie-break key           |
| `latitude`       | decimal string               | `-90` … `90`                            |
| `longitude`      | decimal string               | `-180` … `180`                          |
| `speed_kmh`      | decimal string               | Maps `GpsEvent.speed_kmph`              |
| `heading`        | decimal string or `""`       | Empty string represents a missing value |
| `recorded_at`    | ISO-8601 UTC string          | Device observation time                 |
| `recorded_at_ms` | integer string               | Ordering field used by the Lua script   |
| `received_at`    | ISO-8601 UTC string          | When the projection accepted the event  |
| `received_at_ms` | integer string               | Numeric form of `received_at`           |
| `shipment_id`    | UUID string or `""`          | Optional shipment context               |

The hash deliberately has **no TTL**. A vehicle that stops sending events
keeps its last known position; freshness is calculated from timestamps (see
below) instead of deleting data.

The GEO sorted set uses the vehicle UUID as its member and stores
`(longitude, latitude)`. `GEOADD` adds or moves a vehicle, `GEOPOS` returns its
coordinates and `GEOSEARCH ... BYRADIUS` returns nearby vehicles ordered by
distance. A radius result is therefore backed by the same accepted update that
wrote the hash.

### Ordering, idempotency and atomicity

GPS events can be duplicated or delivered out of order. One Lua script performs
the whole update atomically:

1. Read the stored `recorded_at_ms` and `event_id`.
2. If the stored `recorded_at_ms` is greater, reject the event as **stale**.
3. If the timestamps are equal, compare the canonical UUID strings:
   a larger `event_id` wins; an equal ID is a **duplicate**.
4. Otherwise `HSET` the latest hash and `GEOADD` the new position in the same
   atomic script, then report **applied**.

Because the hash and GEO entry are written by one script, an accepted event
cannot leave the hash updated while the GEO index still points at the old
position. Redis executes the script atomically, so concurrent deliveries
converge on the highest `(recorded_at, event_id)` pair. Repeated delivery of
the same event changes nothing and is idempotent per event.

This is **at-least-once** processing with idempotent projection writes, not
durable exactly-once processing. A crash between Kafka handling and offset
commit can replay an event; the update script recognises the duplicate.

### Freshness and staleness

`recorded_at` is the freshness source. `LiveLocationService.get_location`
returns `stale=true` when `now - recorded_at` exceeds
`REDIS_LOCATION_STALE_AFTER_SECONDS` (default `60`) and reports `age_seconds`.
Future timestamps are treated as fresh with an age of zero. Staleness is a
computed response field, never a key TTL: the last known location remains
queryable so an operator can see where a silent vehicle was last seen.

### Client lifecycle

`app/infrastructure/redis.py` owns one async `redis.asyncio.Redis` client and
one bounded connection pool per process. The FastAPI lifespan creates it,
pings it when `REDIS_ENABLED=true`, stores it on `app.state.redis_client` and
closes it during shutdown. The standalone GPS worker creates its own
`RedisClient` during startup, pings it, and closes it during shutdown; it does
not depend on the FastAPI lifespan. `get_redis_client` and
`get_live_location_service` in `app/api/dependencies.py` inject the shared API
client. No connection is created per request, per message or per GPS event.
Startup fails loudly (without exposing the URL) when Redis is required but
unreachable. Unit tests set `REDIS_ENABLED=false` and never require a Redis
server.

### Redis persistence and recovery

The Compose service persists to `fleetpulse_fleetpulse_redis_data` using AOF
(everysec) plus RDB snapshots, so ordinary container restarts retain live
state. Those mechanisms are not a durability guarantee:

- AOF `everysec` can lose roughly the last second of accepted writes on a hard
  crash; RDB snapshots are point-in-time and can be older.
- Deleting the volume (`docker compose down -v`) or losing the host disk loses
  the projection entirely.
- The local deployment is a single Redis node with no replication or failover.
- Kafka currently retains GPS events according to broker defaults, which are
  not configured for indefinite replay. Redis cannot be guaranteed fully
  reconstructible until retention is explicitly sized for the rebuild window.
- PostgreSQL, not Kafka, is the recovery source: after a Redis loss run the
  [replay worker](#gps-replay-worker-milestone-74) to re-apply durable telemetry.
  A *full* rebuild (clearing the namespace first) is not implemented; the
  incremental mode only adds or advances state.

Because updates are ordered by `recorded_at` and `event_id`, replaying
telemetry in any order converges on the same latest state.

## GPS replay worker (Milestone 7.4)

PostgreSQL (`gps_telemetry`) is the source of truth; Redis only holds the latest
position per vehicle. After a Redis loss, a Redis outage during ingestion or an
interrupted deployment, the replay worker repairs the projection from durable
rows.

```text
PostgreSQL gps_telemetry --(batch, keyset on (recorded_at, event_id))--> replay worker
replay worker --(Lua compare-and-set per event)--> Redis live-location projection
```

### Architecture

- One process, independent of FastAPI and Kafka. It publishes nothing and never
  touches consumer offsets, so it can run next to the live consumer.
- It owns one SQLAlchemy engine and one Redis client, and releases both in a
  `finally` block on success, failure and cancellation.
- Rows are read in batches ordered by `(recorded_at, event_id)`. The cursor is
  the strict tuple comparison `(recorded_at, event_id) > (last_recorded_at,
  last_event_id)`, so rows sharing a timestamp are never skipped or repeated.
  Memory is bounded by one batch (`--batch-size`, at most 5000).
- Every batch is read in its own short-lived session that is closed *before*
  any Redis write, so a slow Redis never holds a PostgreSQL connection or an
  open transaction.
- Each row goes through the same atomic Lua script as live ingestion. Older
  telemetry can never overwrite a newer live location, and a concurrent live
  event that is newer than a replayed row always wins.
- Unfiltered replay is served by `ix_gps_telemetry_recorded_at_event_id`;
  vehicle and shipment replays use their history indexes. Apply the migration
  with `alembic upgrade head`.

### Running it

```powershell
docker compose up -d postgres redis
alembic upgrade head

# Everything, oldest first
python -m app.workers.gps_replay

# One vehicle, small batches
python -m app.workers.gps_replay --vehicle-id <uuid> --batch-size 500

# One shipment inside an inclusive UTC window
python -m app.workers.gps_replay --shipment-id <uuid> `
  --from 2026-01-01T00:00:00+00:00 --to 2026-01-02T00:00:00+00:00

# Smoke test: only the first 1000 events
python -m app.workers.gps_replay --max-events 1000 --log-level DEBUG
```

| Argument | Meaning |
| --- | --- |
| `--vehicle-id UUID` | Replay only this vehicle. Mutually exclusive with `--shipment-id`. |
| `--shipment-id UUID` | Replay only this shipment. |
| `--from TS`, `--to TS` | Inclusive `recorded_at` bounds, ISO 8601 **with** a UTC offset (naive values are rejected). `--from` must not be after `--to`. |
| `--batch-size N` | Rows per PostgreSQL batch, 1-5000 (default 100). |
| `--max-events N` | Stop after `N` events in `(recorded_at, event_id)` order; `N >= 1`. Never reads more than the cap. |
| `--mode incremental` | The only mode of this one-shot CLI: re-apply without clearing Redis. For a full rebuild use a `rebuild` [replay job](#managed-replay-jobs). |
| `--log-level LEVEL` | Override `LOG_LEVEL`. |

Invalid arguments exit with code 2. The worker requires `REDIS_ENABLED=true`.

### Outcomes, failure and retry semantics

A finished run logs `batches`, `scanned`, `applied`, `unchanged` (exact
duplicate), `stale` (older than Redis) and `rejected`; `scanned` always equals
the sum of the four outcomes.

| Situation | Behaviour | Exit code |
| --- | --- | --- |
| Run completes | Counters logged | 0 |
| PostgreSQL or Redis unavailable at start | Nothing applied, resources released | 1 |
| Redis write fails mid-run | Fail-fast: the run aborts at that event, which is logged by id and not counted | 1 |
| PostgreSQL read fails mid-run | Aborts after the batches already applied | 1 |
| Event Redis can never store (latitude beyond +/-85.05112878, the Redis GEO limit) | Skipped, counted as `rejected`, logged by event id; the run continues | 1 at the end |
| `Ctrl+C` | Resources released | 130 |

Logs contain event ids and exception types, never connection URLs or
credentials.

### Cursor and restart limitations

- Replay is **safe to rerun from the beginning**, any number of times: applied
  rows are `unchanged` or `stale` on the second pass.
- This one-shot CLI does **not resume**: its cursor is in memory for one run
  only. After a failure or interrupt, rerun the same command (use `--from` to
  narrow it). Durable, resumable replay is provided by the
  [managed replay jobs](#managed-replay-jobs).
- Concurrent live ingestion is safe, but replay is a snapshot-free scan: rows
  committed behind the cursor while a run is in progress are not revisited
  (the live consumer already projects them).
- Redis is never cleared. Vehicles absent from PostgreSQL keep their Redis
  state.

## Operational intelligence (replay jobs, geofences, alerts, observability)

PostgreSQL stays the source of truth. Redis is a projection that can be thrown
away and rebuilt. Kafka delivers **at least once**: every effect below is
idempotent, and nothing here claims exactly-once processing.

```text
                  POST /api/v1/locations
                            |
                            v
                 Kafka  gps.events  (key = vehicle_id)
                  |                         |
   group fleetpulse-gps-processors   group fleetpulse-evaluation
                  |                         |
          gps_worker                evaluation_worker
        PostgreSQL + Redis      geofence state + alerts (PostgreSQL)
                                            |
   alert_monitor (every 60 s) --------------+--> alerts, alert_transitions
   replay_worker (jobs table) --> Redis projection (active / shadow namespace)
```

### Processes

Every worker is an independent process; none is started by the API.

| Command | Role | Needs |
| --- | --- | --- |
| `uvicorn app.main:app` | REST API, `GET /metrics` | PostgreSQL, Kafka, Redis |
| `python -m app.workers.gps_worker` | Persist telemetry, then project to Redis | Kafka, PostgreSQL, Redis |
| `python -m app.workers.evaluation_worker` | Geofence enter/exit and route-deviation alerts | Kafka, PostgreSQL |
| `python -m app.workers.alert_monitor` | Vehicle-inactivity alerts (`--once` runs one cycle) | PostgreSQL |
| `python -m app.workers.replay_worker` | Executes replay and rebuild jobs (`--once` drains the queue) | PostgreSQL, Redis |
| `python -m app.workers.gps_replay` | Legacy one-shot incremental replay (Milestone 7.4) | PostgreSQL, Redis |

All workers accept `--duration-seconds`, `--log-level` and `--metrics-port`, and
stop gracefully on `Ctrl+C`/`SIGTERM` (the record or job in flight is finished
or checkpointed first). Several instances of the same worker can run at once.

### Kafka topics and consumer groups

| Topic | Producer | Consumer group | Purpose |
| --- | --- | --- | --- |
| `gps.events` | API | `fleetpulse-gps-processors` | Persistence and Redis projection |
| `gps.events` | API | `fleetpulse-evaluation` | Geofences and route deviation |
| `gps.events.dlq` | gps worker | - | Persistence/projection failures |
| `gps.events.evaluation.dlq` | evaluation worker | - | Evaluation failures |

Each group keeps its own offsets and receives every event, so a slow or stopped
evaluator never delays persistence, and either group can be replayed by giving
it a new group id. Settings validation rejects equal group ids and shared DLQ
topics. The two workers are not ordered against each other: the evaluator never
assumes an event is already persisted (see *Known limitations*).

### Managed replay jobs

`POST /api/v1/replay-jobs` creates a durable job in PostgreSQL (`replay_jobs`);
a replay worker executes it. Jobs survive restarts: the cursor `(recorded_at,
event_id)` and the counters are checkpointed together, so a crashed worker's job
is resumed by another worker from the last checkpoint without double counting.

```powershell
# Re-apply one vehicle's last day to the active projection
curl -X POST http://127.0.0.1:8000/api/v1/replay-jobs -H "Content-Type: application/json" -d '{
  "kind": "incremental", "vehicle_id": "<uuid>", "batch_size": 500,
  "window_start": "2026-06-01T00:00:00+00:00", "window_end": "2026-06-02T00:00:00+00:00"
}'

# Full, safe rebuild of the whole projection
curl -X POST http://127.0.0.1:8000/api/v1/replay-jobs -H "Content-Type: application/json" -d '{"kind": "rebuild"}'

curl http://127.0.0.1:8000/api/v1/replay-jobs/<job-id>             # status, progress, cursor, phase
curl "http://127.0.0.1:8000/api/v1/replay-jobs?status=running"      # list (also ?kind=, paging)
curl -X POST http://127.0.0.1:8000/api/v1/replay-jobs/<job-id>/cancel
```

| Endpoint | Meaning |
| --- | --- |
| `POST /api/v1/replay-jobs` | `202` + the queued job. `kind` is `incremental` (default) or `rebuild`. Scope: `vehicle_id` *or* `shipment_id`, optional inclusive `window_start`/`window_end` (with UTC offset), `batch_size` 1-5000, `max_events`. A rebuild always covers everything, so scope filters are `422`. An equal active job is `409`. |
| `GET /api/v1/replay-jobs/{id}` | Status (`queued`, `running`, `completed`, `failed`, `cancelled`), `progress` (batches, scanned/applied/unchanged/stale/rejected, cursor), `phase`, attempts, lease holder, error code/message. |
| `GET /api/v1/replay-jobs` | Newest first; filters `status`, `kind`; `page`, `page_size`. |
| `POST /api/v1/replay-jobs/{id}/cancel` | A queued job is cancelled at once; a running job stops at its next checkpoint (`cancel_requested` is set), and immediately if its worker is gone. A job that already finished or was cancelled is `409`. A rebuild past activation cannot be undone and completes instead. |

Coordination: workers claim jobs with `FOR UPDATE SKIP LOCKED` under a lease
(`REPLAY_JOB_LEASE_SECONDS`); every write is fenced by the lease holder, so a
worker that lost its lease cannot overwrite the new owner. A partial unique index
on `(kind, scope_key)` allows one active job per scope. Transient Redis or
PostgreSQL failures re-queue the job with a backoff (`REPLAY_JOB_MAX_ATTEMPTS`),
then it is `failed` with an error code. Replay is a compare-and-set, so repeating
a batch is harmless and older telemetry never overwrites a newer live location.

### Safe full projection rebuild

A `rebuild` job never touches the active projection until the new one is proven:

1. **Register** a shadow namespace (`projection:shadow` pointer). From this
   instant one Lua script applies every live write to the active namespace
   *and* the shadow, so events that arrive during the rebuild are not lost.
2. **Replay** all durable telemetry into the shadow with the same atomic
   compare-and-set (a late row can never overwrite a newer one).
3. **Catch up**: rows received since `watermark - PROJECTION_CATCHUP_MARGIN_SECONDS`
   are replayed once more (idempotent defence in depth).
4. **Verify**: every vehicle with telemetry must exist in the shadow, and the
   shadow must be at least as new as the active projection for every vehicle.
   A failed verification aborts the job and discards the shadow.
5. **Activate**: a single Lua script switches `projection:active` and drops the
   shadow registration. All readers and writers resolve the active namespace per
   operation, so none of them sees a half-switched state.
6. **Clean up**: after `PROJECTION_CLEANUP_GRACE_SECONDS` the superseded namespace
   is deleted (only keys of that exact namespace; never `FLUSHDB`).

Keys are `{prefix}:ns:{namespace}:...` for namespaces created by rebuilds;
the original un-namespaced keys remain the active projection until the first
activation, so existing data keeps working. A failed or cancelled rebuild
discards only its shadow. If the worker crashes, the job resumes from its
persisted phase and cursor; if the shadow registration was lost, it restarts
from scratch. A stale namespace left by a crash is removed by the next rebuild's
cleanup.

### Geofences

Circles and simple polygons, fleet-wide or bound to one vehicle, with an optional
dwell time. Entry/exit detection runs in the evaluation worker, never in the
ingestion API, so it cannot slow event acceptance.

```powershell
# Circle, fleet-wide, a vehicle must stay on the other side for 30 s before an alert
curl -X POST http://127.0.0.1:8000/api/v1/geofences -H "Content-Type: application/json" -d '{
  "name": "Berlin depot", "shape": "circle",
  "center_latitude": 52.52, "center_longitude": 13.405, "radius_meters": 500,
  "dwell_seconds": 30
}'

# Polygon bound to one vehicle (at least 3 vertices; the closing vertex is optional)
curl -X POST http://127.0.0.1:8000/api/v1/geofences -H "Content-Type: application/json" -d '{
  "name": "Yard", "shape": "polygon", "vehicle_id": "<uuid>",
  "vertices": [{"latitude": 52.51, "longitude": 13.40}, {"latitude": 52.51, "longitude": 13.42},
               {"latitude": 52.53, "longitude": 13.42}, {"latitude": 52.53, "longitude": 13.40}]
}'
```

| Endpoint | Meaning |
| --- | --- |
| `POST /api/v1/geofences` | `201`. Validation errors are `422` (see below). Unknown `vehicle_id` is `404`. |
| `GET /api/v1/geofences` | Newest first; filters `vehicle_id`, `is_active`, `shape`, `q` (part of the name); paging. |
| `GET /api/v1/geofences/{id}` | One geofence. |
| `PATCH /api/v1/geofences/{id}` | Partial update. Geometry is replaced as a whole (send `shape` with its fields); `"vehicle_id": null` makes it fleet-wide. With `expected_updated_at`, `409 stale_update` if somebody changed it since. |
| `POST /api/v1/geofences/{id}/deactivate`, `/activate` | Idempotent. Deactivated geofences are ignored by the evaluator but kept. Activating resets the per-vehicle states. |
| `DELETE /api/v1/geofences/{id}` | `204`. Alerts that referenced it are kept (`geofence_id` becomes `null`). |
| `GET /api/v1/geofences/{id}/vehicles?state=inside` | Per-vehicle state (`inside`/`outside`, pending transition, last event). |

Validation: latitude -90..90, longitude -180..180; circle radius > 0 and at most
500 000 m; polygon 3-200 vertices, no self-intersection, not degenerate
(collinear), longitude span at most 180 degrees (no antimeridian crossing);
`dwell_seconds` 0-86400. Planar ray casting is used for polygons, so very large
polygons near the poles are not supported.

Semantics:

- A boundary point is **inside** (circle: great-circle distance <= radius).
- Per (geofence, vehicle) state lives in PostgreSQL. An event is applied only if
  its `(recorded_at, event_id)` is **strictly newer** than the stored pair: a
  redelivery (equal) is a duplicate and a late event (older) is out of order;
  both change nothing.
- A vehicle first seen inside counts as an **enter**; first seen outside raises
  nothing.
- With `dwell_seconds = D` the vehicle must be observed on the other side of the
  boundary for `D` seconds (measured on event timestamps) before the transition
  is confirmed. Coming back cancels the pending transition (flapping is
  suppressed).
- The state change and its alert are written in **one transaction**; the alert's
  `dedupe_key` contains the confirming event id, so a crash can never leave one
  without the other and a redelivery never duplicates the alert.
- The same transaction adds `vehicle.geofence_entered` or `vehicle.geofence_left` to the
  event log. With `notify_on_enter` / `notify_on_exit` (both off by default) the
  notification worker also tells people ([`docs/notifications.md`](docs/notifications.md)).
- Definitions are cached for `EVALUATION_CACHE_TTL_SECONDS`; whether a geofence
  is still active is always re-checked inside the transaction.

### Alerts

Alert types: `GEOFENCE_ENTER`, `GEOFENCE_EXIT`, `VEHICLE_INACTIVE`,
`ROUTE_DEVIATION`. Severity: `info`, `warning`, `critical`. Lifecycle:
`open -> acknowledged -> resolved` (or `open -> resolved`); every change is
recorded in `alert_transitions` with its actor and note.

```powershell
curl "http://127.0.0.1:8000/api/v1/alerts?status=open&type=VEHICLE_INACTIVE&vehicle_id=<uuid>"
curl "http://127.0.0.1:8000/api/v1/alerts?unresolved_only=true&created_from=2026-06-01T00:00:00%2B00:00"
curl http://127.0.0.1:8000/api/v1/alerts/<alert-id>                 # includes the history
curl -X POST http://127.0.0.1:8000/api/v1/alerts/<alert-id>/acknowledge -H "Content-Type: application/json" -d '{"actor": "dispatcher-1", "note": "calling the driver"}'
curl -X POST http://127.0.0.1:8000/api/v1/alerts/<alert-id>/resolve
```

| Endpoint | Meaning |
| --- | --- |
| `GET /api/v1/alerts` | Newest first. Filters: `status`, `type`, `severity`, `vehicle_id`, `shipment_id`, `geofence_id`, `created_from`/`created_to` (inclusive, with offset), `unresolved_only`; `page`, `page_size` (max 100). |
| `GET /api/v1/alerts/{id}` | Alert with its status history. |
| `POST /api/v1/alerts/{id}/acknowledge` | Optional body `{actor, note}`. Repeating it changes nothing; a resolved alert is `409`. |
| `POST /api/v1/alerts/{id}/resolve` | Optional body. Repeating it changes nothing. |

`actor` is an optional free-text label kept for backwards compatibility.
Authenticated calls record the verified `user:<uuid>` label and the
`acknowledged_by_user_id` / `resolved_by_user_id` / `actor_user_id` columns;
system transitions use `system`. Free-text values are never proof of identity.

Idempotent creation and re-trigger rules:

| Alert | Deduplication | Re-trigger |
| --- | --- | --- |
| Geofence enter/exit | `geofence:{id}:{vehicle}:{enter\|exit}:{event_id}` | A new transition has a new confirming event, so a new alert |
| `VEHICLE_INACTIVE` | one per silence **episode** (`inactive:{vehicle}:{last_seen_ms}`) and one unresolved per vehicle (partial unique index) | Raised again only after the vehicle reported and went silent again; an operator resolving an alert does not re-raise the same episode |
| `ROUTE_DEVIATION` | keyed by the triggering event; one unresolved per vehicle and shipment | If an operator resolves it while the vehicle is still off route, the next off-route event raises a fresh alert |

Creation is `INSERT ... ON CONFLICT DO NOTHING`, so concurrent workers and
redeliveries cannot create duplicates, and metrics count each alert once.

**Inactivity.** A vehicle with status `active` that has reported at least once is
inactive when its newest telemetry was *received* (`received_at`, assigned by
PostgreSQL, so a wrong device clock cannot hide silence) more than
`ALERT_INACTIVITY_THRESHOLD_SECONDS` ago. The monitor
(`python -m app.workers.alert_monitor`) scans in keyset batches, raises alerts,
and resolves them automatically when the vehicle reports again or stops being
`active`. Several monitors may run at once.

The monitor is **safe by default** and will not start until it is told what to
watch (exit code 2 and a log line explain what is missing):

```powershell
# 1. See what would happen. Writes nothing (the real statements run, then roll back).
python -m app.workers.alert_monitor --fleet --once --dry-run

# 2. Watch explicit vehicles only ...
python -m app.workers.alert_monitor --vehicle-id <uuid> --vehicle-id <uuid>

# 3. ... or opt in to the whole fleet.
python -m app.workers.alert_monitor --fleet
```

| Guard | Setting / flag | Default | Effect |
|---|---|---|---|
| Explicit scope | `--vehicle-id` (repeatable), `--fleet`; `ALERT_MONITOR_VEHICLE_IDS`, `ALERT_MONITOR_FLEET_SCOPE` | none: refuses to start | Never alerts on vehicles nobody asked about |
| Dormancy ceiling | `--max-age-seconds`, `ALERT_INACTIVITY_MAX_AGE_SECONDS` | 86400 | A vehicle silent for longer is *dormant* (old test data, retired vehicle): no alert |
| Startup grace | `--startup-grace-seconds`, `ALERT_MONITOR_STARTUP_GRACE_SECONDS` | 300 | No *new* alerts for this long after start, so a recovering pipeline can persist its backlog first. Resolving continues. Not applied to `--once` |
| Dry run | `--dry-run` | off | Reports `would_be_created` / `would_be_resolved` and the first 20 vehicle ids; no writes, no metrics |

Startup validation rejects an interval that is not shorter than the threshold, a
ceiling that does not exceed the threshold, a malformed vehicle list, and a list
combined with the fleet flag. A shutdown request is honoured between batches
(each batch is its own transaction, so a stop never leaves a half-written batch);
the next cycle simply continues, because every step is idempotent.
`/health/ready` of the monitor reports *not ready* when no cycle has completed for
three intervals plus 60 s, so a wedged loop is visible even though the process is up.

**Route deviation.** The expected route of a shipment is the great-circle segment
from its origin to its destination (both must contain `latitude`/`longitude`).
For an event carrying the `shipment_id` of an `in_transit` shipment, the
deviation is the shortest distance from the position to that segment. It is
*off route* above `ROUTE_DEVIATION_THRESHOLD_METERS` and *back on route* at or
below `threshold * ROUTE_DEVIATION_CLEAR_RATIO` (hysteresis). An alert needs
`ROUTE_DEVIATION_MIN_CONSECUTIVE_EVENTS` consecutive off-route observations
(previous ones come from persisted telemetry, so a restart reaches the same
decision), is `critical` above twice the threshold, and is resolved
automatically when the vehicle is back on route or the shipment leaves
`in_transit`. A late event describing a past deviation is ignored.

### Observability

**Metrics.** The API serves `GET /metrics`; each worker serves `/metrics`,
`/health/live` and `/health/ready` when given a port (`--metrics-port`, or
`WORKER_METRICS_PORT`; `0` disables it). Workers bind to `127.0.0.1` unless
`WORKER_METRICS_HOST` says otherwise. `/health/ready` is `503` until the worker is
the worker has connected its dependencies. The replay worker and the alert
monitor also report not-ready while they cannot reach PostgreSQL or Redis.

| Family | Metrics (prefix `fleetpulse_`) |
| --- | --- |
| API | `http_requests_total{method,route,status}`, `http_request_duration_seconds{method,route}`, `gps_ingest_total{result}` |
| Consumers | `consumer_messages_total{consumer,outcome}`, `consumer_processing_seconds{consumer}`, `kafka_consumer_lag{consumer,topic,partition}` |
| Redis | `redis_operations_total{operation,outcome}`, `redis_operation_duration_seconds{operation}` |
| Replay | `replay_jobs_total{kind,status}`, `replay_jobs_running{kind}`, `replay_events_total{outcome}`, `replay_batch_duration_seconds`, `projection_activations_total` |
| Geofences and alerts | `geofence_evaluations_total{result}`, `geofence_transitions_total{direction}`, `alerts_created_total{type,severity}`, `alerts_auto_resolved_total{type}`, `alerts_unresolved{type,status}`, `alert_monitor_cycles_total{result}` |
| Workers | `worker_up{worker}` |

Label values are fixed enumerations and route **templates**; vehicle ids, event
ids, URLs, connection strings and other request data never become labels, and
unmatched URLs share one `unmatched` label. The endpoints are operational data:
expose them to the monitoring network only. Set `METRICS_ENABLED=false` to remove
the API endpoint and request metrics.

**Correlation ids.** Every API response carries `X-Correlation-ID` (the request's
header when it is a safe value up to 64 characters of `A-Z a-z 0-9 . _ : -`,
otherwise a generated one). The id appears in every log line of the request
(`[id]` in text logs, `correlation_id` in JSON logs) and is sent to Kafka as the
`x-correlation-id` message header, so the consumers' log lines for that event
carry the same id. It is a header, never part of the event payload.
`LOG_FORMAT=json` switches to one JSON object per line; passwords and
connection strings are not logged (exception text is omitted in JSON logs).

**Prometheus and Grafana (optional, local).**

```powershell
docker compose --profile observability up -d prometheus grafana
```

Both containers bind to `127.0.0.1` (Prometheus `:9090`, Grafana `:3000`, login
`admin` with `GRAFANA_ADMIN_PASSWORD`, default `fleetpulse-local` - change it for
anything shared). Prometheus reaches the host processes through
`host.docker.internal`, so start them on the host with these ports and
`WORKER_METRICS_HOST=0.0.0.0` (the container cannot reach a loopback-only
endpoint):

```powershell
$env:WORKER_METRICS_HOST = "0.0.0.0"
uvicorn app.main:app --host 0.0.0.0 --port 8000
python -m app.workers.gps_worker --metrics-port 9101
python -m app.workers.evaluation_worker --metrics-port 9102
python -m app.workers.alert_monitor --metrics-port 9103
python -m app.workers.replay_worker --metrics-port 9104
python -m app.workers.dlq_replay_worker --metrics-port 9105
python -m app.workers.retention_worker --metrics-port 9106
python -m app.workers.notification_worker --metrics-port 9107
```

Prometheus scrape targets, the alert rules (each names its runbook in
[`docs/runbooks.md`](docs/runbooks.md)) and the provisioned **FleetPulse -
Operations** dashboard live in [ops/](ops/).
`0.0.0.0` exposes the
worker endpoints on every network interface of the host: use it on a development
machine only.

### Production hardening and deployment restrictions

**Authentication and authorization are application-level, not transport-level.**
Every API route enforces a bearer token plus an explicit permission (or the
narrow `X-Service-Token`), and staging/production refuse to start with
authentication disabled. TLS, a trusted reverse proxy or VPN, and network
isolation are still part of the deployment:

- **Do not expose the API, `/metrics`, the worker metrics ports, PostgreSQL,
  Redis or Kafka to the internet.** Redis and Kafka have no authentication or TLS
  in this stack. `compose.yaml` now publishes PostgreSQL, Kafka and Redis on
  `127.0.0.1` only (`PUBLISH_HOST`, default `127.0.0.1`; it used to listen on all
  interfaces, which exposed an unauthenticated Redis to the local network). Existing
  containers pick this up with `docker compose up -d`.
- **Workers bind their metrics endpoint to `127.0.0.1`.** `WORKER_METRICS_HOST=0.0.0.0`
  is only for a Prometheus container on the same host or a private scrape network.
- **`/metrics` of the API is unauthenticated by default.** Set `METRICS_AUTH_TOKEN`
  to require `Authorization: Bearer <token>`, or `METRICS_ENABLED=false` to remove
  it and the request metrics. Block it at the proxy for external clients. Metric labels are
  low-cardinality and never contain ids, URLs or configuration; the exposition is
  covered by a test that searches it for connection strings and secrets.
- **Host header allow-list.** `ALLOWED_HOSTS` (comma separated, default `*`) enables
  Starlette's trusted-host check; `*` is **rejected at startup** when `APP_ENV` is
  `staging` or `production`. No CORS headers are sent, so browsers cannot call the
  API cross-origin. The web application is served with `/api` under one origin
  ([`docs/frontend.md`](docs/frontend.md#deploy)).
- **Interactive docs** (`/docs`, `/redoc`, `/openapi.json`) exist only when
  `APP_ENV=development`.
- **Input limits.** Geofence polygons are limited in vertices, circles in radius,
  dwell time is capped, list endpoints are paginated with a maximum page size, replay
  batch sizes are capped, and every identifier is a validated UUID. Error responses
  never echo driver messages, connection strings or stack traces; unhandled
  exceptions are logged with their correlation id and answered with a generic 500.
- **Secrets.** Connection URLs are `SecretStr` and never logged. `.env` is ignored by git.
  Use real secrets (not the Compose development defaults) outside local development.
- **Redis namespaces.** The projection uses `{prefix}:ns:{id}:*` keys and two
  pointers. Anything that can reach Redis can rewrite them, so Redis access control
  is a network concern here. Rebuilds only ever delete keys under their own prefix and
  never the active or the registered shadow namespace; `FLUSHDB` is never used.
- **Worker restarts.** Every worker handles `SIGTERM`/`SIGINT` gracefully and is safe
  to restart at any time: Kafka consumers use manual commits (at-least-once, idempotent
  effects), replay jobs resume from their last fenced checkpoint, and the monitor
  continues idempotently. Use `restart: unless-stopped` (or the platform equivalent) and
  one process per role; running several of a role is supported.
- **Replay job fencing.** A job claim increments `attempts`; every checkpoint, requeue and
  terminal update is conditional on `status = running`, `locked_by` **and** `attempts`
  matching the claim. A zombie worker that wakes up after its lease expired is rejected
  even if an operator pinned the same `--worker-id` on both replicas (worker ids are
  validated: 1-128 characters of letters, digits and `. _ : -`). A worker only discards a
  rebuild's shadow namespace after confirming it still owns the job, and a cancelled or
  retry-exhausted rebuild taken over from a dead worker discards the shadow its predecessor
  registered (it used to stay registered and keep dual-writing).

### Known limitations and production risks

- **The two Kafka groups are not ordered against each other.** The evaluator
  works from the event itself, but route deviation reads *previous* positions
  from `gps_telemetry`. If the persistence worker lags, an event may be judged
  with fewer previous points (it is then `pending`, not wrongly alerted) and the
  next event decides. Run the persistence worker alongside the evaluator.
- **Dead-lettering is final for the group.** After `KAFKA_MAX_PROCESSING_ATTEMPTS`
  database failures a message goes to the DLQ and the offset advances; a long
  PostgreSQL outage can therefore dead-letter many events. Nothing replays the
  DLQ automatically. Geofence state is repaired by newer events; a missed
  transition alert is not re-created.
- **Geofence state is per (geofence, vehicle) and eventually consistent.** Edits
  take effect within `EVALUATION_CACHE_TTL_SECONDS`; changing geometry or the
  vehicle binding resets the states, so a vehicle already inside is treated as a
  first sighting and raises an enter alert.
- **Geometry is planar** for polygons (accurate for city-scale areas; not for
  polygons spanning many degrees, near the poles or across the antimeridian,
  which are rejected). Route deviation uses the straight great-circle line, not
  the road network.
- **A fleet-wide monitor scans every active vehicle each cycle.** Cost is bounded by
  keyset batches and the `(vehicle_id, received_at DESC)` index but grows with fleet
  size; shard very large fleets with `--vehicle-id` lists (one monitor per shard).
- **Authentication is application-level, not transport-level.** Every API route
  requires a bearer token (or the narrow service token) and is authorized by
  permission, but the development Compose stack still serves plain HTTP. Put TLS
  and a trusted reverse proxy in front of it, and keep `/metrics` on the
  monitoring network. Alert actors retain historical free-text values alongside
  the new verified user ids.
- **Reader/writer switch.** Live writers resolve the active and shadow namespaces
  inside one Lua script, so activation is atomic for writers. Readers resolve the
  pointer and then read in a second round trip; a request that straddles activation
  can still read the superseded namespace, which is why it is kept for
  `PROJECTION_CLEANUP_GRACE_SECONDS` (30 s) before deletion. A read slower than the grace
  period could miss a vehicle once.
- **A projection rebuild cannot be cancelled once activated.** Cancelling during the
  post-activation grace period is ignored; leftovers of the superseded namespace are
  swept by the next rebuild.
- **Retention.** `gps_telemetry`, `alerts` and `alert_transitions` grow without
  bound; there is no partitioning or retention job.
- **A rebuild reads all telemetry** in keyset batches (bounded memory), so its
  duration grows with the table. Redis needs room for two copies of the
  projection while it runs (the 256 MB `noeviction` limit in `compose.yaml` is
  for development).
- **Single-broker, single-node development stack.** Replication, TLS, SASL and
  Kafka/Redis high availability are not configured.

## Live-location read API (Milestone 6.3)

Three read endpoints expose the Redis projection, limited to the vehicles of the
organization the caller acts in (their ids come from PostgreSQL). They never query
PostgreSQL for location data and never expose Redis keys, commands or
connection details.

| Method | Path                              | Purpose                                      |
| ------ | --------------------------------- | -------------------------------------------- |
| GET    | `/api/v1/locations/{vehicle_id}`  | Latest location for one vehicle              |
| GET    | `/api/v1/locations`               | Paginated latest locations                   |
| GET    | `/api/v1/locations/nearby`        | Vehicles within a radius, nearest first      |

The single-vehicle and list responses contain `vehicle_id`, `event_id`,
`latitude`, `longitude`, `speed_kmh`, `heading`, `recorded_at`, `received_at`,
optional `shipment_id`, `is_stale` and non-negative `age_seconds`.

```powershell
# One vehicle
curl.exe "http://127.0.0.1:8000/api/v1/locations/0b6f2c9a-1d2e-4f3a-8b7c-9d0e1f2a3b4c"

# One page, optionally filtered by freshness or vehicle
curl.exe "http://127.0.0.1:8000/api/v1/locations?page=1&page_size=20"
curl.exe "http://127.0.0.1:8000/api/v1/locations?is_stale=true"
curl.exe "http://127.0.0.1:8000/api/v1/locations?vehicle_id=0b6f2c9a-1d2e-4f3a-8b7c-9d0e1f2a3b4c"

# Nearby: Berlin centre, 5 km, nearest 20
curl.exe "http://127.0.0.1:8000/api/v1/locations/nearby?latitude=52.52&longitude=13.405&radius=5&unit=km&limit=20"
```

List responses use `items`, `page`, `page_size`, `total` and `total_pages`.
`page` defaults to `1`; `page_size` defaults to `20` and is capped by
`REDIS_LOCATION_MAX_PAGE_SIZE` (default `100`, hard API maximum `500`). Ordering
is deterministic for a fixed dataset: members come from the existing
`{prefix}:live:geo` sorted set in rank order (geohash score, then member). The
unfiltered path reads the positions of the organization's vehicles in the index
and then only the requested page of hashes. Filtering by `is_stale` reads the
hashes of all of them in bounded batches, because freshness lives in the hash;
its `total` is the exact number of matches at scan time. Both grow with the size
of that fleet.

The projection is live, not a snapshot. A GPS update can move a vehicle in the
GEO rank or change the index size between page requests, so a client paginating
slowly may see an item on two adjacent pages or miss one. `total` is an
instantaneous count. Clients that need a stable view should request a larger
page or retry the sequence.

### Nearby search

| Parameter       | Required | Default | Rules                                              |
| --------------- | -------- | ------- | -------------------------------------------------- |
| `latitude`      | yes      | —       | `-90` … `90`                                       |
| `longitude`     | yes      | —       | `-180` … `180`                                     |
| `radius`        | yes      | —       | Positive, in `unit`; at most `REDIS_LOCATION_NEARBY_MAX_RADIUS_KM` (default `100` km) |
| `unit`          | no       | `km`    | `m`, `km` or `mi`                                  |
| `limit`         | no       | `50`    | `1` … `REDIS_LOCATION_NEARBY_MAX_LIMIT` (default `500`) |
| `exclude_stale` | no       | `false` | Drop stale vehicles from the candidate window      |

The endpoint uses `GEOSEARCH ... BYRADIUS ... ASC` and fetches all matching
hashes with one pipeline. The response echoes `center`, `radius` and `unit`, and
each item carries the same location/freshness fields plus `distance` in the
requested unit. No match is an empty `items` list with `200`. With
`exclude_stale=true`, up to three times `limit` nearest vehicles are read so
stale entries can be removed without scanning the entire GEO index; a very
stale-heavy area may therefore return fewer than `limit` items.

### Freshness and errors

`is_stale` is calculated from `recorded_at` and
`REDIS_LOCATION_STALE_AFTER_SECONDS` (default `60`); `age_seconds` is clamped
to zero for future timestamps. Redis key TTLs are never used for freshness and
stale vehicles are not removed from the GEO index.

| Condition                                  | Status | Error code            |
| ------------------------------------------ | ------ | --------------------- |
| No live location for the vehicle           | `404`  | `not_found`           |
| Invalid UUID, coordinates, unit or bounds  | `422`  | `validation_error`    |
| Redis unreachable, timing out or corrupt   | `503`  | `service_unavailable` |

Malformed hashes encountered during a page or nearby scan are logged and
skipped; a corrupt hash requested directly returns `503` instead of pretending
the vehicle is unknown. Redis is required for these reads: if it is unavailable
the API answers `503` with the standard envelope and no Redis internals. The
live projection is rebuildable and is not the source of truth; geofencing,
alerts and ETA features are later milestones.

## GPS history API (Milestone 7.3)

Two read-only endpoints expose durable GPS telemetry. They query **PostgreSQL
only** and never read the Redis live-location projection:

| Method | Path                                                   | Purpose                          |
| ------ | ------------------------------------------------------ | -------------------------------- |
| GET    | `/api/v1/vehicles/{vehicle_id}/locations/history`      | History for one vehicle          |
| GET    | `/api/v1/shipments/{shipment_id}/locations/history`    | History for one shipment         |

This is the key split between the two location APIs:

- **Live location** (`/api/v1/locations...`) answers "where is the vehicle
  now?" from the Redis projection and can return `503` when Redis is
  unavailable.
- **History** (`.../locations/history`) answers "where was it between these
  timestamps?" from the durable `gps_telemetry` table in PostgreSQL. It does not
  contact Redis at all, so historical reads keep working when Redis is down.

### Query parameters

Both endpoints accept the same parameters:

| Parameter   | Default | Rules                                                        |
| ----------- | ------- | ------------------------------------------------------------ |
| `from`      | —       | Optional inclusive lower bound for `recorded_at`             |
| `to`        | —       | Optional inclusive upper bound for `recorded_at`             |
| `page`      | `1`     | Integer, minimum `1`                                         |
| `page_size` | `50`    | Integer, minimum `1`, maximum `200`                          |
| `sort`      | `desc`  | `desc` (newest first) or `asc` (oldest first)                |

`from` and `to` must be ISO 8601 timestamps **with a timezone offset**. They are
normalised to UTC before querying, and both bounds are inclusive. Naive
timestamps and ranges where `from` is later than `to` are rejected with `422`.

Ordering is deterministic: `recorded_at` first, then `event_id` as the
tie-breaker, in the requested direction. Pagination therefore stays stable for
an unchanged dataset, including when several observations share the same
timestamp.

### Examples

```powershell
# Newest-first default page for a vehicle
curl.exe "http://127.0.0.1:8000/api/v1/vehicles/0b6f2c9a-1d2e-4f3a-8b7c-9d0e1f2a3b4c/locations/history"

# Inclusive UTC time window, oldest first, second page
curl.exe "http://127.0.0.1:8000/api/v1/vehicles/0b6f2c9a-1d2e-4f3a-8b7c-9d0e1f2a3b4c/locations/history?from=2026-01-01T00:00:00Z&to=2026-01-02T00:00:00Z&sort=asc&page=2&page_size=100"

# History associated with a shipment
curl.exe "http://127.0.0.1:8000/api/v1/shipments/7c9e6679-7425-40de-944b-e07fc1f90ae7/locations/history?page_size=20"
```

### Response shape

History uses the same pagination envelope as the other list endpoints:
`items`, `total`, `page`, `page_size` and `pages`. Each item contains only
public telemetry fields; ORM objects are never exposed.

```json
{
  "items": [
    {
      "event_id": "6f1c2b1e-9f7a-4b1a-9c2d-3a4b5c6d7e8f",
      "vehicle_id": "0b6f2c9a-1d2e-4f3a-8b7c-9d0e1f2a3b4c",
      "shipment_id": "7c9e6679-7425-40de-944b-e07fc1f90ae7",
      "latitude": 52.520008,
      "longitude": 13.404954,
      "speed_kmh": 42.5,
      "heading": 90.0,
      "recorded_at": "2026-01-01T12:00:00Z",
      "received_at": "2026-01-01T12:00:02Z",
      "schema_version": "1.0"
    }
  ],
  "total": 1,
  "page": 1,
  "page_size": 50,
  "pages": 1
}
```

`total` is computed by a PostgreSQL `COUNT` using exactly the same entity and
time filters as the page query. The page query applies `ORDER BY recorded_at,
event_id` with `OFFSET`/`LIMIT`; it never loads the full history into Python.
Vehicle queries use `ix_gps_telemetry_vehicle_recorded_at` and shipment queries
the partial `ix_gps_telemetry_shipment_recorded_at` index.

A device rarely knows what its vehicle carries. The history of a shipment therefore also
contains positions that name no shipment, reported by the vehicle assigned to it from the
moment the shipment was in transit until the assignment ended. For these it uses the index
of the vehicle. Their `shipment_id` stays `null`.

### Errors

| Condition                                      | Status | Error code         |
| ---------------------------------------------- | ------ | ------------------ |
| Unknown vehicle or shipment                    | `404`  | `not_found`        |
| Invalid UUID, timestamp, range, page or sort   | `422`  | `validation_error` |
| Entity exists but has no telemetry             | `200`  | — (empty `items`)  |

## Run the application

To use FleetPulse rather than change it, start all of it with
[one command](docs/local.md). This is how to run the API from the source:

```powershell
uvicorn app.main:app --reload
```

Or with uv:

```powershell
uv run uvicorn app.main:app --reload
```

The API listens on <http://127.0.0.1:8000> by default.

| Endpoint            | Purpose                                                   |
| ------------------- | --------------------------------------------------------- |
| `GET /`             | Basic API information                                     |
| `GET /health/live`  | Liveness probe; never touches PostgreSQL                  |
| `GET /health/ready` | Readiness probe; returns 200 or 503 based on `SELECT 1`   |
| `GET /metrics`      | Prometheus metrics (operational data: private network only) |
| `GET /docs`         | Swagger UI (development only)                             |
| `GET /redoc`        | ReDoc (development only)                                  |

A `503 Service Unavailable` readiness response means the API process is alive
but cannot reach PostgreSQL. Database errors are not exposed in the response.

### Web application

```powershell
cd frontend
npm ci
npm run dev
```

It listens on <http://localhost:5173> and forwards `/api` to the API above. Configuration,
architecture, tests and deployment: [`docs/frontend.md`](docs/frontend.md).

## Test, lint and type-check

Unit tests do not require PostgreSQL, Kafka or Redis. The suite sets
`KAFKA_ENABLED=false` and `REDIS_ENABLED=false` (see `tests/conftest.py`), and
the default selection excludes the `integration`, `kafka`, `redis`,
`postgres_redis`, `kafka_redis` and `kafka_postgres_redis` markers:

```powershell
pytest
```

The GPS contract, GPS endpoint wiring, GPS publisher, producer lifecycle,
consumer processing, consumer transport, Redis live-location, live-location
read APIs, consumer→Redis handler, DLQ inspection/replay contracts, worker
lifecycle and simulator tests are unit tests and need no infrastructure:

```powershell
pytest tests/test_gps_schema.py tests/test_gps_ingestion_api.py tests/test_kafka_publisher.py tests/test_gps_consumer_service.py tests/test_durable_gps_handler.py tests/test_gps_live_location_handler.py tests/test_gps_worker_redis.py tests/test_kafka_consumer_infra.py tests/test_live_location.py tests/test_live_location_api.py tests/test_redis_infrastructure.py tests/test_lifespan_redis.py tests/test_simulator.py tests/test_gps_replay.py tests/test_dlq_unit.py
```

They cover valid and invalid events, coordinate and heading boundaries, naive
timestamps, GPS endpoint payload validation and OpenAPI wiring, producer
configuration (`acks=all`, idempotence, JSON payload, `vehicle_id` key, topic
creation), publish ordering and failure mapping, consumer JSON/schema
validation, deduplication (including not marking failures), bounded retries,
dead-letter envelopes, manual offset commits and commit ordering, PostgreSQL-
then-Redis handler ordering, durable outcome propagation and failure kinds,
graceful shutdown, applied/duplicate/stale Redis outcomes, Redis connection,
timeout and OOM failures becoming retryable errors, Redis failure leaving the
offset uncommitted, worker database/Redis initialization and disposal, Redis
key namespacing, hash serialisation, atomic updates, duplicate and out-of-order
handling, GEO lookups, staleness, Redis error translation, the Redis lifespan,
DLQ envelope backward compatibility, bounded payload storage, list-response
redaction, cursor validation, replay dry-run/confirmation/idempotency rules
and default-deny DLQ permissions, deterministic event generation, seed
reproducibility, route interpolation, unique event IDs, HTTP payloads, HTTP
publisher success/failure reporting and simulator shutdown. The live-location
unit tests use `fakeredis` (including Lua) and never need a server.

Integration tests require the Docker PostgreSQL service with migrations
applied, and are marked `integration`; they fail (not skip) if PostgreSQL is
unreachable. They cover REST CRUD, pagination and filtering, duplicate records,
shipment transitions, valid and invalid assignments, inactive resources,
concurrent assignment attempts, assignment history, double-ending, GPS
ingestion business rules, transaction rollback, durable telemetry mapping
(including `speed_kmph` → `speed_kmh` and `schema_version`), PostgreSQL-native
duplicate suppression, commit-before-return and retryable persistence failures.
The migration suite also upgrades, downgrades and re-upgrades each recent
revision (including the DLQ registry) on a temporary database, verifies that
pre-existing rows survive, and provisions a fresh database to `head`:

```powershell
docker compose up -d postgres
alembic upgrade head
pytest -m integration
```

The durable DLQ registry, inspection service and replay worker are also marked
`integration`. They use real PostgreSQL rows, leases and `FOR UPDATE SKIP
LOCKED`, with Kafka faked, and cover pending-before-publish ordering, registry
outage degradation, duplicate event ids from distinct messages, payload
bounding and purge, cursor filtering, dry-run and confirmation, idempotency,
replay publication and verification, transient/permanent failures, lease
fencing and crash takeover, cancellation races, graceful shutdown, audit rows
and the default-deny API role matrix:

```powershell
pytest -m integration tests/integration/test_dlq_registry_replay.py
```

Kafka broker tests are marked `kafka` (excluded from the default suite). They
need the Kafka broker; consumer tests do not touch PostgreSQL. They cover GPS
publication semantics against PostgreSQL, real-broker round trips (JSON payload,
`vehicle_id` key, explicit topic creation), the producer→consumer path, key and
content preservation, offset advancement, duplicate handling, malformed-message
quarantine and the no-commit path when DLQ publication fails. They use unique
per-test topics and consumer groups and clean them up:

```powershell
docker compose up -d postgres kafka
alembic upgrade head
pytest -m kafka
```

Redis integration tests are marked `redis` (also excluded from the default
suite). They need the Compose Redis service and cover connection/ping,
write/read, GEO radius lookup, atomic updates, duplicate and out-of-order
events, concurrent delivery convergence, repeated updates that must leave the
hash and GEO index consistent, rank pagination, stale filtering, empty results
and read-API smoke tests against real Redis. Every test uses an isolated key
namespace and deletes its keys:

```powershell
docker compose up -d redis
pytest -m redis
```

End-to-end consumer→Redis tests are marked `kafka_redis` and need Kafka, a
migrated PostgreSQL database and Redis. They publish through the existing
producer, run the real worker components, verify the PostgreSQL row, Redis hash
and GEO index, cover newer/older/duplicate delivery, and prove that a Redis
outage after the durable commit leaves the Kafka offset uncommitted until the
event is safely dead-lettered. Each test uses an isolated topic, DLQ, consumer
group and key namespace:

```powershell
docker compose up -d kafka postgres redis
alembic upgrade head
pytest -m kafka_redis
```

Replay worker tests run the real worker against PostgreSQL and Redis and are
marked `postgres_redis` (the repository-level keyset tests are marked
`integration`). They cover multi-batch replay, equal timestamps, `--max-events`
edge cases, vehicle/shipment/time-window filters, idempotent reruns, older
telemetry never overwriting newer Redis state, live ingestion during replay,
Redis and PostgreSQL outages (including unreachable services without leaking
URLs), cancellation and resource release, and events Redis cannot store:

```powershell
docker compose up -d postgres redis
alembic upgrade head
pytest -m "postgres_redis or integration" tests/integration/test_gps_replay.py tests/integration/test_gps_telemetry_replay.py
```

Critical cross-component durability tests are marked `kafka_postgres_redis`.
They prove that PostgreSQL commits before the offset, that PostgreSQL failures
keep the offset uncommitted during retries and only advance it after DLQ
acknowledgement, that redelivery does not duplicate the row but does repair a
missing Redis projection, and that multiple events preserve partition ordering
in both stores. The suite also contains the API → Kafka → worker → PostgreSQL +
Redis smoke test, which posts through the real endpoint and asserts that the
same `event_id` exists in both stores:

```powershell
docker compose up -d kafka postgres redis
alembic upgrade head
pytest -m kafka_postgres_redis
```

### Test inventory (operational intelligence phase)

Last full run (DLQ lineage, retention and tracing phase): 738 unit tests
(default selection) plus, against the Compose services, 300 `integration`,
82 `postgres_redis`, 12 `redis`, 19 `kafka`, 3 `kafka_redis` and 8
`kafka_postgres_redis` tests (1162 in total, about 45 minutes with
`pytest -m ""`, which selects every marker). Every marker suite can also be run
with its own command above; CI (`.github/workflows/ci.yml`) runs the whole set. Integration tests for the evaluation
worker, consumer-group isolation and correlation headers use unique topics and
groups and delete them afterwards; geofence and alert tests clean up their rows.

For safe migration verification, use a dedicated test database rather than one
containing data you need to keep:

```powershell
docker compose exec -T postgres psql -U fleetpulse -d postgres `
  -c "CREATE DATABASE fleetpulse_test;"

$env:DATABASE_URL = "postgresql+asyncpg://fleetpulse:fleetpulse@localhost:55432/fleetpulse_test"
alembic upgrade head
pytest -m integration
alembic downgrade -1
alembic upgrade head
```

Adjust the port and credentials to match your `.env`. Downgrade is destructive;
only run it against an isolated test database.

Linting, formatting and typing:

```powershell
ruff check .
ruff format --check .
mypy app simulator tests
```

Apply formatting automatically:

```powershell
ruff format .
ruff check --fix .
```

## Troubleshooting

**Prometheus shows a worker as down**

The container reaches your host through `host.docker.internal`, so the worker
must listen on a non-loopback address and on the port in `ops/prometheus/prometheus.yml`:
set `WORKER_METRICS_HOST=0.0.0.0` and start it with `--metrics-port` (9101 gps,
9102 evaluation, 9103 alert monitor, 9104 replay, 9105 DLQ replay, 9106
retention; the API is scraped on 8000).
A busy port makes the worker exit with code 1 and a log line naming the cause.
If `ALLOWED_HOSTS` is not `*`, add `host.docker.internal` to it, otherwise the
API refuses the local Prometheus scrape with `400 Invalid host header`. (On
Kubernetes the Helm chart handles this; see `deploy/README.md`, "Prometheus
scraping".)

**Requests occasionally take about 2 seconds on Windows**

On Windows, `localhost` resolves to `::1` first. Docker Desktop's published
PostgreSQL port refuses the IPv6 attempt only after about 2 seconds, and then
the client falls back to IPv4. Every *new* database connection pays that
delay.

This is easy to miss, because pooled connections are reused. Under
concurrency above `DB_POOL_SIZE`, though, overflow connections are opened and
closed continuously. In the Milestone 4 load test this produced a p99 of
about 2.1 s.

Use `127.0.0.1` instead of `localhost` in `DATABASE_URL` for local
development. Linux hosts and Kubernetes are not affected.

**The alert monitor created hundreds of alerts**

The monitor now refuses to start without an explicit scope, ignores vehicles silent
longer than `ALERT_INACTIVITY_MAX_AGE_SECONDS` (default 24 h) and raises nothing
during its startup grace period. Preview with `--fleet --once --dry-run`. Alerts
created by an earlier unscoped run can be resolved through the API.

**`alert_monitor` exits with code 2**

The configuration is unsafe or inconsistent; the log line names the problem (no
scope, interval not shorter than the threshold, ceiling not above the threshold, ...).

**A geofence does not raise alerts**

Check that the evaluation worker is running in its own group
(`KAFKA_EVALUATION_CONSUMER_GROUP_ID`), that the geofence is active, and allow
`EVALUATION_CACHE_TTL_SECONDS` for a new geofence to be picked up. With a dwell
time the vehicle must stay on the other side of the boundary for that long, and
`GET /api/v1/geofences/{id}/vehicles` shows each vehicle's confirmed and pending
state.

**Docker daemon is not running**

Start Docker Desktop and wait until `docker info` succeeds before running
`docker compose up`.

**Port 5432 is already in use**

A local PostgreSQL installation or another container may own the port. Pick a
free host port and update **both** values in `.env`, then recreate the container:

```dotenv
POSTGRES_PORT=55432
DATABASE_URL=postgresql+asyncpg://fleetpulse:fleetpulse@localhost:55432/fleetpulse
```

```powershell
docker compose up -d postgres
```

**Readiness returns 503**

```powershell
docker compose ps
docker compose logs postgres
```

Confirm the container is `healthy`, the port in `DATABASE_URL` matches
`POSTGRES_PORT`, and the credentials match the `POSTGRES_*` variables. Restart
the API after changing `.env`.

**`password authentication failed`**

The database volume may have been initialized with an older password. For local
development only, reset it with `docker compose down -v` followed by
`docker compose up -d postgres` (this deletes local data).

**Alembic cannot connect**

Run `alembic current` from the repository root so `.env` is found, and verify
`DATABASE_URL` uses the `postgresql+asyncpg://` scheme.

**GPS ingestion returns 503 (`service_unavailable`)**

The event passed validation but could not be delivered to Kafka (or
`KAFKA_ENABLED=false`). Check the broker:

```powershell
docker compose ps kafka
docker compose logs kafka
```

Confirm the container is `healthy` and `KAFKA_BOOTSTRAP_SERVERS` matches the
host port in `KAFKA_PORT`. The producer is created during startup, so restart
the API after changing `.env`. If startup fails with "Kafka is required but the
GPS producer failed to start", the broker was unreachable when the API booted.

**The GPS worker exits immediately or logs fetch failures**

The worker requires PostgreSQL, Kafka **and** Redis even when the API runs with
`KAFKA_ENABLED=false`/`REDIS_ENABLED=false`. Start all three services, apply
migrations and verify connectivity:

```powershell
docker compose ps postgres kafka redis
alembic upgrade head
python -m app.workers.gps_worker --log-level DEBUG
```

Confirm `DATABASE_URL`, `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_CONSUMER_GROUP_ID`,
`KAFKA_GPS_TOPIC` and `REDIS_URL` match the running services. If startup fails
with "PostgreSQL is unavailable" or "Redis is unavailable", the worker exits
with code `1` before fetching.
If the worker reports that a message could not be dead-lettered, check
`KAFKA_GPS_DLQ_TOPIC`; the original offset is intentionally left uncommitted
until the DLQ acknowledges it. If
`fleetpulse_dlq_registry_degraded_total{stage="pending"}` increases, the
envelope was still published but PostgreSQL was unavailable for the registry:
inspect the DLQ topic directly and reconcile the record once the database is
back.

**The API fails at startup with "Redis is required"**

`REDIS_ENABLED=true` (the default) pings Redis during the FastAPI lifespan.
Check the service and URL:

```powershell
docker compose ps redis
docker compose logs redis
```

Confirm the container is `healthy` and `REDIS_URL` matches `REDIS_PORT`. Unit
tests set `REDIS_ENABLED=false`; do not disable Redis to work around a real
connectivity problem in development. Redis errors never include the URL or
credentials.

## Notes

- `.env` is ignored by Git; `.env.example` is committed as a template.
- Do not commit credentials or other secrets. Supply them through environment
  variables only.
- The database engine and Redis client are each created once per application
  process and disposed during FastAPI shutdown. The standalone GPS worker owns
  a separate SQLAlchemy engine and Redis client and disposes both on shutdown.
- Authentication, replay/backfill, retention, partitioning, geofencing, alerts,
  ETA and Kubernetes remain out of scope. Milestones 5A–5C.2 provide the GPS
  event contract, simulator, HTTP ingestion, Kafka producer and consumer
  worker. Milestone 7.1 adds the durable `gps_telemetry` model and Milestone 7.2
  persists each handled event there before projecting it into Redis. Milestone
  7.3 exposes PostgreSQL-only vehicle and shipment history endpoints with
  inclusive time filters and stable pagination. Processing is at-least-once
  with idempotent PostgreSQL writes and retryable Redis updates, not
  exactly-once. The API still returns `persisted: false` because persistence
  happens asynchronously in the worker.
- Milestone 6.1 adds the Redis client, live-location repository and service;
  Milestone 6.2 connects the Kafka consumer to that service; Milestone 6.3
  exposes single, paginated and nearby read endpoints. Redis holds a
  rebuildable projection and is not the source of truth. List pagination is
  live, not a snapshot, and `is_stale` filtering scans the GEO index.
- API tests create uniquely named records and do not truncate existing data;
  use a dedicated test database when running destructive migration checks.
