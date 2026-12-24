"""Integration tests for data-lifecycle retention against real PostgreSQL.

Every test runs in a *temporary* database migrated to ``head`` (the configured
development database is never touched): retention deletes data by design, so
it must never run against shared rows.

Timestamps are seeded relative to the database clock (``now() - interval``)
because the runner freezes every cutoff from the database clock too.
"""

from __future__ import annotations

import asyncio
import os
from collections.abc import AsyncIterator, Iterator
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import asyncpg
import httpx2 as httpx
import pytest
import pytest_asyncio
from alembic import command
from alembic.config import Config
from pydantic import SecretStr
from sqlalchemy import func, select, text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.core.config import Settings, get_settings
from app.core.exceptions import ConflictError
from app.infrastructure.database import create_engine, create_session_factory, get_db_session
from app.main import create_app
from app.models import GpsTelemetry, RetentionRun, RetentionRunPolicy
from app.models.enums import (
    ReplayJobKind,
    RetentionPolicyName,
    RetentionPolicyStatus,
    RetentionRunStatus,
)
from app.models.user import AuditEvent, User, UserRole
from app.repositories.retention import (
    TELEMETRY_RETENTION_LOCK,
    RetentionLeaseLostError,
    RetentionRepository,
)
from app.schemas.replay_job import ReplayJobCreate
from app.schemas.retention import RetentionRunCreate, RetentionRunRead
from app.security.passwords import hash_password
from app.security.permissions import Role
from app.services import retention_policies
from app.services.replay_jobs import ReplayJobService
from app.services.retention import RetentionService
from app.services.retention_runner import RetentionRunner

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

PROJECT_ROOT = Path(__file__).resolve().parents[2]
PASSWORD = "correct-horse-battery-staple"
JWT_SECRET = "integration-test-signing-secret-with-32-chars"
GPS = RetentionPolicyName.GPS_TELEMETRY
ALERTS = RetentionPolicyName.ALERTS
AUDIT = RetentionPolicyName.AUDIT_EVENTS
DLQ = RetentionPolicyName.DLQ_MESSAGES
JOBS = RetentionPolicyName.REPLAY_JOBS
RUNS = RetentionPolicyName.RETENTION_RUNS

TABLES = (
    "notification_deliveries",
    "notifications",
    "gps_telemetry_archive",
    "gps_telemetry",
    "alert_transitions",
    "alerts",
    "audit_events",
    "dlq_replays",
    "dlq_messages",
    "replay_jobs",
    "retention_run_policies",
    "retention_runs",
    "refresh_tokens",
    "user_roles",
    "users",
    "vehicles",
)


# ----------------------------------------------------------------------
# Temporary database
# ----------------------------------------------------------------------
def _dsn(url: Any) -> str:
    return str(url.set(drivername="postgresql").render_as_string(hide_password=False))


@pytest.fixture(scope="module")
def retention_database_url() -> Iterator[str]:
    configured = make_url(get_settings().database_url.get_secret_value())
    maintenance = _dsn(configured.set(database="postgres"))
    name = f"fleetpulse_retention_{uuid4().hex[:12]}"
    temporary = configured.set(database=name).render_as_string(hide_password=False)

    async def _create() -> None:
        connection = await asyncpg.connect(maintenance)
        try:
            await connection.execute(f'CREATE DATABASE "{name}"')
        finally:
            await connection.close()

    async def _drop() -> None:
        connection = await asyncpg.connect(maintenance)
        try:
            await connection.execute(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')
        finally:
            await connection.close()

    previous = os.environ.get("DATABASE_URL")
    asyncio.run(_create())
    os.environ["DATABASE_URL"] = temporary
    get_settings.cache_clear()
    try:
        config = Config(str(PROJECT_ROOT / "alembic.ini"))
        config.set_main_option("script_location", str(PROJECT_ROOT / "alembic"))
        command.upgrade(config, "head")
    except BaseException:
        asyncio.run(_drop())
        raise
    finally:
        if previous is None:
            os.environ.pop("DATABASE_URL", None)
        else:
            os.environ["DATABASE_URL"] = previous
        get_settings.cache_clear()
    try:
        yield temporary
    finally:
        asyncio.run(_drop())


def _settings(database_url: str, **overrides: Any) -> Settings:
    values: dict[str, Any] = {
        "database_url": SecretStr(database_url),
        "retention_enabled": True,
        "retention_batch_size": 100,
        "retention_batch_pause_seconds": 0.0,
        "retention_max_batches_per_policy": 10_000,
        "retention_lease_seconds": 60,
        "retention_gps_telemetry_days": 30,
        "retention_gps_telemetry_keep_latest_per_vehicle": True,
        "retention_gps_telemetry_action": "delete",
        "retention_alerts_days": 30,
        "retention_audit_events_days": 60,
        "retention_dlq_messages_days": 30,
        "retention_job_history_days": 10,
        "dlq_payload_retention_days": 7,
        "kafka_enabled": False,
        "tracing_enabled": False,
    }
    values.update(overrides)
    return get_settings().model_copy(update=values)


@dataclass
class Db:
    url: str
    factory: async_sessionmaker[AsyncSession]

    def settings(self, **overrides: Any) -> Settings:
        return _settings(self.url, **overrides)

    async def sql(self, statement: str, **params: Any) -> None:
        async with self.factory() as session:
            await session.execute(text(statement), params)
            await session.commit()

    async def scalar(self, statement: str, **params: Any) -> Any:
        async with self.factory() as session:
            return await session.scalar(text(statement), params)

    async def count(self, table: str, where: str = "true", **params: Any) -> int:
        return int(await self.scalar(f"SELECT count(*) FROM {table} WHERE {where}", **params))


@pytest_asyncio.fixture
async def db(retention_database_url: str) -> AsyncIterator[Db]:
    engine = create_engine(_settings(retention_database_url))
    factory = create_session_factory(engine)
    harness = Db(url=retention_database_url, factory=factory)
    try:
        await harness.sql(f"TRUNCATE {', '.join(TABLES)} CASCADE")
        yield harness
    finally:
        await engine.dispose()


# ----------------------------------------------------------------------
# Seeding (timestamps relative to the database clock)
# ----------------------------------------------------------------------
async def _vehicle(db: Db) -> UUID:
    vehicle_id = uuid4()
    await db.sql(
        "INSERT INTO vehicles (id, registration_number, vehicle_type, status) "
        "VALUES (:id, :reg, 'van', 'active')",
        id=vehicle_id,
        reg=f"RET-{vehicle_id.hex[:10]}",
    )
    return vehicle_id


async def _telemetry(
    db: Db,
    vehicle_id: UUID,
    *,
    recorded_age: str,
    received_age: str | None = None,
    event_id: UUID | None = None,
) -> UUID:
    event_id = event_id or uuid4()
    await db.sql(
        "INSERT INTO gps_telemetry (event_id, vehicle_id, latitude, longitude, speed_kmh, "
        "recorded_at, received_at) VALUES (:id, :vehicle, 52.5, 13.4, 10, "
        "now() - CAST(:recorded AS text)::interval, now() - CAST(:received AS text)::interval)",
        id=event_id,
        vehicle=vehicle_id,
        recorded=recorded_age,
        received=received_age or recorded_age,
    )
    return event_id


async def _bulk_telemetry(db: Db, vehicle_id: UUID, count: int, *, oldest_days: int) -> None:
    """``count`` rows spread one minute apart, all older than ``oldest_days - 1``."""
    await db.sql(
        "INSERT INTO gps_telemetry (event_id, vehicle_id, latitude, longitude, speed_kmh, "
        "recorded_at, received_at) "
        "SELECT gen_random_uuid(), :vehicle, 52.5, 13.4, 10, "
        "now() - make_interval(days => :days) + make_interval(mins => n), "
        "now() - make_interval(days => :days) + make_interval(mins => n) "
        "FROM generate_series(1, :count) AS n",
        vehicle=vehicle_id,
        days=oldest_days,
        count=count,
    )


async def _alert(db: Db, vehicle_id: UUID, *, status: str, age: str, transitions: int = 0) -> UUID:
    alert_id = uuid4()
    resolved = status == "resolved"
    await db.sql(
        "INSERT INTO alerts (id, type, severity, status, vehicle_id, dedupe_key, title, message, "
        "details, occurred_at, created_at, updated_at, acknowledged_at, resolved_at) VALUES (:id, "
        "'VEHICLE_INACTIVE', 'warning', :status, :vehicle, :dedupe, 't', 'm', '{}'::jsonb, "
        "now() - CAST(:age AS text)::interval, now() - CAST(:age AS text)::interval, "
        "now() - CAST(:age AS text)::interval, "
        "CASE WHEN :acknowledged THEN now() - CAST(:age AS text)::interval END, "
        "CASE WHEN :resolved THEN now() - CAST(:age AS text)::interval END)",
        id=alert_id,
        status=status,
        vehicle=vehicle_id,
        dedupe=f"ret-{alert_id.hex}",
        age=age,
        resolved=resolved,
        acknowledged=status in ("acknowledged", "resolved"),
    )
    for _ in range(transitions):
        await db.sql(
            "INSERT INTO alert_transitions (id, alert_id, from_status, to_status, actor, "
            "created_at) VALUES (:id, :alert, 'open', 'resolved', 'test', "
            "now() - CAST(:age AS text)::interval)",
            id=uuid4(),
            alert=alert_id,
            age=age,
        )
    return alert_id


async def _audit(db: Db, *, age: str, count: int = 1) -> None:
    await db.sql(
        "INSERT INTO audit_events (id, occurred_at, action, resource_type, outcome, details) "
        "SELECT gen_random_uuid(), now() - CAST(:age AS text)::interval, 'test.seed', 'test', "
        "'success', '{}'::jsonb FROM generate_series(1, :count)",
        age=age,
        count=count,
    )


async def _dlq_message(
    db: Db, *, status: str, age: str, event_id: UUID | None = None, offset: int | None = None
) -> UUID:
    message_id = uuid4()
    await db.sql(
        "INSERT INTO dlq_messages (id, consumer, consumer_group, original_topic, "
        "original_partition, original_offset, failure_category, error_type, error_message, "
        "payload_size, status, replay_count, event_id, quarantined_at, last_failure_at, "
        "registered_at, updated_at) VALUES (:id, 'gps', 'retention-group', 'gps.events', 0, "
        ":offset, 'handler', 'handler_error', 'seeded', 0, :status, 0, :event, "
        "now() - CAST(:age AS text)::interval, now() - CAST(:age AS text)::interval, "
        "now() - CAST(:age AS text)::interval, now() - CAST(:age AS text)::interval)",
        id=message_id,
        offset=offset if offset is not None else uuid4().int % 1_000_000_000,
        status=status,
        event=event_id,
        age=age,
    )
    return message_id


async def _dlq_replay(db: Db, message_id: UUID, *, status: str, age: str) -> UUID:
    replay_id = uuid4()
    lease = status == "publishing"
    await db.sql(
        "INSERT INTO dlq_replays (id, message_id, idempotency_key, status, target_topic, "
        "attempts, max_attempts, cancel_requested, locked_by, lease_expires_at, created_at, "
        "updated_at, finished_at) VALUES (:id, :message, :key, :status, 'gps.events', 1, 5, "
        "false, CASE WHEN :lease THEN 'w' END, CASE WHEN :lease THEN now() END, "
        "now() - CAST(:age AS text)::interval, now() - CAST(:age AS text)::interval, "
        "CASE WHEN :finished "
        "THEN now() - CAST(:age AS text)::interval END)",
        id=replay_id,
        message=message_id,
        key=f"key-{replay_id.hex}",
        status=status,
        finished=status in ("completed", "failed", "cancelled"),
        lease=lease,
        age=age,
    )
    return replay_id


async def _replay_job(
    db: Db, *, status: str, age: str, window_start_age: str | None = None
) -> UUID:
    job_id = uuid4()
    running = status == "running"
    await db.sql(
        "INSERT INTO replay_jobs (id, kind, status, scope_key, window_start, batch_size, "
        "batches_done, events_scanned, events_applied, events_unchanged, events_stale, "
        "events_rejected, attempts, cancel_requested, locked_by, lease_expires_at, created_at, "
        "updated_at, finished_at) VALUES (:id, 'incremental', :status, :scope, "
        "CASE WHEN CAST(:window AS text) IS NOT NULL "
        "THEN now() - CAST(:window AS text)::interval END, 100, 0, 0, 0, 0, 0, 0, 0, false, "
        "CASE WHEN :running THEN 'w' END, CASE WHEN :running THEN now() END, "
        "now() - CAST(:age AS text)::interval, now() - CAST(:age AS text)::interval, "
        "CASE WHEN :finished "
        "THEN now() - CAST(:age AS text)::interval END)",
        id=job_id,
        status=status,
        scope=f"scope-{job_id.hex}",
        finished=status in ("completed", "failed", "cancelled"),
        window=window_start_age,
        running=running,
        age=age,
    )
    return job_id


# ----------------------------------------------------------------------
# Running
# ----------------------------------------------------------------------
def _runner(
    db: Db,
    settings: Settings,
    *,
    worker: str = "worker-a",
    should_stop: Any = None,
    sleep: Any = None,
) -> RetentionRunner:
    return RetentionRunner(
        session_factory=db.factory,
        settings=settings,
        worker_id=worker,
        should_stop=should_stop or (lambda: False),
        sleep=sleep or (lambda _seconds: None),
    )


async def _request(
    db: Db,
    settings: Settings,
    *,
    dry_run: bool = False,
    policies: list[RetentionPolicyName] | None = None,
) -> UUID:
    async with db.factory() as session:
        run = await RetentionService(session, settings=settings).request_run(
            RetentionRunCreate(dry_run=dry_run, confirm=not dry_run, policies=policies)
        )
    return run.id


async def _read(db: Db, run_id: UUID) -> RetentionRunRead:
    async with db.factory() as session:
        return await RetentionService(session, settings=db.settings()).get_run(run_id)


async def _drain(runner: RetentionRunner) -> int:
    handled = 0
    while await runner.run_next():
        handled += 1
    return handled


def _policy(run: RetentionRunRead, policy: RetentionPolicyName) -> Any:
    return next(row for row in run.policies if row.policy is policy)


# ----------------------------------------------------------------------
# Boundaries, protections and time zones
# ----------------------------------------------------------------------
async def test_telemetry_boundaries_and_latest_row_protection(db: Db) -> None:
    settings = db.settings()
    vehicle = await _vehicle(db)
    lonely = await _vehicle(db)
    just_old = await _telemetry(db, vehicle, recorded_age="30 days 5 minutes")
    very_old = await _telemetry(db, vehicle, recorded_age="400 days")
    just_young = await _telemetry(db, vehicle, recorded_age="29 days 23 hours 55 minutes")
    # An old device clock but received recently: kept until it has been stored
    # for the whole period.
    late = await _telemetry(db, vehicle, recorded_age="90 days", received_age="1 day")
    # The only (and therefore newest) row of a vehicle survives any age.
    lonely_latest = await _telemetry(db, lonely, recorded_age="200 days")

    run_id = await _request(db, settings, policies=[GPS])
    assert await _drain(_runner(db, settings)) == 1

    remaining = set(await db.scalar("SELECT array_agg(event_id) FROM gps_telemetry"))
    assert just_old not in remaining
    assert very_old not in remaining
    assert {just_young, late, lonely_latest} <= remaining

    run = await _read(db, run_id)
    assert run.status is RetentionRunStatus.SUCCEEDED
    gps = _policy(run, GPS)
    assert gps.status is RetentionPolicyStatus.COMPLETED
    # Scanned = candidates by recorded_at: just_old, very_old, late, lonely_latest.
    assert (gps.scanned, gps.deleted, gps.protected) == (4, 2, 2)
    cutoff_age = await db.scalar("SELECT now() - CAST(:cutoff AS timestamptz)", cutoff=gps.cutoff)
    assert abs(cutoff_age.total_seconds() - 30 * 86400) < 600


async def test_future_dated_legacy_row_does_not_make_the_latest_valid_row_deletable(
    db: Db,
) -> None:
    """Keep-latest compares valid rows only (event-time integrity)."""
    settings = db.settings()
    vehicle = await _vehicle(db)
    older = await _telemetry(db, vehicle, recorded_age="70 days")
    latest_valid = await _telemetry(db, vehicle, recorded_age="60 days")
    # Legacy row: recorded 50 min after it was received (inside the 1 h
    # database ceiling, beyond the 300 s skew) and "newer" than every valid row.
    poisoned = await _telemetry(
        db, vehicle, recorded_age="40 days 10 minutes", received_age="40 days 1 hour"
    )

    await _request(db, settings, policies=[GPS])
    assert await _drain(_runner(db, settings)) == 1

    remaining = set(await db.scalar("SELECT array_agg(event_id) FROM gps_telemetry"))
    assert older not in remaining  # a newer valid row exists
    assert latest_valid in remaining  # the poisoned row does not count as newer
    assert poisoned in remaining  # left for remediation, never silently deleted


async def test_cutoff_is_absolute_whatever_the_offset_or_session_time_zone(db: Db) -> None:
    settings = db.settings()
    vehicle = await _vehicle(db)
    database_now: datetime = await db.scalar("SELECT now()")
    # Written with extreme offsets: +14:00 makes the older row *look* later on
    # a wall clock, -12:00 makes the younger one look earlier. Only instants
    # may matter.
    older = (database_now - timedelta(days=30, minutes=30)).astimezone(
        timezone(timedelta(hours=14))
    )
    younger = (database_now - timedelta(days=29, hours=23, minutes=30)).astimezone(
        timezone(timedelta(hours=-12))
    )
    older_id = uuid4()
    younger_id = uuid4()
    async with db.factory() as session:
        for event_id, moment in ((older_id, older), (younger_id, younger)):
            session.add(
                GpsTelemetry(
                    event_id=event_id,
                    vehicle_id=vehicle,
                    latitude=1.0,
                    longitude=1.0,
                    speed_kmh=1.0,
                    recorded_at=moment,
                    received_at=moment,
                )
            )
        await session.commit()
    # A newest row, so keep-latest protects neither of them.
    await _telemetry(db, vehicle, recorded_age="1 hour")
    run_id = await _request(db, settings, policies=[GPS])

    # The worker's sessions run in far-off time zones; the cutoff is frozen
    # from now() and compared as an instant, so nothing changes.
    for zone in ("Pacific/Kiritimati", "America/Los_Angeles"):
        engine = create_async_engine(db.url, connect_args={"server_settings": {"TimeZone": zone}})
        try:
            factory = create_session_factory(engine)
            zoned = Db(url=db.url, factory=factory)
            assert await zoned.scalar("SHOW TIME ZONE") == zone
            await _drain(_runner(zoned, settings))
        finally:
            await engine.dispose()

    assert await db.count("gps_telemetry", "event_id = :id", id=older_id) == 0
    assert await db.count("gps_telemetry", "event_id = :id", id=younger_id) == 1
    assert (await _read(db, run_id)).status is RetentionRunStatus.SUCCEEDED


async def test_notifications_policy_keeps_recent_ones_and_queued_email(db: Db) -> None:
    settings = db.settings(retention_notifications_days=30)
    user = uuid4()
    await db.sql(
        "INSERT INTO users (id, email, password_hash) VALUES (:id, :email, 'x')",
        id=user,
        email=f"{user}@example.test",
    )

    async def notification(age: str, delivery: str | None = None) -> UUID:
        identifier = uuid4()
        await db.sql(
            "INSERT INTO notifications (id, user_id, event_id, event_type, category, severity, "
            "title, body, occurred_at, created_at) VALUES (:id, :user, :event, 'x', 'shipment', "
            "'info', 't', 'b', now(), now() - CAST(CAST(:age AS text) AS interval))",
            id=identifier,
            user=user,
            event=uuid4(),
            age=age,
        )
        if delivery is not None:
            await db.sql(
                "INSERT INTO notification_deliveries (id, notification_id, channel, status, "
                "accepted_at) VALUES (:id, :notification, 'email', CAST(:status AS varchar), "
                "CASE WHEN CAST(:status AS varchar) = 'accepted' THEN now() END)",
                id=uuid4(),
                notification=identifier,
                status=delivery,
            )
        return identifier

    old, sent = await notification("31 days"), await notification("31 days", "accepted")
    queued, young = await notification("31 days", "pending"), await notification("29 days")
    run_id = await _request(db, settings, policies=[RetentionPolicyName.NOTIFICATIONS])
    await _drain(_runner(db, settings))
    row = _policy(await _read(db, run_id), RetentionPolicyName.NOTIFICATIONS)
    assert (row.deleted, row.cascaded) == (2, 1)
    left = set(await db.scalar("SELECT array_agg(id) FROM notifications"))
    assert left == {queued, young} and not left & {old, sent}


async def test_alerts_audit_dlq_jobs_and_run_history_policies(db: Db) -> None:
    settings = db.settings()
    vehicle = await _vehicle(db)
    old_resolved = await _alert(db, vehicle, status="resolved", age="40 days", transitions=2)
    young_resolved = await _alert(db, vehicle, status="resolved", age="5 days", transitions=1)
    # One unresolved inactivity alert per vehicle is allowed (unique index).
    old_open = await _alert(db, await _vehicle(db), status="open", age="400 days")
    old_ack = await _alert(db, await _vehicle(db), status="acknowledged", age="400 days")
    await _audit(db, age="61 days", count=3)
    await _audit(db, age="59 days", count=2)

    replayed = await _dlq_message(db, status="replayed", age="40 days")
    await _dlq_replay(db, replayed, status="completed", age="40 days")
    discarded = await _dlq_message(db, status="discarded", age="40 days")
    unresolved = await _dlq_message(db, status="registered", age="400 days")
    failed_replay = await _dlq_message(db, status="replay_failed", age="400 days")
    young_replayed = await _dlq_message(db, status="replayed", age="3 days")

    old_job = await _replay_job(db, status="completed", age="20 days")
    young_job = await _replay_job(db, status="failed", age="2 days")

    old_run_id = await _request(db, settings, dry_run=True, policies=[AUDIT])
    await _drain(_runner(db, settings))
    await db.sql(
        "UPDATE retention_runs SET created_at = now() - interval '20 days', "
        "finished_at = now() - interval '20 days' WHERE id = :id",
        id=old_run_id,
    )

    run_id = await _request(db, settings, policies=[ALERTS, AUDIT, DLQ, JOBS, RUNS])
    await _drain(_runner(db, settings))
    run = await _read(db, run_id)
    assert run.status is RetentionRunStatus.SUCCEEDED, run

    alerts = await db.scalar("SELECT array_agg(id) FROM alerts")
    assert old_resolved not in alerts
    assert {young_resolved, old_open, old_ack} <= set(alerts)
    assert await db.count("alert_transitions", "alert_id = :id", id=old_resolved) == 0
    assert await db.count("alert_transitions", "alert_id = :id", id=young_resolved) == 1
    alert_row = _policy(run, ALERTS)
    assert (alert_row.deleted, alert_row.cascaded) == (1, 2)

    # 3 old seeded events go; 2 young seeded events and every event written by
    # the runs themselves (fresh) stay.
    assert await db.count("audit_events", "action = 'test.seed'") == 2
    assert _policy(run, AUDIT).deleted == 3

    dlq_ids = set(await db.scalar("SELECT array_agg(id) FROM dlq_messages"))
    assert replayed not in dlq_ids and discarded not in dlq_ids
    assert {unresolved, failed_replay, young_replayed} <= dlq_ids
    dlq_row = _policy(run, DLQ)
    assert (dlq_row.deleted, dlq_row.cascaded) == (2, 1)

    jobs = set(await db.scalar("SELECT array_agg(id) FROM replay_jobs"))
    assert old_job not in jobs and young_job in jobs

    assert await db.count("retention_runs", "id = :id", id=old_run_id) == 0
    assert await db.count("retention_run_policies", "run_id = :id", id=old_run_id) == 0
    assert await db.count("retention_runs", "id = :id", id=run_id) == 1


# ----------------------------------------------------------------------
# Dry run, batching, truncation and archive
# ----------------------------------------------------------------------
async def test_dry_run_counts_without_deleting_and_preview_matches(db: Db) -> None:
    settings = db.settings(retention_batch_size=50)
    vehicle = await _vehicle(db)
    await _bulk_telemetry(db, vehicle, 240, oldest_days=60)
    await _telemetry(db, vehicle, recorded_age="1 hour")
    before = await db.count("gps_telemetry")

    async with db.factory() as session:
        preview = await RetentionService(session, settings=settings).preview([GPS])
    assert preview.items[0].eligible == 240
    assert preview.items[0].capped is False

    run_id = await _request(db, settings, dry_run=True, policies=[GPS])
    await _drain(_runner(db, settings))
    run = await _read(db, run_id)
    gps = _policy(run, GPS)
    assert run.status is RetentionRunStatus.SUCCEEDED
    assert (gps.scanned, gps.eligible, gps.deleted) == (240, 240, 0)
    assert gps.batches == 5
    assert await db.count("gps_telemetry") == before


async def test_large_dataset_is_deleted_in_bounded_batches(db: Db) -> None:
    settings = db.settings(retention_batch_size=500)
    vehicles = [await _vehicle(db) for _ in range(4)]
    for vehicle in vehicles:
        await _bulk_telemetry(db, vehicle, 2_500, oldest_days=50)
        await _telemetry(db, vehicle, recorded_age="10 minutes")
    observed_batches: list[int] = []
    original = retention_policies.GpsTelemetryPolicy.delete_eligible

    async def spy(self: Any, session: AsyncSession, ctx: Any, ids: Any) -> Any:
        observed_batches.append(len(ids))
        return await original(self, session, ctx, ids)

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(retention_policies.GpsTelemetryPolicy, "delete_eligible", spy)
        run_id = await _request(db, settings, policies=[GPS])
        await _drain(_runner(db, settings))

    gps = _policy(await _read(db, run_id), GPS)
    assert gps.status is RetentionPolicyStatus.COMPLETED
    assert (gps.scanned, gps.deleted, gps.protected) == (10_000, 10_000, 0)
    assert gps.batches == 20
    assert max(observed_batches) <= 500
    assert await db.count("gps_telemetry") == 4


async def test_batch_limit_truncates_and_the_next_run_continues(db: Db) -> None:
    settings = db.settings(retention_batch_size=100, retention_max_batches_per_policy=3)
    vehicle = await _vehicle(db)
    await _bulk_telemetry(db, vehicle, 450, oldest_days=50)
    await _telemetry(db, vehicle, recorded_age="10 minutes")

    first = await _request(db, settings, policies=[GPS])
    await _drain(_runner(db, settings))
    truncated = _policy(await _read(db, first), GPS)
    assert truncated.status is RetentionPolicyStatus.TRUNCATED
    assert truncated.deleted == 300
    assert (await _read(db, first)).status is RetentionRunStatus.SUCCEEDED

    second = await _request(db, settings, policies=[GPS])
    await _drain(_runner(db, settings))
    finished = _policy(await _read(db, second), GPS)
    assert finished.status is RetentionPolicyStatus.COMPLETED
    assert finished.deleted == 150
    assert await db.count("gps_telemetry") == 1


async def test_archive_action_copies_before_deleting(db: Db) -> None:
    settings = db.settings(retention_gps_telemetry_action="archive", retention_batch_size=7)
    vehicle = await _vehicle(db)
    await _bulk_telemetry(db, vehicle, 20, oldest_days=50)
    newest = await _telemetry(db, vehicle, recorded_age="10 minutes")
    expected = await db.scalar(
        "SELECT array_agg(event_id ORDER BY event_id) FROM gps_telemetry WHERE event_id <> :id",
        id=newest,
    )

    run_id = await _request(db, settings, policies=[GPS])
    await _drain(_runner(db, settings))
    gps = _policy(await _read(db, run_id), GPS)
    assert (gps.deleted, gps.archived) == (20, 20)
    archived = await db.scalar(
        "SELECT array_agg(event_id ORDER BY event_id) FROM gps_telemetry_archive"
    )
    assert archived == expected
    assert await db.count("gps_telemetry") == 1


# ----------------------------------------------------------------------
# Active replay protection
# ----------------------------------------------------------------------
async def test_active_replay_job_defers_telemetry_but_not_other_policies(db: Db) -> None:
    settings = db.settings()
    vehicle = await _vehicle(db)
    await _bulk_telemetry(db, vehicle, 30, oldest_days=50)
    await _telemetry(db, vehicle, recorded_age="10 minutes")
    await _audit(db, age="70 days", count=4)
    job = await _replay_job(db, status="running", age="1 hour", window_start_age="100 days")

    run_id = await _request(db, settings, policies=[GPS, AUDIT])
    await _drain(_runner(db, settings))
    run = await _read(db, run_id)
    gps = _policy(run, GPS)
    assert gps.status is RetentionPolicyStatus.DEFERRED
    assert str(job) in (gps.detail or "")
    assert gps.deleted == 0
    assert await db.count("gps_telemetry") == 31
    assert _policy(run, AUDIT).deleted == 4
    assert run.status is RetentionRunStatus.SUCCEEDED

    # A job whose window starts after the cutoff cannot need the old rows.
    await db.sql(
        "UPDATE replay_jobs SET status = 'completed', locked_by = NULL, "
        "lease_expires_at = NULL, finished_at = now() WHERE id = :id",
        id=job,
    )
    await _replay_job(db, status="queued", age="1 minute", window_start_age="1 day")
    second = await _request(db, settings, policies=[GPS])
    await _drain(_runner(db, settings))
    assert _policy(await _read(db, second), GPS).deleted == 30


async def test_active_dlq_replay_protects_its_message_and_telemetry(db: Db) -> None:
    settings = db.settings()
    vehicle = await _vehicle(db)
    protected_event = await _telemetry(db, vehicle, recorded_age="60 days")
    free_event = await _telemetry(db, vehicle, recorded_age="59 days")
    await _telemetry(db, vehicle, recorded_age="1 minute")
    message = await _dlq_message(db, status="replayed", age="60 days", event_id=protected_event)
    # Replayed earlier, then replayed again: the second replay is in flight.
    await _dlq_replay(db, message, status="completed", age="60 days")
    await _dlq_replay(db, message, status="processing", age="1 minute")

    run_id = await _request(db, settings, policies=[GPS, DLQ])
    await _drain(_runner(db, settings))
    run = await _read(db, run_id)
    assert await db.count("gps_telemetry", "event_id = :id", id=protected_event) == 1
    assert await db.count("gps_telemetry", "event_id = :id", id=free_event) == 0
    assert await db.count("dlq_messages", "id = :id", id=message) == 1
    assert await db.count("dlq_replays", "message_id = :id", id=message) == 2
    assert _policy(run, DLQ).protected == 1


async def test_replay_job_creation_waits_for_an_in_flight_telemetry_batch(db: Db) -> None:
    """The shared/exclusive advisory lock serialises creation against deletion."""
    async with db.factory() as holder:
        # Simulate an in-flight telemetry deletion batch holding the lock.
        await holder.execute(select(func.pg_advisory_xact_lock(TELEMETRY_RETENTION_LOCK)))

        async def create() -> None:
            async with db.factory() as session:
                await ReplayJobService(session).create(ReplayJobCreate(kind=ReplayJobKind.REBUILD))

        task = asyncio.create_task(create())
        await asyncio.sleep(0.5)
        assert not task.done(), "creation must wait while a deletion batch holds the lock"
        await holder.commit()
    await asyncio.wait_for(task, timeout=10)
    assert await db.count("replay_jobs", "status = 'queued'") == 1


# ----------------------------------------------------------------------
# Concurrency, crash recovery, graceful shutdown, cancellation, failures
# ----------------------------------------------------------------------
async def test_only_one_active_run_and_one_scheduler_decision(db: Db) -> None:
    settings = db.settings()
    await _request(db, settings, dry_run=True, policies=[AUDIT])
    with pytest.raises(ConflictError):
        await _request(db, settings, dry_run=True, policies=[AUDIT])
    await _drain(_runner(db, settings))

    runners = [_runner(db, settings, worker=f"scheduler-{n}") for n in range(4)]
    scheduled = await asyncio.gather(*(runner.schedule_if_due() for runner in runners))
    assert sum(1 for run_id in scheduled if run_id is not None) == 1
    # Due again only after the interval: an immediate second pass queues nothing.
    await _drain(runners[0])
    assert await runners[1].schedule_if_due() is None


async def test_concurrent_workers_execute_a_run_exactly_once(db: Db) -> None:
    settings = db.settings(retention_batch_size=40)
    vehicle = await _vehicle(db)
    await _bulk_telemetry(db, vehicle, 400, oldest_days=50)
    await _telemetry(db, vehicle, recorded_age="10 minutes")
    run_id = await _request(db, settings, policies=[GPS])

    runners = [_runner(db, settings, worker=f"worker-{n}") for n in range(3)]
    claimed = await asyncio.gather(*(runner.run_next() for runner in runners))
    assert sorted(claimed) == [False, False, True]
    run = await _read(db, run_id)
    gps = _policy(run, GPS)
    assert run.status is RetentionRunStatus.SUCCEEDED
    assert run.attempts == 1
    assert (gps.scanned, gps.deleted) == (400, 400)
    assert await db.count("gps_telemetry") == 1


class _Crash(BaseException):
    """Simulates the process dying between batches (nothing is cleaned up)."""


async def test_crash_recovery_resumes_from_the_committed_cursor(db: Db) -> None:
    # A non-zero pause: the injected sleep is the crash point between batches.
    settings = db.settings(
        retention_batch_size=50, retention_lease_seconds=30, retention_batch_pause_seconds=0.001
    )
    vehicle = await _vehicle(db)
    await _bulk_telemetry(db, vehicle, 300, oldest_days=50)
    await _telemetry(db, vehicle, recorded_age="10 minutes")
    run_id = await _request(db, settings, policies=[GPS, AUDIT])

    pauses = 0

    def crash_after_two(_seconds: float) -> None:
        nonlocal pauses
        pauses += 1
        if pauses == 2:
            raise _Crash

    with pytest.raises(_Crash):
        await _runner(db, settings, worker="doomed", sleep=crash_after_two).run_next()

    crashed = await _read(db, run_id)
    assert crashed.status is RetentionRunStatus.RUNNING
    assert _policy(crashed, GPS).deleted == 100
    assert await db.count("gps_telemetry") == 201

    # Nobody can take over while the lease is valid ...
    assert await _runner(db, settings, worker="rescuer").run_next() is False
    # ... and once it expires, another worker resumes from the persisted cursor.
    await db.sql(
        "UPDATE retention_runs SET lease_expires_at = now() - interval '1 second' WHERE id = :id",
        id=run_id,
    )
    assert await _runner(db, settings, worker="rescuer").run_next() is True

    run = await _read(db, run_id)
    gps = _policy(run, GPS)
    assert run.status is RetentionRunStatus.SUCCEEDED
    assert run.attempts == 2
    # Exact totals: nothing was counted (or deleted) twice.
    assert (gps.scanned, gps.deleted) == (300, 300)
    assert await db.count("gps_telemetry") == 1

    # The old owner is fenced off for good.
    async with db.factory() as session:
        with pytest.raises(RetentionLeaseLostError):
            await RetentionRepository(session).heartbeat(run_id, "doomed", 1, lease_seconds=30)


async def test_graceful_shutdown_requeues_and_another_worker_finishes(db: Db) -> None:
    settings = db.settings(retention_batch_size=25)
    vehicle = await _vehicle(db)
    await _bulk_telemetry(db, vehicle, 100, oldest_days=50)
    await _telemetry(db, vehicle, recorded_age="10 minutes")
    run_id = await _request(db, settings, policies=[GPS])

    checks = 0

    def stop_after_first_batch() -> bool:
        nonlocal checks
        checks += 1
        return checks > 1

    await _runner(db, settings, should_stop=stop_after_first_batch).run_next()
    paused = await _read(db, run_id)
    assert paused.status is RetentionRunStatus.QUEUED
    assert paused.worker is None
    first = _policy(paused, GPS)
    assert first.deleted == 25
    frozen_cutoff = first.cutoff

    await _drain(_runner(db, settings, worker="worker-b"))
    done = _policy(await _read(db, run_id), GPS)
    assert done.deleted == 100
    assert done.cutoff == frozen_cutoff


async def test_cancellation_stops_a_running_run_after_its_batch(db: Db) -> None:
    settings = db.settings(retention_batch_size=10, retention_batch_pause_seconds=0.001)
    vehicle = await _vehicle(db)
    await _bulk_telemetry(db, vehicle, 100, oldest_days=50)
    await _telemetry(db, vehicle, recorded_age="10 minutes")
    run_id = await _request(db, settings, policies=[GPS, AUDIT])

    async def cancel_on_second_pause(_seconds: float) -> None:
        async with db.factory() as session:
            run = await RetentionService(session, settings=settings).get_run(run_id)
            if run.status is RetentionRunStatus.RUNNING and not run.cancel_requested:
                await RetentionService(session, settings=settings).cancel_run(run_id)

    await _runner(db, settings, sleep=cancel_on_second_pause).run_next()
    run = await _read(db, run_id)
    assert run.status is RetentionRunStatus.CANCELLED
    assert {row.status for row in run.policies} == {RetentionPolicyStatus.CANCELLED}
    assert _policy(run, GPS).deleted == 10
    assert await db.count("gps_telemetry") == 91

    # A queued run is cancelled immediately; a finished one cannot be.
    queued = await _request(db, settings, dry_run=True, policies=[AUDIT])
    async with db.factory() as session:
        cancelled = await RetentionService(session, settings=settings).cancel_run(queued)
    assert cancelled.status is RetentionRunStatus.CANCELLED
    async with db.factory() as session:
        with pytest.raises(ConflictError):
            await RetentionService(session, settings=settings).cancel_run(queued)


async def test_failed_batch_rolls_back_and_other_policies_still_run(db: Db) -> None:
    settings = db.settings()
    vehicle = await _vehicle(db)
    await _bulk_telemetry(db, vehicle, 10, oldest_days=50)
    await _telemetry(db, vehicle, recorded_age="10 minutes")
    await _audit(db, age="70 days", count=5)
    original = retention_policies.GpsTelemetryPolicy.delete_eligible
    attempts = 0

    async def explode(self: Any, session: AsyncSession, ctx: Any, ids: Any) -> Any:
        nonlocal attempts
        attempts += 1
        # Delete for real first, then fail: the rollback must undo it.
        await original(self, session, ctx, ids)
        await session.execute(text("SELECT 1 / 0"))

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(retention_policies.GpsTelemetryPolicy, "delete_eligible", explode)
        run_id = await _request(db, settings, policies=[GPS, AUDIT])
        await _drain(_runner(db, settings))

    assert attempts == 3
    run = await _read(db, run_id)
    gps = _policy(run, GPS)
    assert run.status is RetentionRunStatus.FAILED
    assert run.error_code == "policy_failed"
    assert gps.status is RetentionPolicyStatus.FAILED
    assert gps.error_code == "database_error"
    assert "DivisionByZero" in (gps.error_message or "")
    assert (gps.scanned, gps.deleted) == (0, 0)
    assert await db.count("gps_telemetry") == 11
    assert _policy(run, AUDIT).deleted == 5


async def test_real_runs_require_retention_enabled(db: Db) -> None:
    disabled = db.settings(retention_enabled=False)
    with pytest.raises(ConflictError):
        await _request(db, disabled, policies=[AUDIT])
    # Dry runs stay available for planning.
    dry = await _request(db, disabled, dry_run=True, policies=[AUDIT])
    await _drain(_runner(db, disabled))
    assert (await _read(db, dry)).status is RetentionRunStatus.SUCCEEDED

    # A real run queued while enabled is refused if retention is switched off.
    queued = await _request(db, db.settings(), policies=[AUDIT])
    await _drain(_runner(db, disabled))
    refused = await _read(db, queued)
    assert refused.status is RetentionRunStatus.FAILED
    assert refused.error_code == "retention_disabled"


async def test_attempts_are_bounded(db: Db) -> None:
    settings = db.settings()
    run_id = await _request(db, settings, policies=[AUDIT])
    await db.sql("UPDATE retention_runs SET attempts = max_attempts WHERE id = :id", id=run_id)
    await _drain(_runner(db, settings))
    run = await _read(db, run_id)
    assert run.status is RetentionRunStatus.FAILED
    assert run.error_code == "attempts_exhausted"


async def test_runs_are_audited(db: Db) -> None:
    settings = db.settings()
    await _audit(db, age="70 days", count=2)
    run_id = await _request(db, settings, policies=[AUDIT])
    await _drain(_runner(db, settings))
    async with db.factory() as session:
        rows = (
            await session.execute(
                select(AuditEvent.action, AuditEvent.outcome, AuditEvent.details)
                .where(AuditEvent.resource_id == str(run_id))
                .order_by(AuditEvent.occurred_at)
            )
        ).all()
    actions = [row.action for row in rows]
    assert actions == [
        "retention.run_request",
        "retention.run_started",
        "retention.run_completed",
    ]
    completed = rows[-1]
    assert completed.outcome == "success"
    assert completed.details["deleted"] == 2


# ----------------------------------------------------------------------
# Admin API (RBAC + audit)
# ----------------------------------------------------------------------
async def test_admin_api_requires_least_privilege(db: Db) -> None:
    settings = db.settings(
        auth_enabled=True,
        auth_jwt_secret=SecretStr(JWT_SECRET),
        auth_login_rate_limit_enabled=False,
        auth_allow_public_registration=False,
    )
    app = create_app(settings)
    app.state.db_session_factory = db.factory

    async def session_override() -> AsyncIterator[AsyncSession]:
        async with db.factory() as session:
            yield session

    app.dependency_overrides[get_db_session] = session_override
    tokens: dict[Role, str] = {}
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        for role in (Role.VIEWER, Role.REPLAY_OPERATOR, Role.FLEET_ADMIN):
            email = f"retention-{role.value}@example.test"
            async with db.factory() as session:
                user = User(email=email, password_hash=hash_password(PASSWORD), is_active=True)
                user.roles.append(UserRole(role=role))
                session.add(user)
                await session.commit()
            response = await client.post(
                "/api/v1/auth/login", json={"email": email, "password": PASSWORD}
            )
            assert response.status_code == 200, response.text
            tokens[role] = str(response.json()["access_token"])

        def bearer(role: Role) -> dict[str, str]:
            return {"Authorization": f"Bearer {tokens[role]}"}

        assert (await client.get("/api/v1/retention/status")).status_code == 401
        for role in (Role.VIEWER, Role.REPLAY_OPERATOR):
            for method, url in (
                ("GET", "/api/v1/retention/status"),
                ("GET", "/api/v1/retention/preview"),
                ("GET", "/api/v1/retention/runs"),
                ("POST", "/api/v1/retention/runs"),
            ):
                response = await client.request(method, url, headers=bearer(role), json={})
                assert response.status_code == 403, (role, url, response.text)

        admin = bearer(Role.FLEET_ADMIN)
        status_body = (await client.get("/api/v1/retention/status", headers=admin)).json()
        assert status_body["retention_enabled"] is True
        assert {item["policy"] for item in status_body["policies"]} == {
            policy.value for policy in RetentionPolicyName
        }
        preview = await client.get(
            "/api/v1/retention/preview", params={"policy": "audit_events"}, headers=admin
        )
        assert preview.status_code == 200, preview.text
        assert [item["policy"] for item in preview.json()["items"]] == ["audit_events"]

        unconfirmed = await client.post(
            "/api/v1/retention/runs", json={"dry_run": False}, headers=admin
        )
        assert unconfirmed.status_code == 422
        created = await client.post(
            "/api/v1/retention/runs", json={"policies": ["audit_events"]}, headers=admin
        )
        assert created.status_code == 202, created.text
        body = created.json()
        assert body["dry_run"] is True and body["status"] == "queued"
        duplicate = await client.post("/api/v1/retention/runs", json={}, headers=admin)
        assert duplicate.status_code == 409
        run_id = body["id"]
        detail = (await client.get(f"/api/v1/retention/runs/{run_id}", headers=admin)).json()
        assert detail["requested_by_user_id"] is not None
        assert detail["requested_by_label"] == f"user:{detail['requested_by_user_id']}"
        listed = (await client.get("/api/v1/retention/runs", headers=admin)).json()
        assert [item["id"] for item in listed["items"]] == [run_id]
        cancelled = await client.post(f"/api/v1/retention/runs/{run_id}/cancel", headers=admin)
        assert cancelled.status_code == 200 and cancelled.json()["status"] == "cancelled"
        missing = await client.get(f"/api/v1/retention/runs/{uuid4()}", headers=admin)
        assert missing.status_code == 404

    async with db.factory() as session:
        actions = set(
            (
                await session.execute(
                    select(AuditEvent.action).where(AuditEvent.action.like("retention.%"))
                )
            ).scalars()
        )
    assert {"retention.preview", "retention.run_request", "retention.run_cancel"} <= actions


async def test_run_progress_rows_survive_in_history(db: Db) -> None:
    """Failure inspection: per-policy rows, counters and cutoffs are persisted."""
    settings = db.settings()
    run_id = await _request(db, settings, dry_run=True)
    await _drain(_runner(db, settings))
    async with db.factory() as session:
        rows = (
            (
                await session.execute(
                    select(RetentionRunPolicy).where(RetentionRunPolicy.run_id == run_id)
                )
            )
            .scalars()
            .all()
        )
        run = await session.get(RetentionRun, run_id)
    assert run is not None and run.status is RetentionRunStatus.SUCCEEDED
    assert [row.position for row in sorted(rows, key=lambda row: row.position)] == list(
        range(len(RetentionPolicyName))
    )
    assert all(row.cutoff is not None and row.finished_at is not None for row in rows)
