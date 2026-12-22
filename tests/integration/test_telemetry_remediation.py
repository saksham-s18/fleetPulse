"""Event-time migration and remediation on temporary databases (real PostgreSQL + Redis).

Every test creates its own PostgreSQL database, migrates it to the revision
*before* Milestone 1, seeds legacy telemetry that only a pre-migration database
can hold (``recorded_at`` years after ``received_at``), then upgrades. The
configured development database is never remediated, upgraded or downgraded
here. Redis uses an isolated key prefix per test.
"""

from __future__ import annotations

import asyncio
import os
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, cast
from uuid import UUID, uuid4

import asyncpg
import pytest
import pytest_asyncio
from alembic import command
from alembic.config import Config
from pydantic import SecretStr
from redis.asyncio import Redis
from sqlalchemy import select, text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import get_settings
from app.infrastructure.database import create_engine, create_session_factory
from app.models import AuditEvent, GpsTelemetryQuarantine, TelemetryRemediationRun
from app.models.enums import ZoneState
from app.models.geofence import GeofenceVehicleState
from app.repositories.live_location import LiveLocationKeys, LiveLocationRepository
from app.schemas.geofence import GeofenceCreate
from app.services.audit import AuditAction
from app.services.geofence import GeofenceService
from app.services.geofence_state import EPOCH, NIL_EVENT_ID
from app.services.telemetry_remediation import (
    REMEDIATION_LOCK,
    RemediationLockedError,
    RemediationOptions,
    TelemetryRemediation,
)
from tests.integration.event_time_support import legacy_write, write
from tests.integration.replay_support import SimulatedCrash

pytestmark = pytest.mark.postgres_redis

PROJECT_ROOT = Path(__file__).resolve().parents[2]
PRE_M1_REVISION = "e4f7a2c95d18"
M1_REVISION = "a7c3e9d51f02"
RECEIVED = datetime(2026, 11, 1, 12, 0, tzinfo=UTC)


def _alembic() -> Config:
    config = Config(str(PROJECT_ROOT / "alembic.ini"))
    config.set_main_option("script_location", str(PROJECT_ROOT / "alembic"))
    return config


def _blocking[T](action: Callable[[], T]) -> T:
    """Run blocking ``action`` safely, even from inside a running event loop.

    The helpers below (and Alembic's ``env.py``) call ``asyncio.run``, which is
    illegal on a thread that already runs a loop, as every async test does. A
    short-lived worker thread has no loop, so the call works the same from
    synchronous fixtures and from async tests.
    """
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return action()
    with ThreadPoolExecutor(max_workers=1) as executor:
        return executor.submit(action).result()


class TempDatabase:
    """A throwaway database plus Alembic access to it."""

    def __init__(self) -> None:
        configured = make_url(get_settings().database_url.get_secret_value())
        self.name = f"fleetpulse_m1_{uuid4().hex[:12]}"
        self.url = configured.set(database=self.name).render_as_string(hide_password=False)
        self.dsn = configured.set(drivername="postgresql", database=self.name).render_as_string(
            hide_password=False
        )
        self._maintenance = configured.set(
            drivername="postgresql", database="postgres"
        ).render_as_string(hide_password=False)

    def _env(self, action: Any) -> None:
        _blocking(lambda: self._env_now(action))

    def _env_now(self, action: Any) -> None:
        previous = os.environ.get("DATABASE_URL")
        os.environ["DATABASE_URL"] = self.url
        get_settings.cache_clear()
        try:
            action(_alembic())
        finally:
            if previous is None:
                os.environ.pop("DATABASE_URL", None)
            else:
                os.environ["DATABASE_URL"] = previous
            get_settings.cache_clear()

    def upgrade(self, revision: str) -> None:
        self._env(lambda config: command.upgrade(config, revision))

    def downgrade(self, revision: str) -> None:
        self._env(lambda config: command.downgrade(config, revision))

    def create(self) -> None:
        _blocking(lambda: asyncio.run(self._admin(f'CREATE DATABASE "{self.name}"')))

    def drop(self) -> None:
        _blocking(
            lambda: asyncio.run(self._admin(f'DROP DATABASE IF EXISTS "{self.name}" WITH (FORCE)'))
        )

    async def _admin(self, statement: str) -> None:
        connection = await asyncpg.connect(self._maintenance)
        try:
            await connection.execute(statement)
        finally:
            await connection.close()

    def run(self, statement: str, *args: Any) -> Any:
        async def _go() -> Any:
            connection = await asyncpg.connect(self.dsn)
            try:
                return await connection.fetch(statement, *args)
            finally:
                await connection.close()

        return _blocking(lambda: asyncio.run(_go()))


@dataclass
class Legacy:
    vehicle: UUID
    bare_vehicle: UUID
    valid_old: UUID
    valid_new: UUID
    far_future: UUID
    near_future: UUID
    bare_future: UUID


def seed_legacy(db: TempDatabase) -> Legacy:
    """Pre-migration data: valid rows and three kinds of future-dated rows."""
    ids = Legacy(*(uuid4() for _ in range(7)))
    for vehicle in (ids.vehicle, ids.bare_vehicle):
        db.run(
            "INSERT INTO vehicles (id, registration_number, vehicle_type, status) "
            "VALUES ($1, $2, 'van', 'active')",
            vehicle,
            f"M1-{vehicle.hex[:10]}",
        )
    rows = [
        (ids.valid_old, ids.vehicle, RECEIVED - timedelta(minutes=10), RECEIVED),
        (ids.valid_new, ids.vehicle, RECEIVED + timedelta(seconds=300), RECEIVED),
        (ids.far_future, ids.vehicle, datetime(2099, 1, 1, tzinfo=UTC), RECEIVED),
        (ids.near_future, ids.vehicle, RECEIVED + timedelta(minutes=30), RECEIVED),
        # A vehicle whose only telemetry is future-dated.
        (ids.bare_future, ids.bare_vehicle, datetime(2098, 6, 1, tzinfo=UTC), RECEIVED),
    ]
    for event_id, vehicle, recorded, received in rows:
        db.run(
            "INSERT INTO gps_telemetry (event_id, vehicle_id, latitude, longitude, speed_kmh, "
            "heading, recorded_at, received_at) VALUES ($1, $2, 48.1, 11.5, 33.5, 90, $3, $4)",
            event_id,
            vehicle,
            recorded,
            received,
        )
    return ids


def telemetry_ids(db: TempDatabase) -> set[UUID]:
    return {row["event_id"] for row in db.run("SELECT event_id FROM gps_telemetry")}


def table_exists(db: TempDatabase, table: str) -> bool:
    return bool(db.run("SELECT to_regclass($1) AS t", table)[0]["t"])


@pytest.fixture
def legacy_db() -> Iterator[tuple[TempDatabase, Legacy]]:
    db = TempDatabase()
    db.create()
    try:
        db.upgrade(PRE_M1_REVISION)
        legacy = seed_legacy(db)
        db.upgrade("head")
        yield db, legacy
    finally:
        db.drop()


@dataclass
class Harness:
    db: TempDatabase
    legacy: Legacy
    factory: async_sessionmaker[AsyncSession]
    redis: Redis
    prefix: str

    def remediation(self, **overrides: Any) -> TelemetryRemediation:
        values: dict[str, Any] = {
            "max_future_skew_seconds": 300,
            "batch_size": 2,
            "operator": "pytest",
            "reason": "M1 integration test",
        }
        values.update(overrides)
        return TelemetryRemediation(
            session_factory=self.factory,
            redis_client=self.redis,
            redis_prefix=self.prefix,
            options=RemediationOptions(**values),
        )

    @property
    def live(self) -> LiveLocationRepository:
        return LiveLocationRepository(self.redis, prefix=self.prefix)


@pytest_asyncio.fixture
async def harness(
    legacy_db: tuple[TempDatabase, Legacy], redis_client: Redis, namespace: str
) -> AsyncIterator[Harness]:
    db, legacy = legacy_db
    settings = get_settings().model_copy(update={"database_url": SecretStr(db.url)})
    engine = create_engine(settings)
    factory = create_session_factory(engine)
    try:
        yield Harness(db, legacy, factory, redis_client, namespace)
    finally:
        await engine.dispose()


async def seed_derived_state(h: Harness) -> tuple[UUID, UUID]:
    """Poisoned Redis entries (legacy and a shadow namespace) and geofence state."""
    poisoned = write(
        h.legacy.vehicle, recorded_at=datetime(2099, 1, 1, tzinfo=UTC), received_at=RECEIVED
    )
    await legacy_write(h.redis, h.prefix, poisoned)
    await legacy_write(
        h.redis,
        h.prefix,
        write(
            h.legacy.bare_vehicle,
            recorded_at=datetime(2098, 6, 1, tzinfo=UTC),
            received_at=RECEIVED,
        ),
    )
    async with h.factory() as session:
        zone = await GeofenceService(session).create(
            GeofenceCreate.model_validate(
                {
                    "name": f"m1-{uuid4().hex[:6]}",
                    "shape": "circle",
                    "center_latitude": 48.1,
                    "center_longitude": 11.5,
                    "radius_meters": 500,
                    "dwell_seconds": 60,
                }
            )
        )
    pending_since = RECEIVED - timedelta(seconds=30)
    async with h.factory() as session:
        session.add_all(
            [
                GeofenceVehicleState(
                    geofence_id=zone.id,
                    vehicle_id=h.legacy.vehicle,
                    zone_state=ZoneState.INSIDE,
                    pending_state=ZoneState.OUTSIDE,
                    pending_since=pending_since,
                    last_event_id=h.legacy.far_future,
                    last_recorded_at=datetime(2099, 1, 1, tzinfo=UTC),
                    state_changed_at=RECEIVED - timedelta(hours=1),
                ),
                GeofenceVehicleState(
                    geofence_id=zone.id,
                    vehicle_id=h.legacy.bare_vehicle,
                    zone_state=ZoneState.OUTSIDE,
                    pending_state=ZoneState.INSIDE,
                    pending_since=datetime(2098, 6, 1, tzinfo=UTC),
                    last_event_id=h.legacy.bare_future,
                    last_recorded_at=datetime(2098, 6, 1, tzinfo=UTC),
                    state_changed_at=datetime(2098, 6, 1, tzinfo=UTC),
                ),
            ]
        )
        await session.commit()
    return zone.id, poisoned.event_id


# ---------------------------------------------------------------------------
# migration
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_migration_up_down_up_keeps_every_row_including_quarantined_ones(
    harness: Harness,
) -> None:
    db, legacy = harness.db, harness.legacy
    everything = {
        legacy.valid_old,
        legacy.valid_new,
        legacy.far_future,
        legacy.near_future,
        legacy.bare_future,
    }
    # Upgrade kept legacy rows (NOT VALID) ...
    assert telemetry_ids(db) == everything
    [constraint] = db.run(
        "SELECT convalidated FROM pg_constraint WHERE conname = "
        "'ck_gps_telemetry_recorded_at_not_future'"
    )
    assert constraint["convalidated"] is False
    # ... and enforces the ceiling for every new write.
    with pytest.raises(asyncpg.CheckViolationError):
        db.run(
            "INSERT INTO gps_telemetry (event_id, vehicle_id, latitude, longitude, speed_kmh, "
            "recorded_at, received_at) VALUES ($1, $2, 1, 1, 1, now() + interval '2 hours', now())",
            uuid4(),
            legacy.vehicle,
        )

    report = await harness.remediation(repair_redis=False).execute()
    assert report.telemetry_quarantined == 3
    assert telemetry_ids(db) == {legacy.valid_old, legacy.valid_new}

    db.downgrade(PRE_M1_REVISION)
    # Downgrade put the quarantined rows back, unchanged, before dropping the table.
    assert telemetry_ids(db) == everything
    assert not table_exists(db, "gps_telemetry_quarantine")
    assert not table_exists(db, "telemetry_remediation_runs")
    columns = {
        row["column_name"]
        for row in db.run(
            "SELECT column_name FROM information_schema.columns WHERE table_name = 'dlq_messages'"
        )
    }
    assert "original_ingested_at" not in columns
    [restored] = db.run(
        "SELECT recorded_at, received_at, speed_kmh, heading FROM gps_telemetry "
        "WHERE event_id = $1",
        legacy.far_future,
    )
    assert (restored["recorded_at"], restored["received_at"]) == (
        datetime(2099, 1, 1, tzinfo=UTC),
        RECEIVED,
    )
    assert (restored["speed_kmh"], restored["heading"]) == (33.5, 90.0)

    db.upgrade("head")
    assert telemetry_ids(db) == everything
    assert table_exists(db, "gps_telemetry_quarantine")


# ---------------------------------------------------------------------------
# dry run
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_dry_run_reports_everything_and_changes_nothing(harness: Harness) -> None:
    await seed_derived_state(harness)
    keys = LiveLocationKeys(harness.prefix)
    redis_before = await cast(
        Awaitable[dict[str, str]], harness.redis.hgetall(keys.location(harness.legacy.vehicle))
    )
    ids_before = telemetry_ids(harness.db)

    report = await harness.remediation().preview()

    assert report.dry_run is True
    assert report.complete is False  # there is work to do
    assert report.telemetry_poisoned == 3
    assert report.telemetry_vehicles == 2
    assert report.telemetry_over_constraint == 2  # the two pre-migration-only rows
    assert report.geofence_states_poisoned == 2
    assert report.redis_poisoned == {"legacy": 2}
    assert report.constraint_validated is False
    assert report.quarantine_rows == 0
    # Read-only: no row, run, audit event or Redis entry changed.
    assert telemetry_ids(harness.db) == ids_before
    assert harness.db.run("SELECT count(*) AS n FROM telemetry_remediation_runs")[0]["n"] == 0
    remediation_audits = harness.db.run(
        "SELECT count(*) AS n FROM audit_events WHERE action LIKE 'telemetry_remediation%'"
    )
    assert remediation_audits[0]["n"] == 0
    assert (
        await cast(
            Awaitable[dict[str, str]], harness.redis.hgetall(keys.location(harness.legacy.vehicle))
        )
        == redis_before
    )


# ---------------------------------------------------------------------------
# execution
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_execute_quarantines_repairs_audits_and_allows_validation(
    harness: Harness,
) -> None:
    legacy = harness.legacy
    zone_id, _ = await seed_derived_state(harness)
    remediation = harness.remediation()
    assert await remediation.validate_constraint() is False  # legacy rows still violate it

    report = await remediation.execute()

    assert report.complete is True
    assert report.telemetry_quarantined == 3
    assert report.geofence_states_repaired == 2
    assert (report.redis_replaced, report.redis_removed, report.redis_skipped) == (1, 1, 0)
    assert telemetry_ids(harness.db) == {legacy.valid_old, legacy.valid_new}

    # Originals are preserved verbatim with their quarantine metadata.
    async with harness.factory() as session:
        quarantined = {
            row.event_id: row
            for row in (await session.execute(select(GpsTelemetryQuarantine))).scalars()
        }
        run = await session.get(TelemetryRemediationRun, UUID(report.run_id or ""))
        actions = set(
            (
                await session.execute(
                    select(AuditEvent.action).where(AuditEvent.resource_id == report.run_id)
                )
            ).scalars()
        )
        states = {
            state.vehicle_id: state
            for state in (
                await session.execute(
                    select(GeofenceVehicleState).where(GeofenceVehicleState.geofence_id == zone_id)
                )
            ).scalars()
        }
    assert set(quarantined) == {legacy.far_future, legacy.near_future, legacy.bare_future}
    far = quarantined[legacy.far_future]
    assert far.recorded_at == datetime(2099, 1, 1, tzinfo=UTC) and far.received_at == RECEIVED
    assert (far.speed_kmh, far.heading, far.schema_version) == (33.5, 90.0, "1.0")
    assert far.reason == "invalid_event_time" and far.max_future_skew_seconds == 300
    assert far.run_id == UUID(report.run_id or "")
    assert run is not None and run.status == "succeeded" and run.telemetry_quarantined == 3
    assert {
        AuditAction.TELEMETRY_REMEDIATION_STARTED,
        AuditAction.TELEMETRY_REMEDIATION_COMPLETED,
    } <= actions

    # Geofence: progress reset, zone and plausible dwell history kept.
    healed = states[legacy.vehicle]
    assert healed.zone_state is ZoneState.INSIDE
    assert (healed.last_recorded_at, healed.last_event_id) == (EPOCH, NIL_EVENT_ID)
    assert healed.pending_state is ZoneState.OUTSIDE
    assert healed.pending_since == RECEIVED - timedelta(seconds=30)
    bare = states[legacy.bare_vehicle]
    assert bare.zone_state is ZoneState.OUTSIDE
    assert bare.pending_state is None and bare.pending_since is None
    assert bare.state_changed_at is not None and bare.state_changed_at.year == 2026

    # Redis: the newest *valid* PostgreSQL row, or nothing when there is none.
    location = await harness.live.latest(legacy.vehicle)
    assert location is not None and location.event_id == legacy.valid_new
    assert await harness.live.latest(legacy.bare_vehicle) is None

    # The constraint can now be validated; a second execution is a no-op.
    assert await remediation.validate_constraint() is True
    again = await harness.remediation().execute()
    assert (again.telemetry_quarantined, again.geofence_states_repaired) == (0, 0)
    assert (again.redis_replaced, again.redis_removed) == (0, 0)
    assert again.complete is True


@pytest.mark.asyncio
async def test_bounded_run_is_incomplete_and_a_rerun_continues(harness: Harness) -> None:
    first = await harness.remediation(batch_size=1, max_batches=1, repair_redis=False).execute()
    assert first.complete is False and first.telemetry_quarantined == 1

    second = await harness.remediation(repair_redis=False).execute()
    assert second.complete is True and second.telemetry_quarantined == 2
    assert harness.db.run("SELECT count(*) AS n FROM gps_telemetry_quarantine")[0]["n"] == 3


@pytest.mark.asyncio
async def test_crash_mid_run_loses_nothing_and_the_next_run_finishes(
    harness: Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    await seed_derived_state(harness)

    async def crash(self: TelemetryRemediation, report: Any) -> bool:
        raise SimulatedCrash

    monkeypatch.setattr(TelemetryRemediation, "_repair_geofence_states", crash)
    with pytest.raises(SimulatedCrash):
        await harness.remediation().execute()
    monkeypatch.undo()

    # Quarantine committed batch by batch: moved rows are in exactly one table.
    total = harness.db.run(
        "SELECT (SELECT count(*) FROM gps_telemetry) + "
        "(SELECT count(*) FROM gps_telemetry_quarantine) AS n"
    )[0]["n"]
    assert total == 5
    [failed] = harness.db.run("SELECT status, last_error FROM telemetry_remediation_runs")
    assert (failed["status"], failed["last_error"]) == ("failed", "SimulatedCrash")

    # A process killed outright leaves its run "running"; the next run takes over.
    harness.db.run(
        "INSERT INTO telemetry_remediation_runs (id, status, phase, operator, "
        "max_future_skew_seconds, batch_size, repair_redis) "
        "VALUES ($1, 'running', 'redis', 'killed', 300, 2, true)",
        uuid4(),
    )
    report = await harness.remediation().execute()
    assert report.complete is True and report.geofence_states_repaired == 2
    statuses = sorted(
        row["status"] for row in harness.db.run("SELECT status FROM telemetry_remediation_runs")
    )
    assert statuses == ["failed", "interrupted", "succeeded"]
    assert harness.db.run("SELECT count(*) AS n FROM gps_telemetry_quarantine")[0]["n"] == 3


@pytest.mark.asyncio
async def test_only_one_execution_at_a_time(harness: Harness) -> None:
    async with harness.factory() as holder:
        await holder.execute(text("SELECT pg_advisory_xact_lock(:key)"), {"key": REMEDIATION_LOCK})
        with pytest.raises(RemediationLockedError):
            await harness.remediation().execute()
        await holder.rollback()
    report = await harness.remediation(repair_redis=False).execute()
    assert report.complete is True
