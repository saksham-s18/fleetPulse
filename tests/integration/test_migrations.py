"""Integration tests for Alembic migrations and fresh-database provisioning.

Every test uses a temporary PostgreSQL database so the configured development
database is never upgraded or downgraded by the test suite.
"""

import asyncio
import os
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import UUID, uuid4

import asyncpg
import pytest
from alembic import command
from alembic.config import Config
from pydantic import SecretStr
from sqlalchemy import func, select
from sqlalchemy.engine import URL, make_url

from app.core.config import get_settings
from app.infrastructure.database import create_engine, create_session_factory
from app.models.user import User
from app.security.permissions import Role
from app.services.bootstrap import bootstrap_administrator

pytestmark = pytest.mark.integration

PROJECT_ROOT = Path(__file__).resolve().parents[2]
BASELINE_REVISION = "05a337c43e7f"
TELEMETRY_REVISION = "9f1e4b60af2e"
ALERTS_REVISION = "f6d3a0b25c89"
AUTH_REVISION = "a1b7c4d92e30"
DLQ_REVISION = "b7e3c9f14d20"
DLQ_METADATA_REVISION = "c8f2a1d90e44"
LINEAGE_REVISION = "d9a3e6b17c52"
RETENTION_REVISION = "e4f7a2c95d18"
EVENT_TIME_REVISION = "a7c3e9d51f02"
DEVICE_IDENTITY_REVISION = "b8d4f2c6e913"
IDEMPOTENCY_REVISION = "c3f7a9e2d415"
INTELLIGENCE_REVISION = "d2e8b4f61a93"


def admin_url(database_url: URL) -> URL:
    """Return a synchronous PostgreSQL URL for the maintenance database."""
    return database_url.set(drivername="postgresql", database="postgres")


def dsn(url: URL) -> str:
    """Render a SQLAlchemy URL as an asyncpg-compatible DSN."""
    return url.set(drivername="postgresql").render_as_string(hide_password=False)


async def create_database(database_dsn: str, name: str) -> None:
    connection = await asyncpg.connect(database_dsn)
    try:
        await connection.execute(f'CREATE DATABASE "{name}"')
    finally:
        await connection.close()


async def drop_database(database_dsn: str, name: str) -> None:
    connection = await asyncpg.connect(database_dsn)
    try:
        await connection.execute(f'DROP DATABASE IF EXISTS "{name}"')
    finally:
        await connection.close()


async def table_names(database_dsn: str) -> set[str]:
    connection = await asyncpg.connect(database_dsn)
    try:
        rows = await connection.fetch(
            """
            SELECT tablename
            FROM pg_tables
            WHERE schemaname = 'public'
            """
        )
    finally:
        await connection.close()

    return {str(row["tablename"]) for row in rows}


async def column_map(database_dsn: str) -> dict[str, list[str]]:
    connection = await asyncpg.connect(database_dsn)
    try:
        rows = await connection.fetch(
            """
            SELECT table_name, column_name
            FROM information_schema.columns
            WHERE table_schema = 'public'
            ORDER BY table_name, ordinal_position
            """
        )
    finally:
        await connection.close()

    columns: dict[str, list[str]] = {}
    for row in rows:
        columns.setdefault(str(row["table_name"]), []).append(str(row["column_name"]))
    return columns


def existing_table_columns(columns: Mapping[str, list[str]]) -> dict[str, list[str]]:
    """Return the domain tables that existed before the telemetry migration."""
    return {
        table_name: table_columns
        for table_name, table_columns in columns.items()
        if table_name not in {"gps_telemetry"}
    }


AUTH_TABLES = {"users", "user_roles", "refresh_tokens", "audit_events"}
DLQ_TABLES = {"dlq_messages", "dlq_replays"}
RETENTION_TABLES = {"retention_runs", "retention_run_policies", "gps_telemetry_archive"}
EVENT_TIME_TABLES = {"gps_telemetry_quarantine", "telemetry_remediation_runs"}
DEVICE_IDENTITY_TABLES = {"device_credentials"}
IDEMPOTENCY_TABLES = {"idempotency_keys"}
INTELLIGENCE_TABLES = {
    "routes",
    "route_revisions",
    "shipment_route_assignments",
    "shipment_intelligence",
    "vehicle_movement",
    "vehicle_trips",
    "vehicle_stops",
    "intelligence_events",
}
ORGANIZATION_TABLES = {
    "organizations",
    "organization_memberships",
    "organization_invitations",
}
FLEET_TABLES = {"devices", "driver_vehicle_assignments", "maintenance_records"}
ANALYTICS_TABLES = {
    "report_recipients",
    "report_runs",
    "report_schedules",
    "status_changes",
}
NOTIFICATION_TABLES = {
    "notifications",
    "notification_deliveries",
    "notification_preferences",
}
SHIPMENT_WINDOW_COLUMNS = ["earliest_delivery_at", "latest_delivery_at", "delivered_at"]


async def seed_vehicle(database_dsn: str) -> str:
    """Insert one pre-existing vehicle to prove the DLQ migration keeps data."""
    vehicle_id = uuid4()
    registration = f"MIG-{vehicle_id.hex[:8]}"
    connection = await asyncpg.connect(database_dsn)
    try:
        await connection.execute(
            """
            INSERT INTO vehicles
                (id, registration_number, vehicle_type, status)
            VALUES ($1, $2, 'van', 'active')
            """,
            vehicle_id,
            registration,
        )
    finally:
        await connection.close()
    return registration


async def vehicle_exists(database_dsn: str, registration: str) -> bool:
    connection = await asyncpg.connect(database_dsn)
    try:
        row = await connection.fetchrow(
            "SELECT 1 FROM vehicles WHERE registration_number = $1", registration
        )
    finally:
        await connection.close()
    return row is not None


def seed_legacy_alert(database_dsn: str) -> tuple[str, str]:
    """Insert a pre-authentication alert with a free-text actor."""
    vehicle_id = uuid4()
    alert_id = uuid4()
    transition_id = uuid4()

    async def _seed() -> None:
        connection = await asyncpg.connect(database_dsn)
        try:
            await connection.execute(
                """
                INSERT INTO vehicles
                    (id, registration_number, vehicle_type, status)
                VALUES ($1, $2, 'van', 'active')
                """,
                vehicle_id,
                f"LEGACY-{vehicle_id.hex[:8]}",
            )
            await connection.execute(
                """
                INSERT INTO alerts
                    (id, type, severity, status, vehicle_id, dedupe_key, title,
                     message, details, occurred_at, acknowledged_at, acknowledged_by)
                VALUES ($1, 'VEHICLE_INACTIVE', 'warning', 'acknowledged', $2, $3,
                        'Legacy alert', 'Raised before authentication existed.',
                        '{}'::jsonb, now(), now(), 'legacy-human')
                """,
                alert_id,
                vehicle_id,
                f"legacy-{alert_id.hex}",
            )
            await connection.execute(
                """
                INSERT INTO alert_transitions
                    (id, alert_id, from_status, to_status, actor, note)
                VALUES ($1, $2, 'open', 'acknowledged', 'legacy-human', 'legacy note')
                """,
                transition_id,
                alert_id,
            )
        finally:
            await connection.close()

    asyncio.run(_seed())
    return str(alert_id), str(transition_id)


def legacy_alert_values(database_dsn: str, alert_id: str, transition_id: str) -> dict[str, object]:
    async def _read() -> dict[str, object]:
        connection = await asyncpg.connect(database_dsn)
        try:
            alert = await connection.fetchrow(
                "SELECT acknowledged_by FROM alerts WHERE id = $1",
                alert_id,
            )
            transition = await connection.fetchrow(
                "SELECT actor FROM alert_transitions WHERE id = $1",
                transition_id,
            )
        finally:
            await connection.close()
        assert alert is not None and transition is not None
        return {
            "acknowledged_by": alert["acknowledged_by"],
            "actor": transition["actor"],
        }

    return asyncio.run(_read())


def authenticated_alert_columns(
    database_dsn: str, alert_id: str, transition_id: str
) -> dict[str, object]:
    async def _read() -> dict[str, object]:
        connection = await asyncpg.connect(database_dsn)
        try:
            alert = await connection.fetchrow(
                """
                SELECT acknowledged_by_user_id, resolved_by_user_id
                FROM alerts WHERE id = $1
                """,
                alert_id,
            )
            transition = await connection.fetchrow(
                "SELECT actor_user_id FROM alert_transitions WHERE id = $1",
                transition_id,
            )
        finally:
            await connection.close()
        assert alert is not None and transition is not None
        return {
            "acknowledged_by_user_id": alert["acknowledged_by_user_id"],
            "resolved_by_user_id": alert["resolved_by_user_id"],
            "actor_user_id": transition["actor_user_id"],
        }

    return asyncio.run(_read())


def table_columns(database_dsn: str, table: str) -> set[str]:
    columns = asyncio.run(column_map(database_dsn))
    return set(columns.get(table, []))


def seed_legacy_dlq_message(database_dsn: str) -> str:
    """Insert a DLQ row at the pre-metadata revision to prove the backfill."""
    message_id = uuid4()

    async def _seed() -> None:
        connection = await asyncpg.connect(database_dsn)
        try:
            await connection.execute(
                """
                INSERT INTO dlq_messages
                    (id, consumer, consumer_group, original_topic,
                     original_partition, original_offset, failure_category,
                     error_type, error_message, payload_size, status,
                     replay_count, quarantined_at)
                VALUES ($1, 'gps', 'legacy-dlq-group', 'gps.events', 0, 42,
                        'handler', 'handler_error', 'legacy failure', 0,
                        'registered', 0, now() - interval '1 hour')
                """,
                message_id,
            )
        finally:
            await connection.close()

    asyncio.run(_seed())
    return str(message_id)


def dlq_metadata(database_dsn: str, message_id: str) -> dict[str, object]:
    async def _read() -> dict[str, object]:
        connection = await asyncpg.connect(database_dsn)
        try:
            row = await connection.fetchrow(
                """
                SELECT attempts, failure_count, last_failure_at, quarantined_at
                FROM dlq_messages WHERE id = $1
                """,
                UUID(message_id),
            )
        finally:
            await connection.close()
        assert row is not None
        return {
            "attempts": row["attempts"],
            "failure_count": row["failure_count"],
            "last_failure_at": row["last_failure_at"],
            "quarantined_at": row["quarantined_at"],
        }

    return asyncio.run(_read())


def dlq_message_exists(database_dsn: str, message_id: str) -> bool:
    async def _read() -> bool:
        connection = await asyncpg.connect(database_dsn)
        try:
            row = await connection.fetchrow(
                "SELECT 1 FROM dlq_messages WHERE id = $1", UUID(message_id)
            )
        finally:
            await connection.close()
        return row is not None

    return asyncio.run(_read())


def test_gps_telemetry_migration_upgrade_downgrade_reupgrade() -> None:
    configured_url = make_url(get_settings().database_url.get_secret_value())
    maintenance_dsn = dsn(admin_url(configured_url))
    temporary_name = f"fleetpulse_migration_{uuid4().hex[:12]}"
    temporary_url = configured_url.set(database=temporary_name)
    temporary_dsn = dsn(temporary_url)
    temporary_database_url = temporary_url.render_as_string(hide_password=False)

    previous_database_url = os.environ.get("DATABASE_URL")
    alembic_config = Config(str(PROJECT_ROOT / "alembic.ini"))
    alembic_config.set_main_option("script_location", str(PROJECT_ROOT / "alembic"))

    asyncio.run(create_database(maintenance_dsn, temporary_name))
    os.environ["DATABASE_URL"] = temporary_database_url
    get_settings.cache_clear()

    try:
        command.upgrade(alembic_config, BASELINE_REVISION)
        baseline_tables = asyncio.run(table_names(temporary_dsn))
        baseline_columns = existing_table_columns(asyncio.run(column_map(temporary_dsn)))
        assert "gps_telemetry" not in baseline_tables
        assert {"vehicles", "shipments", "vehicle_assignments", "drivers"} <= baseline_tables

        command.upgrade(alembic_config, TELEMETRY_REVISION)
        upgraded_tables = asyncio.run(table_names(temporary_dsn))
        upgraded_columns = existing_table_columns(asyncio.run(column_map(temporary_dsn)))
        assert upgraded_tables == baseline_tables | {"gps_telemetry"}
        assert upgraded_columns == baseline_columns

        command.downgrade(alembic_config, BASELINE_REVISION)
        downgraded_tables = asyncio.run(table_names(temporary_dsn))
        downgraded_columns = existing_table_columns(asyncio.run(column_map(temporary_dsn)))
        assert downgraded_tables == baseline_tables
        assert downgraded_columns == baseline_columns

        command.upgrade(alembic_config, TELEMETRY_REVISION)
        reupgraded_tables = asyncio.run(table_names(temporary_dsn))
        reupgraded_columns = existing_table_columns(asyncio.run(column_map(temporary_dsn)))
        assert reupgraded_tables == baseline_tables | {"gps_telemetry"}
        assert reupgraded_columns == baseline_columns
    finally:
        if previous_database_url is None:
            os.environ.pop("DATABASE_URL", None)
        else:
            os.environ["DATABASE_URL"] = previous_database_url
        get_settings.cache_clear()
        asyncio.run(drop_database(maintenance_dsn, temporary_name))


def test_auth_rbac_audit_migration_preserves_alert_history() -> None:
    configured_url = make_url(get_settings().database_url.get_secret_value())
    maintenance_dsn = dsn(admin_url(configured_url))
    temporary_name = f"fleetpulse_auth_migration_{uuid4().hex[:12]}"
    temporary_url = configured_url.set(database=temporary_name)
    temporary_dsn = dsn(temporary_url)
    temporary_database_url = temporary_url.render_as_string(hide_password=False)

    previous_database_url = os.environ.get("DATABASE_URL")
    alembic_config = Config(str(PROJECT_ROOT / "alembic.ini"))
    alembic_config.set_main_option("script_location", str(PROJECT_ROOT / "alembic"))

    asyncio.run(create_database(maintenance_dsn, temporary_name))
    os.environ["DATABASE_URL"] = temporary_database_url
    get_settings.cache_clear()

    try:
        command.upgrade(alembic_config, ALERTS_REVISION)
        pre_auth_tables = asyncio.run(table_names(temporary_dsn))
        assert not (AUTH_TABLES & pre_auth_tables)
        alert_id, transition_id = seed_legacy_alert(temporary_dsn)
        before = legacy_alert_values(temporary_dsn, alert_id, transition_id)
        assert before == {
            "acknowledged_by": "legacy-human",
            "actor": "legacy-human",
        }

        command.upgrade(alembic_config, AUTH_REVISION)
        upgraded_tables = asyncio.run(table_names(temporary_dsn))
        assert upgraded_tables >= AUTH_TABLES
        assert upgraded_tables - pre_auth_tables == AUTH_TABLES
        assert {
            "acknowledged_by_user_id",
            "resolved_by_user_id",
        } <= table_columns(temporary_dsn, "alerts")
        assert "actor_user_id" in table_columns(temporary_dsn, "alert_transitions")
        after_upgrade = legacy_alert_values(temporary_dsn, alert_id, transition_id)
        assert after_upgrade == before
        assert authenticated_alert_columns(temporary_dsn, alert_id, transition_id) == {
            "acknowledged_by_user_id": None,
            "resolved_by_user_id": None,
            "actor_user_id": None,
        }

        command.downgrade(alembic_config, ALERTS_REVISION)
        downgraded_tables = asyncio.run(table_names(temporary_dsn))
        assert not (AUTH_TABLES & downgraded_tables)
        assert not (
            {"acknowledged_by_user_id", "resolved_by_user_id"}
            & table_columns(temporary_dsn, "alerts")
        )
        assert "actor_user_id" not in table_columns(temporary_dsn, "alert_transitions")
        assert legacy_alert_values(temporary_dsn, alert_id, transition_id) == before

        command.upgrade(alembic_config, AUTH_REVISION)
        assert asyncio.run(table_names(temporary_dsn)) >= AUTH_TABLES
        assert legacy_alert_values(temporary_dsn, alert_id, transition_id) == before
    finally:
        if previous_database_url is None:
            os.environ.pop("DATABASE_URL", None)
        else:
            os.environ["DATABASE_URL"] = previous_database_url
        get_settings.cache_clear()
        asyncio.run(drop_database(maintenance_dsn, temporary_name))


def test_dlq_registry_migration_upgrade_downgrade_reupgrade() -> None:
    configured_url = make_url(get_settings().database_url.get_secret_value())
    maintenance_dsn = dsn(admin_url(configured_url))
    temporary_name = f"fleetpulse_dlq_migration_{uuid4().hex[:12]}"
    temporary_url = configured_url.set(database=temporary_name)
    temporary_dsn = dsn(temporary_url)
    temporary_database_url = temporary_url.render_as_string(hide_password=False)

    previous_database_url = os.environ.get("DATABASE_URL")
    alembic_config = Config(str(PROJECT_ROOT / "alembic.ini"))
    alembic_config.set_main_option("script_location", str(PROJECT_ROOT / "alembic"))

    asyncio.run(create_database(maintenance_dsn, temporary_name))
    os.environ["DATABASE_URL"] = temporary_database_url
    get_settings.cache_clear()

    try:
        command.upgrade(alembic_config, AUTH_REVISION)
        auth_tables = asyncio.run(table_names(temporary_dsn))
        assert not (DLQ_TABLES & auth_tables)
        registration = asyncio.run(seed_vehicle(temporary_dsn))

        command.upgrade(alembic_config, DLQ_REVISION)
        base_tables = asyncio.run(table_names(temporary_dsn))
        assert base_tables >= DLQ_TABLES
        assert asyncio.run(vehicle_exists(temporary_dsn, registration))
        base_columns = asyncio.run(column_map(temporary_dsn))
        assert "attempts" not in base_columns["dlq_messages"]
        assert "failure_count" not in base_columns["dlq_messages"]
        assert "last_failure_at" not in base_columns["dlq_messages"]
        assert "correlation_id" not in base_columns["dlq_replays"]
        legacy_id = seed_legacy_dlq_message(temporary_dsn)

        command.upgrade(alembic_config, DLQ_METADATA_REVISION)
        upgraded_tables = asyncio.run(table_names(temporary_dsn))
        assert upgraded_tables == base_tables
        assert asyncio.run(vehicle_exists(temporary_dsn, registration))
        dlq_columns = asyncio.run(column_map(temporary_dsn))
        assert {
            "consumer_group",
            "original_topic",
            "original_partition",
            "original_offset",
            "failure_category",
            "payload_stored",
            "status",
        } <= set(dlq_columns["dlq_messages"])
        assert {
            "attempts",
            "failure_count",
            "last_failure_at",
        } <= set(dlq_columns["dlq_messages"])
        assert {
            "message_id",
            "idempotency_key",
            "status",
            "attempts",
            "locked_by",
            "cancel_requested",
            "correlation_id",
        } <= set(dlq_columns["dlq_replays"])
        # The additive migration backfills an existing row instead of dropping
        # it: the first failure time is the original quarantine time.
        backfilled = dlq_metadata(temporary_dsn, legacy_id)
        assert backfilled["attempts"] == 1
        assert backfilled["failure_count"] == 1
        assert backfilled["last_failure_at"] == backfilled["quarantined_at"]

        command.downgrade(alembic_config, DLQ_REVISION)
        downgraded_columns = asyncio.run(column_map(temporary_dsn))
        assert "attempts" not in downgraded_columns["dlq_messages"]
        assert "failure_count" not in downgraded_columns["dlq_messages"]
        assert "last_failure_at" not in downgraded_columns["dlq_messages"]
        assert "correlation_id" not in downgraded_columns["dlq_replays"]
        assert dlq_message_exists(temporary_dsn, legacy_id)

        command.upgrade(alembic_config, DLQ_METADATA_REVISION)
        reupgraded_tables = asyncio.run(table_names(temporary_dsn))
        assert reupgraded_tables == upgraded_tables
        assert asyncio.run(vehicle_exists(temporary_dsn, registration))
        assert dlq_metadata(temporary_dsn, legacy_id)["attempts"] == 1

        command.downgrade(alembic_config, AUTH_REVISION)
        fully_downgraded_tables = asyncio.run(table_names(temporary_dsn))
        assert not (DLQ_TABLES & fully_downgraded_tables)
        assert reupgraded_tables - fully_downgraded_tables == DLQ_TABLES
        assert asyncio.run(vehicle_exists(temporary_dsn, registration))

        command.upgrade(alembic_config, "head")
        fresh_head_tables = asyncio.run(table_names(temporary_dsn))
        # Later revisions only add tables (retention, event time, device
        # identity, idempotency, intelligence); none is lost.
        assert fresh_head_tables == (
            reupgraded_tables
            | RETENTION_TABLES
            | EVENT_TIME_TABLES
            | DEVICE_IDENTITY_TABLES
            | IDEMPOTENCY_TABLES
            | INTELLIGENCE_TABLES
            | ORGANIZATION_TABLES
            | FLEET_TABLES
            | NOTIFICATION_TABLES
            | ANALYTICS_TABLES
        )
        assert asyncio.run(vehicle_exists(temporary_dsn, registration))
    finally:
        if previous_database_url is None:
            os.environ.pop("DATABASE_URL", None)
        else:
            os.environ["DATABASE_URL"] = previous_database_url
        get_settings.cache_clear()
        asyncio.run(drop_database(maintenance_dsn, temporary_name))


async def constraint_names(database_dsn: str, table: str) -> set[str]:
    connection = await asyncpg.connect(database_dsn)
    try:
        rows = await connection.fetch(
            "SELECT conname FROM pg_constraint WHERE conrelid = $1::regclass", table
        )
    finally:
        await connection.close()
    return {str(row["conname"]) for row in rows}


async def index_names(database_dsn: str, table: str) -> set[str]:
    connection = await asyncpg.connect(database_dsn)
    try:
        rows = await connection.fetch(
            "SELECT indexname FROM pg_indexes WHERE tablename = $1", table
        )
    finally:
        await connection.close()
    return {str(row["indexname"]) for row in rows}


def seed_lifecycle_rows(database_dsn: str) -> dict[str, UUID]:
    """Rows of every table the lineage/retention revisions touch."""
    ids = {name: uuid4() for name in ("vehicle", "event", "message", "replay", "job", "alert")}

    async def _seed() -> None:
        connection = await asyncpg.connect(database_dsn)
        try:
            await connection.execute(
                "INSERT INTO vehicles (id, registration_number, vehicle_type, status) "
                "VALUES ($1, $2, 'van', 'active')",
                ids["vehicle"],
                f"LIFE-{ids['vehicle'].hex[:8]}",
            )
            await connection.execute(
                "INSERT INTO gps_telemetry (event_id, vehicle_id, latitude, longitude, "
                "speed_kmh, recorded_at) VALUES ($1, $2, 1, 1, 1, now() - interval '1 day')",
                ids["event"],
                ids["vehicle"],
            )
            await connection.execute(
                "INSERT INTO dlq_messages (id, consumer, consumer_group, original_topic, "
                "original_partition, original_offset, failure_category, error_type, "
                "error_message, payload_size, status, replay_count, quarantined_at) "
                "VALUES ($1, 'gps', 'lifecycle-group', 'gps.events', 0, 7, 'handler', "
                "'handler_error', 'seeded', 0, 'replayed', 1, now())",
                ids["message"],
            )
            await connection.execute(
                "INSERT INTO dlq_replays (id, message_id, idempotency_key, status, "
                "target_topic, attempts, max_attempts, cancel_requested) "
                "VALUES ($1, $2, 'lifecycle-key-1', 'completed', 'gps.events', 1, 5, false)",
                ids["replay"],
                ids["message"],
            )
            await connection.execute(
                "INSERT INTO replay_jobs (id, kind, status, scope_key, batch_size, "
                "batches_done, events_scanned, events_applied, events_unchanged, "
                "events_stale, events_rejected, attempts, cancel_requested) "
                "VALUES ($1, 'rebuild', 'completed', 'lifecycle', 100, 0, 0, 0, 0, 0, 0, "
                "1, false)",
                ids["job"],
            )
            await connection.execute(
                "INSERT INTO alerts (id, type, severity, status, vehicle_id, dedupe_key, "
                "title, message, details, occurred_at, acknowledged_at, resolved_at) "
                "VALUES ($1, 'VEHICLE_INACTIVE', 'warning', 'resolved', $2, $3, 't', 'm', "
                "'{}'::jsonb, now(), now(), now())",
                ids["alert"],
                ids["vehicle"],
                f"lifecycle-{ids['alert'].hex}",
            )
        finally:
            await connection.close()

    asyncio.run(_seed())
    return ids


def lifecycle_rows_present(database_dsn: str, ids: dict[str, UUID]) -> bool:
    async def _read() -> bool:
        connection = await asyncpg.connect(database_dsn)
        try:
            checks = (
                ("gps_telemetry", "event_id", ids["event"]),
                ("dlq_messages", "id", ids["message"]),
                ("dlq_replays", "id", ids["replay"]),
                ("replay_jobs", "id", ids["job"]),
                ("alerts", "id", ids["alert"]),
            )
            for table, column, value in checks:
                row = await connection.fetchrow(
                    f"SELECT 1 FROM {table} WHERE {column} = $1",
                    value,
                )
                if row is None:
                    return False
            return True
        finally:
            await connection.close()

    return asyncio.run(_read())


def test_lineage_and_retention_migrations_upgrade_downgrade_reupgrade() -> None:
    configured_url = make_url(get_settings().database_url.get_secret_value())
    maintenance_dsn = dsn(admin_url(configured_url))
    temporary_name = f"fleetpulse_lifecycle_{uuid4().hex[:12]}"
    temporary_url = configured_url.set(database=temporary_name)
    temporary_dsn = dsn(temporary_url)
    temporary_database_url = temporary_url.render_as_string(hide_password=False)

    previous_database_url = os.environ.get("DATABASE_URL")
    alembic_config = Config(str(PROJECT_ROOT / "alembic.ini"))
    alembic_config.set_main_option("script_location", str(PROJECT_ROOT / "alembic"))

    asyncio.run(create_database(maintenance_dsn, temporary_name))
    os.environ["DATABASE_URL"] = temporary_database_url
    get_settings.cache_clear()

    try:
        command.upgrade(alembic_config, DLQ_METADATA_REVISION)
        doubled = "ck_dlq_messages_ck_dlq_messages_attempts_positive"
        assert doubled in asyncio.run(constraint_names(temporary_dsn, "dlq_messages"))
        ids = seed_lifecycle_rows(temporary_dsn)
        before_tables = asyncio.run(table_names(temporary_dsn))

        command.upgrade(alembic_config, LINEAGE_REVISION)
        columns = asyncio.run(column_map(temporary_dsn))
        assert {"replay_of_message_id", "replay_id", "trace_parent"} <= set(columns["dlq_messages"])
        assert "trace_parent" in columns["dlq_replays"]
        assert "trace_parent" in columns["replay_jobs"]
        dlq_constraints = asyncio.run(constraint_names(temporary_dsn, "dlq_messages"))
        assert doubled not in dlq_constraints
        assert {
            "ck_dlq_messages_attempts_positive",
            "ck_dlq_messages_payload_and_error_valid",
            "fk_dlq_messages_replay_id_dlq_replays",
            "fk_dlq_messages_replay_of_message_id_dlq_messages",
        } <= dlq_constraints
        assert "ck_dlq_replays_publishing_has_lease" in asyncio.run(
            constraint_names(temporary_dsn, "dlq_replays")
        )
        assert lifecycle_rows_present(temporary_dsn, ids)

        command.upgrade(alembic_config, RETENTION_REVISION)
        head_tables = asyncio.run(table_names(temporary_dsn))
        assert head_tables == before_tables | RETENTION_TABLES
        assert "ix_alerts_resolved_retention" in asyncio.run(index_names(temporary_dsn, "alerts"))
        assert "uq_retention_runs_active" in asyncio.run(
            index_names(temporary_dsn, "retention_runs")
        )
        assert lifecycle_rows_present(temporary_dsn, ids)

        # Downgrade both revisions: the added objects go, every row stays, and
        # the constraint names are restored exactly as the older revision made them.
        command.downgrade(alembic_config, DLQ_METADATA_REVISION)
        assert asyncio.run(table_names(temporary_dsn)) == before_tables
        downgraded = asyncio.run(column_map(temporary_dsn))
        assert "replay_id" not in downgraded["dlq_messages"]
        assert "trace_parent" not in downgraded["replay_jobs"]
        assert doubled in asyncio.run(constraint_names(temporary_dsn, "dlq_messages"))
        assert "ix_alerts_resolved_retention" not in asyncio.run(
            index_names(temporary_dsn, "alerts")
        )
        assert lifecycle_rows_present(temporary_dsn, ids)

        command.upgrade(alembic_config, "head")
        # RETENTION_REVISION was the head when this test was written; later
        # revisions are additive (event time, device identity, idempotency and
        # intelligence add tables).
        assert asyncio.run(table_names(temporary_dsn)) == (
            head_tables
            | EVENT_TIME_TABLES
            | DEVICE_IDENTITY_TABLES
            | IDEMPOTENCY_TABLES
            | INTELLIGENCE_TABLES
            | ORGANIZATION_TABLES
            | FLEET_TABLES
            | NOTIFICATION_TABLES
            | ANALYTICS_TABLES
        )
        assert doubled not in asyncio.run(constraint_names(temporary_dsn, "dlq_messages"))
        assert lifecycle_rows_present(temporary_dsn, ids)
    finally:
        if previous_database_url is None:
            os.environ.pop("DATABASE_URL", None)
        else:
            os.environ["DATABASE_URL"] = previous_database_url
        get_settings.cache_clear()
        asyncio.run(drop_database(maintenance_dsn, temporary_name))


def test_bootstrap_provisions_one_admin_in_a_fresh_database() -> None:
    """A fresh database gets one admin, and a second start is a no-op."""
    configured_url = make_url(get_settings().database_url.get_secret_value())
    maintenance_dsn = dsn(admin_url(configured_url))
    temporary_name = f"fleetpulse_bootstrap_{uuid4().hex[:12]}"
    temporary_url = configured_url.set(database=temporary_name)
    temporary_database_url = temporary_url.render_as_string(hide_password=False)

    previous_database_url = os.environ.get("DATABASE_URL")
    alembic_config = Config(str(PROJECT_ROOT / "alembic.ini"))
    alembic_config.set_main_option("script_location", str(PROJECT_ROOT / "alembic"))

    asyncio.run(create_database(maintenance_dsn, temporary_name))
    os.environ["DATABASE_URL"] = temporary_database_url
    get_settings.cache_clear()

    email = f"bootstrap-{uuid4().hex[:8]}@example.test"
    try:
        command.upgrade(alembic_config, "head")
        settings = get_settings().model_copy(
            update={
                "auth_bootstrap_admin_email": email,
                "auth_bootstrap_admin_password": SecretStr("bootstrap-password-123"),
            }
        )

        async def _run() -> None:
            engine = create_engine(settings)
            factory = create_session_factory(engine)
            try:
                async with factory() as session:
                    users = await session.scalar(select(func.count()).select_from(User))
                    assert int(users or 0) == 0

                await bootstrap_administrator(factory, settings)
                async with factory() as session:
                    created = list((await session.execute(select(User))).scalars())
                    assert len(created) == 1
                    assert created[0].email == email
                    assert created[0].role_names == (Role.FLEET_ADMIN,)
                    assert created[0].is_active is True

                # Startup is idempotent: an existing account is never overwritten.
                await bootstrap_administrator(factory, settings)
                async with factory() as session:
                    users = await session.scalar(select(func.count()).select_from(User))
                    assert int(users or 0) == 1
            finally:
                await engine.dispose()

        asyncio.run(_run())
    finally:
        if previous_database_url is None:
            os.environ.pop("DATABASE_URL", None)
        else:
            os.environ["DATABASE_URL"] = previous_database_url
        get_settings.cache_clear()
        asyncio.run(drop_database(maintenance_dsn, temporary_name))


async def _device_credential_checks(database_dsn: str, registration: str) -> dict[str, object]:
    """Exercise the new table's constraints with raw SQL; return observations."""
    connection = await asyncpg.connect(database_dsn)
    observed: dict[str, object] = {}
    try:
        vehicle_id = await connection.fetchval(
            "SELECT id FROM vehicles WHERE registration_number = $1", registration
        )
        insert = """
            INSERT INTO device_credentials (id, vehicle_id, key_id, secret_hash, expires_at)
            VALUES ($1, $2, $3, $4, now() + $5)
        """
        await connection.execute(
            insert, uuid4(), vehicle_id, "00112233445566aa", "a" * 64, timedelta(days=1)
        )
        for label, args in {
            "duplicate_key_id": ("00112233445566aa", "b" * 64, timedelta(days=1)),
            "short_hash": ("00112233445566bb", "c" * 10, timedelta(days=1)),
            "expiry_not_after_creation": ("00112233445566cc", "d" * 64, timedelta(days=-1)),
        }.items():
            try:
                await connection.execute(insert, uuid4(), vehicle_id, *args)
            except asyncpg.IntegrityConstraintViolationError as exc:
                observed[label] = type(exc).__name__
            else:
                observed[label] = "accepted"
        observed["rows_before_delete"] = await connection.fetchval(
            "SELECT count(*) FROM device_credentials WHERE vehicle_id = $1", vehicle_id
        )
        await connection.execute("DELETE FROM vehicles WHERE id = $1", vehicle_id)
        observed["rows_after_vehicle_delete"] = await connection.fetchval(
            "SELECT count(*) FROM device_credentials WHERE vehicle_id = $1", vehicle_id
        )
    finally:
        await connection.close()
    return observed


def test_device_identity_migration_is_additive_and_reversible() -> None:
    configured_url = make_url(get_settings().database_url.get_secret_value())
    maintenance_dsn = dsn(admin_url(configured_url))
    temporary_name = f"fleetpulse_device_migration_{uuid4().hex[:12]}"
    temporary_url = configured_url.set(database=temporary_name)
    temporary_dsn = dsn(temporary_url)
    temporary_database_url = temporary_url.render_as_string(hide_password=False)

    previous_database_url = os.environ.get("DATABASE_URL")
    alembic_config = Config(str(PROJECT_ROOT / "alembic.ini"))
    alembic_config.set_main_option("script_location", str(PROJECT_ROOT / "alembic"))

    asyncio.run(create_database(maintenance_dsn, temporary_name))
    os.environ["DATABASE_URL"] = temporary_database_url
    get_settings.cache_clear()

    try:
        command.upgrade(alembic_config, EVENT_TIME_REVISION)
        before_tables = asyncio.run(table_names(temporary_dsn))
        before_columns = asyncio.run(column_map(temporary_dsn))
        kept = asyncio.run(seed_vehicle(temporary_dsn))

        command.upgrade(alembic_config, DEVICE_IDENTITY_REVISION)
        assert asyncio.run(table_names(temporary_dsn)) == before_tables | {"device_credentials"}
        after_columns = asyncio.run(column_map(temporary_dsn))
        assert {k: v for k, v in after_columns.items() if k != "device_credentials"} == (
            before_columns
        )
        assert asyncio.run(vehicle_exists(temporary_dsn, kept))

        doomed = asyncio.run(seed_vehicle(temporary_dsn))
        observed = asyncio.run(_device_credential_checks(temporary_dsn, doomed))
        assert observed == {
            "duplicate_key_id": "UniqueViolationError",
            "short_hash": "CheckViolationError",
            "expiry_not_after_creation": "CheckViolationError",
            "rows_before_delete": 1,
            "rows_after_vehicle_delete": 0,
        }

        command.downgrade(alembic_config, EVENT_TIME_REVISION)
        assert asyncio.run(table_names(temporary_dsn)) == before_tables
        assert asyncio.run(column_map(temporary_dsn)) == before_columns
        assert asyncio.run(vehicle_exists(temporary_dsn, kept))

        command.upgrade(alembic_config, "head")
        assert "device_credentials" in asyncio.run(table_names(temporary_dsn))
        assert asyncio.run(vehicle_exists(temporary_dsn, kept))
    finally:
        if previous_database_url is None:
            os.environ.pop("DATABASE_URL", None)
        else:
            os.environ["DATABASE_URL"] = previous_database_url
        get_settings.cache_clear()
        asyncio.run(drop_database(maintenance_dsn, temporary_name))


async def _idempotency_checks(database_dsn: str) -> dict[str, object]:
    connection = await asyncpg.connect(database_dsn)
    observed: dict[str, object] = {}
    insert = (
        "INSERT INTO idempotency_keys (scope, key, request_hash, resource_type, resource_id, "
        "status_code, expires_at) VALUES ($1, $2, $3, 'geofence', $4, 201, $5)"
    )
    later = datetime.now(UTC) + timedelta(days=1)
    earlier = datetime.now(UTC) - timedelta(days=1)
    try:
        await connection.execute(insert, "s", "k", "a" * 64, uuid4(), later)
        for name, args in {
            "duplicate_scope_and_key": ("s", "k", "b" * 64, uuid4(), later),
            "short_hash": ("s", "k2", "short", uuid4(), later),
            "expiry_not_after_creation": ("s", "k3", "c" * 64, uuid4(), earlier),
        }.items():
            try:
                await connection.execute(insert, *args)
            except asyncpg.PostgresError as exc:
                observed[name] = type(exc).__name__
        # The same key in another caller's scope is a different key.
        await connection.execute(insert, "other-scope", "k", "d" * 64, uuid4(), later)
        observed["rows"] = await connection.fetchval("SELECT count(*) FROM idempotency_keys")
    finally:
        await connection.close()
    return observed


def test_idempotency_migration_is_additive_and_reversible() -> None:
    configured_url = make_url(get_settings().database_url.get_secret_value())
    maintenance_dsn = dsn(admin_url(configured_url))
    temporary_name = f"fleetpulse_idempotency_migration_{uuid4().hex[:12]}"
    temporary_url = configured_url.set(database=temporary_name)
    temporary_dsn = dsn(temporary_url)
    temporary_database_url = temporary_url.render_as_string(hide_password=False)

    previous_database_url = os.environ.get("DATABASE_URL")
    alembic_config = Config(str(PROJECT_ROOT / "alembic.ini"))
    alembic_config.set_main_option("script_location", str(PROJECT_ROOT / "alembic"))

    asyncio.run(create_database(maintenance_dsn, temporary_name))
    os.environ["DATABASE_URL"] = temporary_database_url
    get_settings.cache_clear()

    try:
        command.upgrade(alembic_config, DEVICE_IDENTITY_REVISION)
        before_tables = asyncio.run(table_names(temporary_dsn))
        before_columns = asyncio.run(column_map(temporary_dsn))
        kept = asyncio.run(seed_vehicle(temporary_dsn))

        command.upgrade(alembic_config, IDEMPOTENCY_REVISION)
        assert asyncio.run(table_names(temporary_dsn)) == before_tables | IDEMPOTENCY_TABLES
        after_columns = asyncio.run(column_map(temporary_dsn))
        assert {k: v for k, v in after_columns.items() if k not in IDEMPOTENCY_TABLES} == (
            before_columns
        )
        assert asyncio.run(_idempotency_checks(temporary_dsn)) == {
            "duplicate_scope_and_key": "UniqueViolationError",
            "short_hash": "CheckViolationError",
            "expiry_not_after_creation": "CheckViolationError",
            "rows": 2,
        }

        command.downgrade(alembic_config, DEVICE_IDENTITY_REVISION)
        assert asyncio.run(table_names(temporary_dsn)) == before_tables
        assert asyncio.run(column_map(temporary_dsn)) == before_columns
        assert asyncio.run(vehicle_exists(temporary_dsn, kept))

        command.upgrade(alembic_config, "head")
        assert "idempotency_keys" in asyncio.run(table_names(temporary_dsn))
        assert asyncio.run(vehicle_exists(temporary_dsn, kept))
    finally:
        if previous_database_url is None:
            os.environ.pop("DATABASE_URL", None)
        else:
            os.environ["DATABASE_URL"] = previous_database_url
        get_settings.cache_clear()
        asyncio.run(drop_database(maintenance_dsn, temporary_name))


async def _seed_shipments(database_dsn: str) -> dict[str, UUID]:
    """One delivered and one in-transit shipment, plus an alert, before upgrading."""
    connection = await asyncpg.connect(database_dsn)
    ids = {"delivered": uuid4(), "in_transit": uuid4(), "vehicle": uuid4()}
    try:
        await connection.execute(
            "INSERT INTO vehicles (id, registration_number, vehicle_type, status) "
            "VALUES ($1, $2, 'van', 'active')",
            ids["vehicle"],
            f"MIG-{ids['vehicle'].hex[:8]}",
        )
        for name in ("delivered", "in_transit"):
            await connection.execute(
                "INSERT INTO shipments (id, reference, origin, destination, status) "
                "VALUES ($1, $2, $3::jsonb, $3::jsonb, $4)",
                ids[name],
                f"MIG-{ids[name].hex[:8]}",
                '{"name": "x", "latitude": 1.0, "longitude": 2.0}',
                name,
            )
    finally:
        await connection.close()
    return ids


async def _intelligence_checks(database_dsn: str, ids: dict[str, UUID]) -> dict[str, object]:
    connection = await asyncpg.connect(database_dsn)
    observed: dict[str, object] = {}
    try:
        delivered_at = await connection.fetchval(
            "SELECT delivered_at FROM shipments WHERE id = $1", ids["delivered"]
        )
        observed["backfilled_delivered_at"] = delivered_at is not None
        observed["in_transit_delivered_at"] = await connection.fetchval(
            "SELECT delivered_at FROM shipments WHERE id = $1", ids["in_transit"]
        )
        later = datetime.now(UTC)
        try:
            await connection.execute(
                "UPDATE shipments SET earliest_delivery_at = $2, latest_delivery_at = $3 "
                "WHERE id = $1",
                ids["in_transit"],
                later,
                later - timedelta(hours=1),
            )
        except asyncpg.PostgresError as exc:
            observed["inverted_window"] = type(exc).__name__
        # New alert types are accepted; one unresolved delay alert per shipment.
        insert_alert = (
            "INSERT INTO alerts (id, type, severity, vehicle_id, shipment_id, dedupe_key, "
            "title, message, occurred_at, details) VALUES ($1, $2, 'warning', $3, $4, $5, "
            "'t', 'm', now(), '{}'::jsonb)"
        )
        await connection.execute(
            insert_alert, uuid4(), "SHIPMENT_DELAY", ids["vehicle"], ids["in_transit"], "d1"
        )
        try:
            await connection.execute(
                insert_alert, uuid4(), "SHIPMENT_DELAY", ids["vehicle"], ids["in_transit"], "d2"
            )
        except asyncpg.PostgresError as exc:
            observed["second_open_delay_alert"] = type(exc).__name__
        try:
            await connection.execute(
                insert_alert, uuid4(), "NOT_A_TYPE", ids["vehicle"], ids["in_transit"], "d3"
            )
        except asyncpg.PostgresError as exc:
            observed["unknown_alert_type"] = type(exc).__name__
        # Only one active trip per vehicle.
        insert_trip = (
            "INSERT INTO vehicle_trips (id, vehicle_id, status, started_at, start_latitude, "
            "start_longitude, distance_m) VALUES ($1, $2, 'active', now(), 0, 0, 0)"
        )
        await connection.execute(insert_trip, uuid4(), ids["vehicle"])
        try:
            await connection.execute(insert_trip, uuid4(), ids["vehicle"])
        except asyncpg.PostgresError as exc:
            observed["second_active_trip"] = type(exc).__name__
        try:
            await connection.execute(
                "INSERT INTO intelligence_events (id, event_type, schema_version, dedupe_key, "
                "occurred_at) VALUES ($1, 'x', '1', 'same', now()), ($2, 'x', '1', 'same', now())",
                uuid4(),
                uuid4(),
            )
        except asyncpg.PostgresError as exc:
            observed["duplicate_event_dedupe_key"] = type(exc).__name__
    finally:
        await connection.close()
    return observed


async def _delete_new_type_alerts(database_dsn: str) -> None:
    connection = await asyncpg.connect(database_dsn)
    try:
        await connection.execute(
            "DELETE FROM alerts WHERE type IN ('SHIPMENT_DELAY', 'PROLONGED_STOP')"
        )
    finally:
        await connection.close()


def test_intelligence_migration_is_additive_guarded_and_reversible() -> None:
    configured_url = make_url(get_settings().database_url.get_secret_value())
    maintenance_dsn = dsn(admin_url(configured_url))
    temporary_name = f"fleetpulse_intelligence_migration_{uuid4().hex[:12]}"
    temporary_url = configured_url.set(database=temporary_name)
    temporary_dsn = dsn(temporary_url)

    previous_database_url = os.environ.get("DATABASE_URL")
    alembic_config = Config(str(PROJECT_ROOT / "alembic.ini"))
    alembic_config.set_main_option("script_location", str(PROJECT_ROOT / "alembic"))

    asyncio.run(create_database(maintenance_dsn, temporary_name))
    os.environ["DATABASE_URL"] = temporary_url.render_as_string(hide_password=False)
    get_settings.cache_clear()

    try:
        command.upgrade(alembic_config, IDEMPOTENCY_REVISION)
        before_tables = asyncio.run(table_names(temporary_dsn))
        before_columns = asyncio.run(column_map(temporary_dsn))
        ids = asyncio.run(_seed_shipments(temporary_dsn))

        command.upgrade(alembic_config, INTELLIGENCE_REVISION)
        assert asyncio.run(table_names(temporary_dsn)) == before_tables | INTELLIGENCE_TABLES
        after_columns = asyncio.run(column_map(temporary_dsn))
        assert after_columns["shipments"] == before_columns["shipments"] + SHIPMENT_WINDOW_COLUMNS
        assert {
            name: columns
            for name, columns in after_columns.items()
            if name not in INTELLIGENCE_TABLES and name != "shipments"
        } == {name: columns for name, columns in before_columns.items() if name != "shipments"}
        assert asyncio.run(_intelligence_checks(temporary_dsn, ids)) == {
            "backfilled_delivered_at": True,
            "in_transit_delivered_at": None,
            "inverted_window": "CheckViolationError",
            "second_open_delay_alert": "UniqueViolationError",
            "unknown_alert_type": "CheckViolationError",
            "second_active_trip": "UniqueViolationError",
            "duplicate_event_dedupe_key": "UniqueViolationError",
        }

        # The old schema cannot hold the new alert types: refuse, delete nothing.
        with pytest.raises(RuntimeError, match="refusing to downgrade"):
            command.downgrade(alembic_config, IDEMPOTENCY_REVISION)
        assert asyncio.run(table_names(temporary_dsn)) >= INTELLIGENCE_TABLES

        asyncio.run(_delete_new_type_alerts(temporary_dsn))
        command.downgrade(alembic_config, IDEMPOTENCY_REVISION)
        assert asyncio.run(table_names(temporary_dsn)) == before_tables
        assert asyncio.run(column_map(temporary_dsn)) == before_columns

        command.upgrade(alembic_config, "head")
        assert asyncio.run(table_names(temporary_dsn)) >= INTELLIGENCE_TABLES
    finally:
        if previous_database_url is None:
            os.environ.pop("DATABASE_URL", None)
        else:
            os.environ["DATABASE_URL"] = previous_database_url
        get_settings.cache_clear()
        asyncio.run(drop_database(maintenance_dsn, temporary_name))


async def _schema_drift(url: str) -> list[object]:
    """Autogenerate's diff between the models and the database (asyncpg via run_sync)."""
    from alembic.autogenerate import compare_metadata
    from alembic.runtime.migration import MigrationContext
    from sqlalchemy.ext.asyncio import create_async_engine

    from app.models import Base

    def compare(connection: object) -> list[object]:
        context = MigrationContext.configure(connection, opts={"compare_type": True})  # type: ignore[arg-type]
        return list(compare_metadata(context, Base.metadata))

    engine = create_async_engine(url)
    try:
        async with engine.connect() as connection:
            return await connection.run_sync(compare)
    finally:
        await engine.dispose()


def test_the_intelligence_models_match_the_migrated_schema() -> None:
    """Models and migrations of the M5 tables must not drift apart."""
    configured_url = make_url(get_settings().database_url.get_secret_value())
    maintenance_dsn = dsn(admin_url(configured_url))
    temporary_name = f"fleetpulse_drift_{uuid4().hex[:12]}"
    temporary_url = configured_url.set(database=temporary_name)

    previous_database_url = os.environ.get("DATABASE_URL")
    alembic_config = Config(str(PROJECT_ROOT / "alembic.ini"))
    alembic_config.set_main_option("script_location", str(PROJECT_ROOT / "alembic"))
    asyncio.run(create_database(maintenance_dsn, temporary_name))
    os.environ["DATABASE_URL"] = temporary_url.render_as_string(hide_password=False)
    get_settings.cache_clear()
    try:
        command.upgrade(alembic_config, "head")
        drift = asyncio.run(
            _schema_drift(
                temporary_url.set(drivername="postgresql+asyncpg").render_as_string(
                    hide_password=False
                )
            )
        )
    finally:
        if previous_database_url is None:
            os.environ.pop("DATABASE_URL", None)
        else:
            os.environ["DATABASE_URL"] = previous_database_url
        get_settings.cache_clear()
        asyncio.run(drop_database(maintenance_dsn, temporary_name))

    touched = INTELLIGENCE_TABLES | {"shipments", "alerts"}

    def concerns_m5(item: object) -> bool:
        return any(name in repr(item) for name in touched)

    assert [item for item in drift if concerns_m5(item)] == []
