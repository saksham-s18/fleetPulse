"""Migrations of the multi-tenant milestone against populated databases."""

import asyncio
import os
from collections.abc import Iterator
from dataclasses import dataclass
from typing import Any
from uuid import UUID, uuid4

import asyncpg
import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy.engine import make_url

from app.core.config import get_settings
from app.security.tenancy import DEFAULT_ORGANIZATION_ID
from tests.integration.test_migrations import (
    FLEET_TABLES,
    INTELLIGENCE_REVISION,
    ORGANIZATION_TABLES,
    PROJECT_ROOT,
    _schema_drift,
    admin_url,
    column_map,
    create_database,
    drop_database,
    dsn,
    table_names,
)

pytestmark = pytest.mark.integration

ORGANIZATIONS_REVISION = "e1a5c7d93f20"
FLEET_REVISION = "f2b6d8e04a31"
SCOPED_TABLES = {
    "vehicles",
    "drivers",
    "shipments",
    "vehicle_assignments",
    "routes",
    "geofences",
    "alerts",
    "device_credentials",
}


@dataclass
class TemporaryDatabase:
    dsn: str
    async_url: str
    config: Config

    def upgrade(self, revision: str) -> None:
        command.upgrade(self.config, revision)

    def downgrade(self, revision: str) -> None:
        command.downgrade(self.config, revision)

    def run(self, *statements: tuple[Any, ...]) -> list[Any]:
        """Execute ``(sql, *args)`` one after another; returns each one's rows."""

        async def execute() -> list[Any]:
            connection = await asyncpg.connect(self.dsn)
            try:
                return [await connection.fetch(sql, *args) for sql, *args in statements]
            finally:
                await connection.close()

        return asyncio.run(execute())

    def value(self, sql: str, *args: Any) -> Any:
        return self.run((sql, *args))[0][0][0]

    def tables(self) -> set[str]:
        return asyncio.run(table_names(self.dsn))

    def columns(self) -> dict[str, list[str]]:
        return asyncio.run(column_map(self.dsn))


@pytest.fixture
def database() -> Iterator[TemporaryDatabase]:
    configured = make_url(get_settings().database_url.get_secret_value())
    maintenance = dsn(admin_url(configured))
    name = f"fleetpulse_tenancy_{uuid4().hex[:12]}"
    url = configured.set(database=name)
    config = Config(str(PROJECT_ROOT / "alembic.ini"))
    config.set_main_option("script_location", str(PROJECT_ROOT / "alembic"))
    previous = os.environ.get("DATABASE_URL")
    asyncio.run(create_database(maintenance, name))
    os.environ["DATABASE_URL"] = url.render_as_string(hide_password=False)
    get_settings.cache_clear()
    try:
        yield TemporaryDatabase(
            dsn(url),
            url.set(drivername="postgresql+asyncpg").render_as_string(hide_password=False),
            config,
        )
    finally:
        if previous is None:
            os.environ.pop("DATABASE_URL", None)
        else:
            os.environ["DATABASE_URL"] = previous
        get_settings.cache_clear()
        asyncio.run(drop_database(maintenance, name))


def _legacy_fleet(database: TemporaryDatabase) -> dict[str, UUID]:
    """One of everything as the previous release stored it."""
    ids = {
        name: uuid4()
        for name in ("vehicle", "driver", "shipment", "assignment", "user", "credential", "audit")
    }
    place = '{"name": "Hub", "latitude": 1, "longitude": 2}'
    database.run(
        (
            "INSERT INTO vehicles (id, registration_number, vehicle_type, status, device_id) "
            "VALUES ($1, 'LEGACY-1', 'van', 'active', 'dev-1')",
            ids["vehicle"],
        ),
        (
            "INSERT INTO drivers (id, full_name, phone, license_number, status) "
            "VALUES ($1, 'Legacy Driver', '+491', 'LIC-1', 'active')",
            ids["driver"],
        ),
        (
            "INSERT INTO shipments (id, reference, origin, destination, status) "
            "VALUES ($1, 'REF-1', $2::jsonb, $2::jsonb, 'assigned')",
            ids["shipment"],
            place,
        ),
        (
            "INSERT INTO vehicle_assignments (id, vehicle_id, driver_id, shipment_id, assigned_at)"
            " VALUES ($1, $2, $3, $4, now())",
            ids["assignment"],
            ids["vehicle"],
            ids["driver"],
            ids["shipment"],
        ),
        (
            "INSERT INTO users (id, email, password_hash, is_active, token_version) "
            "VALUES ($1, 'legacy@example.test', 'x', true, 0)",
            ids["user"],
        ),
        (
            "INSERT INTO device_credentials (id, vehicle_id, key_id, secret_hash, expires_at) "
            "VALUES ($1, $2, $3, $4, now() + interval '1 day')",
            ids["credential"],
            ids["vehicle"],
            uuid4().hex[:16],
            "a" * 64,
        ),
        (
            "INSERT INTO audit_events (id, action, resource_type, outcome, details) "
            "VALUES ($1, 'vehicle.create', 'vehicle', 'success', '{}'::jsonb)",
            ids["audit"],
        ),
    )
    return ids


def test_organizations_migration_keeps_every_row_and_assigns_the_default_owner(
    database: TemporaryDatabase,
) -> None:
    database.upgrade(INTELLIGENCE_REVISION)
    before_tables, before_columns = database.tables(), database.columns()
    ids = _legacy_fleet(database)
    # M1 deliberately leaves one telemetry check to a remediation command.
    unvalidated = "SELECT count(*) FROM pg_constraint WHERE NOT convalidated"
    left_by_m1 = database.value(unvalidated)

    database.upgrade(ORGANIZATIONS_REVISION)
    assert database.tables() == before_tables | ORGANIZATION_TABLES
    for table, columns in database.columns().items():
        if table not in ORGANIZATION_TABLES:
            added = set(columns) - set(before_columns[table])
            expected = {"organization_id"} if table in SCOPED_TABLES | {"audit_events"} else set()
            assert added == expected, table
    assert database.value("SELECT slug FROM organizations") == "default"
    for table, key in (
        ("vehicles", "vehicle"),
        ("drivers", "driver"),
        ("shipments", "shipment"),
        ("vehicle_assignments", "assignment"),
        ("device_credentials", "credential"),
    ):
        owner = database.value(f"SELECT organization_id FROM {table} WHERE id = $1", ids[key])
        assert owner == DEFAULT_ORGANIZATION_ID, table
    assert (
        database.value("SELECT organization_id FROM audit_events WHERE id = $1", ids["audit"])
        is None
    )
    assert database.value(unvalidated) == left_by_m1

    # The previous release, unaware of the column, can still write during a rollout.
    database.run(
        (
            "INSERT INTO vehicles (id, registration_number, vehicle_type, status) "
            "VALUES ($1, 'OLD-POD', 'van', 'active')",
            uuid4(),
        )
    )

    database.downgrade(INTELLIGENCE_REVISION)
    assert database.tables() == before_tables
    assert database.columns() == before_columns
    assert database.value("SELECT count(*) FROM vehicles") == 2
    assert database.value("SELECT count(*) FROM vehicle_assignments") == 1
    database.upgrade("head")
    assert database.value("SELECT count(*) FROM vehicles") == 2


def test_organizations_constraints_isolate_tenants(database: TemporaryDatabase) -> None:
    database.upgrade("head")
    ids = _legacy_fleet(database)
    other = uuid4()
    database.run(
        ("INSERT INTO organizations (id, name, slug) VALUES ($1, 'Other', 'other')", other)
    )

    # The same registration in another organization is fine, twice in one is not.
    insert = (
        "INSERT INTO vehicles (id, organization_id, registration_number, vehicle_type, status) "
        "VALUES ($1, $2, 'LEGACY-1', 'van', 'active')"
    )
    foreign_vehicle = uuid4()
    database.run((insert, foreign_vehicle, other))
    with pytest.raises(asyncpg.UniqueViolationError):
        database.run((insert, uuid4(), other))

    credential = (
        "INSERT INTO device_credentials "
        "(id, organization_id, vehicle_id, key_id, secret_hash, expires_at) "
        "VALUES ($1, $2, $3, $4, $5, now() + interval '1 day')"
    )
    with pytest.raises(asyncpg.ForeignKeyViolationError):
        database.run((credential, uuid4(), other, ids["vehicle"], uuid4().hex[:16], "b" * 64))
    database.run((credential, uuid4(), other, foreign_vehicle, uuid4().hex[:16], "b" * 64))
    with pytest.raises(asyncpg.ForeignKeyViolationError):
        database.run(("DELETE FROM organizations WHERE id = $1", other))


def test_downgrade_refuses_to_merge_tenants(database: TemporaryDatabase) -> None:
    database.upgrade(ORGANIZATIONS_REVISION)
    database.run(
        ("INSERT INTO organizations (id, name, slug) VALUES ($1, 'Other', 'other')", uuid4())
    )
    with pytest.raises(RuntimeError, match="merge their data"):
        database.downgrade(INTELLIGENCE_REVISION)
    assert database.tables() >= ORGANIZATION_TABLES
    assert database.value("SELECT count(*) FROM organizations") == 2


def test_fleet_migration_is_additive_and_reversible(database: TemporaryDatabase) -> None:
    database.upgrade(ORGANIZATIONS_REVISION)
    before_tables, before_columns = database.tables(), database.columns()
    ids = _legacy_fleet(database)

    database.upgrade(FLEET_REVISION)
    assert database.tables() == before_tables | FLEET_TABLES
    added = {
        table: set(columns) - set(before_columns[table])
        for table, columns in database.columns().items()
        if table in before_columns and set(columns) != set(before_columns[table])
    }
    assert added == {
        "vehicles": {"capacity_kg", "capacity_volume_m3", "fuel_type"},
        "drivers": {
            "email",
            "license_class",
            "license_issuing_country",
            "license_expires_on",
            "availability",
        },
        "device_credentials": {"device_id"},
    }
    # Existing drivers stay assignable; devices are not guessed from old data.
    driver = "SELECT availability FROM drivers WHERE id = $1"
    assert database.value(driver, ids["driver"]) == "available"
    assert database.value("SELECT device_id FROM vehicles WHERE id = $1", ids["vehicle"]) == "dev-1"
    linked = "SELECT device_id FROM device_credentials WHERE id = $1"
    assert database.value(linked, ids["credential"]) is None
    assert database.value("SELECT count(*) FROM devices") == 0

    database.downgrade(ORGANIZATIONS_REVISION)
    assert database.tables() == before_tables
    assert database.columns() == before_columns
    assert database.value("SELECT count(*) FROM device_credentials") == 1
    database.upgrade("head")


def test_fleet_downgrade_refuses_to_lose_history(database: TemporaryDatabase) -> None:
    database.upgrade(FLEET_REVISION)
    database.run(("INSERT INTO devices (id, serial_number) VALUES ($1, 'SN-1')", uuid4()))
    with pytest.raises(RuntimeError, match="devices"):
        database.downgrade(ORGANIZATIONS_REVISION)
    assert database.tables() >= FLEET_TABLES
    assert database.value("SELECT count(*) FROM devices") == 1


def test_fleet_constraints_hold_without_the_application(database: TemporaryDatabase) -> None:
    database.upgrade("head")
    ids = _legacy_fleet(database)
    other = uuid4()
    database.run(
        ("INSERT INTO organizations (id, name, slug) VALUES ($1, 'Other', 'other')", other)
    )
    pairing = (
        "INSERT INTO driver_vehicle_assignments (id, organization_id, vehicle_id, driver_id) "
        "VALUES ($1, $2, $3, $4)"
    )
    device = (
        "INSERT INTO devices (id, organization_id, serial_number, vehicle_id, bound_at) "
        "VALUES ($1, $2, $3, $4, now())"
    )
    own = DEFAULT_ORGANIZATION_ID
    with pytest.raises(asyncpg.ForeignKeyViolationError):
        database.run((pairing, uuid4(), other, ids["vehicle"], ids["driver"]))
    with pytest.raises(asyncpg.ForeignKeyViolationError):
        database.run((device, uuid4(), other, "SN-1", ids["vehicle"]))
    database.run((pairing, uuid4(), own, ids["vehicle"], ids["driver"]))
    with pytest.raises(asyncpg.UniqueViolationError):
        database.run((pairing, uuid4(), own, ids["vehicle"], ids["driver"]))
    database.run((device, uuid4(), own, "SN-1", ids["vehicle"]))
    with pytest.raises(asyncpg.UniqueViolationError):
        database.run((device, uuid4(), own, "SN-2", ids["vehicle"]))
    with pytest.raises(asyncpg.CheckViolationError):
        database.run(("UPDATE devices SET status = 'retired'",))


def test_models_and_migrated_schema_are_identical(database: TemporaryDatabase) -> None:
    database.upgrade("head")
    assert asyncio.run(_schema_drift(database.async_url)) == []
