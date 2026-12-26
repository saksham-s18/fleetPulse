"""The migration that lets geofences notify people."""

from uuid import uuid4

import pytest

from tests.integration.test_tenancy_migrations import (
    TemporaryDatabase,
    database,  # noqa: F401 - a fixture
)

pytestmark = pytest.mark.integration

ANALYTICS_REVISION = "b7e2f4a90c13"
GEOFENCE_REVISION = "c5a1d8f37e62"
FLAGS = {"notify_on_enter", "notify_on_exit"}
GEOFENCE = (
    "INSERT INTO geofences (id, name, shape, center_latitude, center_longitude, radius_meters, "
    "min_latitude, max_latitude, min_longitude, max_longitude) "
    "VALUES ($1, 'Depot', 'circle', 52, 13, 500, 51, 53, 12, 14)"
)


def test_existing_geofences_stay_silent_and_the_downgrade_restores_the_schema(
    database: TemporaryDatabase,  # noqa: F811
) -> None:
    database.upgrade(ANALYTICS_REVISION)
    before_tables, before = database.tables(), database.columns()
    database.run((GEOFENCE, uuid4()))

    database.upgrade(GEOFENCE_REVISION)
    after = database.columns()
    assert {
        name: set(after[name]) - set(before[name]) for name in after if after[name] != before[name]
    } == {"geofences": FLAGS}
    # A pod of the previous release still writes during the rollout.
    database.run((GEOFENCE, uuid4()))
    silent = "SELECT count(*) FROM geofences WHERE NOT notify_on_enter AND NOT notify_on_exit"
    assert database.value(silent) == 2

    database.downgrade(ANALYTICS_REVISION)
    assert database.tables() == before_tables and database.columns() == before
    database.upgrade("head")
    assert database.value(silent) == 2


def test_downgrade_refuses_to_forget_a_choice(
    database: TemporaryDatabase,  # noqa: F811
) -> None:
    database.upgrade(GEOFENCE_REVISION)
    database.run((GEOFENCE, uuid4()), ("UPDATE geofences SET notify_on_exit = true",))
    with pytest.raises(RuntimeError, match="1 geofence"):
        database.downgrade(ANALYTICS_REVISION)
    assert set(database.columns()["geofences"]) >= FLAGS


def test_an_index_built_beforehand_is_kept(
    database: TemporaryDatabase,  # noqa: F811
) -> None:
    database.upgrade(ANALYTICS_REVISION)
    database.run(
        (
            "CREATE INDEX ix_maintenance_records_org_status_scheduled ON maintenance_records "
            "(organization_id, status, scheduled_for)",
        )
    )
    database.upgrade("head")
    assert database.value("SELECT version_num FROM alembic_version") == GEOFENCE_REVISION
