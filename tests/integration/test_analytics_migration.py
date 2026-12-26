"""The analytics migration against a database that the previous release filled."""

from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import pytest

from tests.integration.test_migrations import ANALYTICS_TABLES
from tests.integration.test_tenancy_migrations import (
    TemporaryDatabase,
    _legacy_fleet,
    database,  # noqa: F401 - a fixture
)

pytestmark = pytest.mark.integration

NOTIFICATIONS_REVISION = "a4d9c1e7b256"
ANALYTICS_REVISION = "b7e2f4a90c13"
AUDIT = (
    "INSERT INTO audit_events (id, occurred_at, action, resource_type, resource_id, outcome, "
    "details) VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb)"
)
START = datetime(2026, 5, 4, 8, tzinfo=UTC)


def _audited(
    hour: int, action: str, resource: UUID | str, details: str = "{}", outcome: str = "success"
) -> tuple[object, ...]:
    kind = action.partition(".")[0]
    at = START + timedelta(hours=hour)
    return (AUDIT, uuid4(), at, action, kind, str(resource), outcome, details)


def test_upgrade_takes_the_known_history_over_and_downgrade_restores_the_schema(
    database: TemporaryDatabase,  # noqa: F811
) -> None:
    database.upgrade(NOTIFICATIONS_REVISION)
    before_tables, before_columns = database.tables(), database.columns()
    ids = _legacy_fleet(database)
    shipment, vehicle = ids["shipment"], ids["vehicle"]
    database.run(
        _audited(0, "assignment.create", uuid4(), f'{{"shipment_id": "{shipment}"}}'),
        _audited(1, "shipment.status", shipment, '{"status": "in_transit"}'),
        _audited(2, "shipment.status", shipment, '{"status": "delivered"}', "denied"),
        _audited(3, "shipment.status", shipment, '{"status": "cancelled"}'),
        _audited(4, "vehicle.deactivate", vehicle),
        _audited(5, "vehicle.status", vehicle, '{"status": "active"}'),
        # Neither a deleted shipment nor an unusable entry stops the upgrade.
        _audited(6, "shipment.status", uuid4(), '{"status": "delivered"}'),
        _audited(7, "shipment.status", "not-an-id", '{"status": "delivered"}'),
        _audited(8, "shipment.status", shipment),
    )

    database.upgrade(ANALYTICS_REVISION)

    assert database.tables() == before_tables | ANALYTICS_TABLES
    unchanged = {k: v for k, v in database.columns().items() if k not in ANALYTICS_TABLES}
    assert unchanged == before_columns
    ((rows),) = database.run(
        (
            "SELECT coalesce(shipment_id, vehicle_id), from_status, to_status, changed_at, "
            "backfilled FROM status_changes ORDER BY changed_at",
        )
    )
    assert [tuple(row) for row in rows] == [
        (shipment, None, "assigned", START, True),
        (shipment, "assigned", "in_transit", START + timedelta(hours=1), True),
        (shipment, "in_transit", "cancelled", START + timedelta(hours=3), True),
        (vehicle, None, "inactive", START + timedelta(hours=4), True),
        (vehicle, "inactive", "active", START + timedelta(hours=5), True),
    ]

    # Backfilled rows can be made again, so they do not prevent a downgrade.
    database.downgrade(NOTIFICATIONS_REVISION)
    assert database.tables() == before_tables and database.columns() == before_columns
    database.upgrade("head")
    assert database.value("SELECT count(*) FROM status_changes") == 5


@pytest.mark.parametrize("what", ["history", "schedule", "preference"])
def test_downgrade_refuses_to_lose_what_only_the_new_schema_holds(
    database: TemporaryDatabase,  # noqa: F811
    what: str,
) -> None:
    database.upgrade("head")
    ids = _legacy_fleet(database)
    statement: tuple[object, ...] = {
        "history": (
            "INSERT INTO status_changes (id, shipment_id, to_status, changed_at) "
            "VALUES ($1, $2, 'cancelled', now())",
            uuid4(),
            ids["shipment"],
        ),
        "schedule": (
            "INSERT INTO report_schedules (id, name, report, frequency, hour) "
            "VALUES ($1, 'Weekly', 'fleet_utilization', 'weekly', 6)",
            uuid4(),
        ),
        "preference": (
            "INSERT INTO notification_preferences (id, user_id, category, in_app, "
            "in_app_min_severity, email, email_min_severity) "
            "VALUES ($1, $2, 'report', true, 'info', true, 'info')",
            uuid4(),
            ids["user"],
        ),
    }[what]
    database.run(statement)

    with pytest.raises(RuntimeError, match="Cannot downgrade"):
        database.downgrade(NOTIFICATIONS_REVISION)

    assert database.tables() >= ANALYTICS_TABLES


def test_a_schedule_starts_disabled_and_without_email(
    database: TemporaryDatabase,  # noqa: F811
) -> None:
    database.upgrade("head")
    ((row,),) = database.run(
        (
            "INSERT INTO report_schedules (id, name, report, frequency, hour) "
            "VALUES ($1, 'Weekly', 'fleet_utilization', 'weekly', 6) RETURNING enabled, email",
            uuid4(),
        )
    )
    assert tuple(row) == (False, False)
