"""The notification migration against a database that the previous release filled."""

from uuid import uuid4

import asyncpg
import pytest

from tests.integration.test_migrations import NOTIFICATION_TABLES
from tests.integration.test_tenancy_migrations import (
    FLEET_REVISION,
    TemporaryDatabase,
    _legacy_fleet,
    database,  # noqa: F401 - a fixture
)

pytestmark = pytest.mark.integration

NOTIFICATIONS_REVISION = "a4d9c1e7b256"
QUEUE_COLUMNS = {"organization_id", "notification_pending", "notification_attempts"}
OLD_EVENT = (
    "INSERT INTO intelligence_events "
    "(id, event_type, schema_version, vehicle_id, shipment_id, occurred_at, payload, dedupe_key) "
    "VALUES ($1, 'shipment.delayed', 1, $2, $3, now(), '{}'::jsonb, $4)"
)


def test_upgrade_keeps_the_past_and_notifies_nobody_about_it(
    database: TemporaryDatabase,  # noqa: F811
) -> None:
    database.upgrade(FLEET_REVISION)
    before_tables, before_columns = database.tables(), database.columns()
    ids = _legacy_fleet(database)
    old, during_rollout = uuid4(), uuid4()
    database.run((OLD_EVENT, old, ids["vehicle"], ids["shipment"], "old"))

    database.upgrade(NOTIFICATIONS_REVISION)

    assert database.tables() == before_tables | NOTIFICATION_TABLES
    added = {
        table: set(columns) - set(before_columns[table])
        for table, columns in database.columns().items()
        if table not in NOTIFICATION_TABLES and columns != before_columns[table]
    }
    assert added == {
        "intelligence_events": QUEUE_COLUMNS,
        "organization_invitations": {"email_token_hash"},
    }
    # A pod of the previous release still writes during the rollout. Neither its
    # event nor the old one is queued.
    database.run((OLD_EVENT, during_rollout, ids["vehicle"], ids["shipment"], "rollout"))
    assert database.value("SELECT count(*) FROM intelligence_events") == 2
    assert (
        database.value("SELECT count(*) FROM intelligence_events WHERE notification_pending") == 0
    )

    database.downgrade(FLEET_REVISION)
    assert database.tables() == before_tables
    assert database.columns() == before_columns
    assert database.value("SELECT count(*) FROM intelligence_events") == 2
    database.upgrade("head")
    assert database.value("SELECT count(*) FROM intelligence_events") == 2


def test_downgrade_refuses_to_lose_notifications(
    database: TemporaryDatabase,  # noqa: F811
) -> None:
    database.upgrade(NOTIFICATIONS_REVISION)
    ids = _legacy_fleet(database)
    database.run(
        (
            "INSERT INTO notifications "
            "(id, user_id, event_id, event_type, category, severity, title, body, occurred_at) "
            "VALUES ($1, $2, $3, 'shipment.delayed', 'shipment', 'warning', 't', 'b', now())",
            uuid4(),
            ids["user"],
            uuid4(),
        )
    )

    with pytest.raises(RuntimeError, match="Cannot downgrade"):
        database.downgrade(FLEET_REVISION)

    assert database.tables() >= NOTIFICATION_TABLES
    assert database.value("SELECT count(*) FROM notifications") == 1


def test_a_delivery_cannot_belong_to_another_organization_than_its_notification(
    database: TemporaryDatabase,  # noqa: F811
) -> None:
    database.upgrade("head")
    ids = _legacy_fleet(database)
    notification, other = uuid4(), uuid4()
    database.run(
        ("INSERT INTO organizations (id, name, slug) VALUES ($1, 'Other', 'other')", other),
        (
            "INSERT INTO notifications "
            "(id, user_id, event_id, event_type, category, severity, title, body, occurred_at) "
            "VALUES ($1, $2, $3, 'shipment.delayed', 'shipment', 'warning', 't', 'b', now())",
            notification,
            ids["user"],
            uuid4(),
        ),
    )

    with pytest.raises(asyncpg.ForeignKeyViolationError):
        database.run(
            (
                "INSERT INTO notification_deliveries "
                "(id, organization_id, notification_id, channel) VALUES ($1, $2, $3, 'email')",
                uuid4(),
                other,
                notification,
            )
        )
