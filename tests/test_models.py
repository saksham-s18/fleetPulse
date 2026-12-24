"""Unit tests for ORM metadata. These tests do not require PostgreSQL."""

from sqlalchemy import CheckConstraint, DateTime

from app.models import Base
from app.models.enums import DriverStatus, ShipmentStatus, VehicleStatus


def test_all_domain_tables_are_registered() -> None:
    assert set(Base.metadata.tables) == {
        "alert_transitions",
        "alerts",
        "audit_events",
        "device_credentials",
        "devices",
        "driver_vehicle_assignments",
        "drivers",
        "dlq_messages",
        "dlq_replays",
        "geofence_vehicle_states",
        "geofences",
        "idempotency_keys",
        "intelligence_events",
        "gps_telemetry",
        "maintenance_records",
        "gps_telemetry_archive",
        "gps_telemetry_quarantine",
        "notification_deliveries",
        "notification_preferences",
        "notifications",
        "organization_invitations",
        "organization_memberships",
        "organizations",
        "refresh_tokens",
        "replay_jobs",
        "report_recipients",
        "report_runs",
        "report_schedules",
        "retention_run_policies",
        "retention_runs",
        "route_revisions",
        "routes",
        "shipment_intelligence",
        "shipment_route_assignments",
        "shipments",
        "status_changes",
        "telemetry_remediation_runs",
        "user_roles",
        "users",
        "vehicle_assignments",
        "vehicle_movement",
        "vehicle_stops",
        "vehicle_trips",
        "vehicles",
    }


def test_assignment_uses_partial_unique_indexes() -> None:
    table = Base.metadata.tables["vehicle_assignments"]
    indexes = {str(index.name): index for index in table.indexes}

    for name in (
        "uq_vehicle_assignments_active_vehicle",
        "uq_vehicle_assignments_active_driver",
        "uq_vehicle_assignments_active_shipment",
    ):
        index = indexes[name]
        assert index.unique is True
        where_clause = index.dialect_options["postgresql"]["where"]
        assert where_clause is not None
        assert str(where_clause) == "ended_at IS NULL"


def test_assignment_foreign_keys_restrict_deletion() -> None:
    table = Base.metadata.tables["vehicle_assignments"]
    foreign_keys = {fk.parent.name: fk for fk in table.foreign_keys}

    assert set(foreign_keys) == {"vehicle_id", "driver_id", "shipment_id", "organization_id"}
    assert all(fk.ondelete == "RESTRICT" for fk in table.foreign_keys)


def test_assignment_has_time_range_check() -> None:
    table = Base.metadata.tables["vehicle_assignments"]
    checks = {
        constraint.name: constraint
        for constraint in table.constraints
        if isinstance(constraint, CheckConstraint)
    }
    constraint = checks["ck_vehicle_assignments_assignment_time_range"]

    assert "ended_at" in str(constraint.sqltext)
    assert "assigned_at" in str(constraint.sqltext)


def test_status_columns_have_database_checks() -> None:
    expected_checks = {
        "vehicles": "ck_vehicles_vehicle_status",
        "drivers": "ck_drivers_driver_status",
        "shipments": "ck_shipments_shipment_status",
    }

    for table_name, expected_name in expected_checks.items():
        table = Base.metadata.tables[table_name]
        check_names = {
            constraint.name
            for constraint in table.constraints
            if isinstance(constraint, CheckConstraint)
        }
        assert expected_name in check_names


def test_gps_telemetry_uses_event_id_as_primary_key() -> None:
    table = Base.metadata.tables["gps_telemetry"]

    assert [column.name for column in table.primary_key.columns] == ["event_id"]


def test_gps_telemetry_foreign_keys_restrict_deletion() -> None:
    table = Base.metadata.tables["gps_telemetry"]
    foreign_keys = {fk.parent.name: fk for fk in table.foreign_keys}

    assert set(foreign_keys) == {"vehicle_id", "shipment_id"}
    assert all(fk.ondelete == "RESTRICT" for fk in foreign_keys.values())
    assert foreign_keys["vehicle_id"].target_fullname == "vehicles.id"
    assert foreign_keys["shipment_id"].target_fullname == "shipments.id"
    assert foreign_keys["vehicle_id"].parent.nullable is False
    assert foreign_keys["shipment_id"].parent.nullable is True


def test_gps_telemetry_has_range_checks() -> None:
    table = Base.metadata.tables["gps_telemetry"]
    checks = {
        constraint.name: str(constraint.sqltext)
        for constraint in table.constraints
        if isinstance(constraint, CheckConstraint)
    }

    assert checks == {
        "ck_gps_telemetry_heading_range": "heading IS NULL OR (heading >= 0 AND heading <= 360)",
        "ck_gps_telemetry_latitude_range": "latitude >= -90 AND latitude <= 90",
        "ck_gps_telemetry_longitude_range": "longitude >= -180 AND longitude <= 180",
        "ck_gps_telemetry_speed_kmh_non_negative": "speed_kmh >= 0",
        "ck_gps_telemetry_recorded_at_not_future": (
            "recorded_at <= received_at + interval '1 hour'"
        ),
    }


def test_gps_telemetry_indexes_support_newest_first_history() -> None:
    table = Base.metadata.tables["gps_telemetry"]
    indexes = {str(index.name): index for index in table.indexes}

    vehicle_index = indexes["ix_gps_telemetry_vehicle_recorded_at"]
    assert [str(expression) for expression in vehicle_index.expressions] == [
        "gps_telemetry.vehicle_id",
        "recorded_at DESC",
    ]
    assert vehicle_index.unique is False
    assert vehicle_index.dialect_options["postgresql"].get("where") is None

    shipment_index = indexes["ix_gps_telemetry_shipment_recorded_at"]
    assert [str(expression) for expression in shipment_index.expressions] == [
        "gps_telemetry.shipment_id",
        "recorded_at DESC",
    ]
    assert shipment_index.unique is False
    where_clause = shipment_index.dialect_options["postgresql"]["where"]
    assert str(where_clause) == "shipment_id IS NOT NULL"


def test_gps_telemetry_timestamp_columns_are_timezone_aware() -> None:
    table = Base.metadata.tables["gps_telemetry"]
    recorded_at_type = table.c.recorded_at.type
    received_at_type = table.c.received_at.type

    assert isinstance(recorded_at_type, DateTime)
    assert recorded_at_type.timezone is True
    assert isinstance(received_at_type, DateTime)
    assert received_at_type.timezone is True
    assert table.c.received_at.server_default is not None


def test_status_enums_expose_expected_values() -> None:
    assert [status.value for status in VehicleStatus] == [
        "active",
        "inactive",
        "maintenance",
    ]
    assert [status.value for status in DriverStatus] == ["active", "inactive"]
    assert [status.value for status in ShipmentStatus] == [
        "created",
        "assigned",
        "in_transit",
        "delivered",
        "cancelled",
    ]


def test_intelligence_tables_keep_one_active_trip_stop_and_route_plan() -> None:
    expected = {
        "vehicle_trips": "uq_vehicle_trips_active_vehicle",
        "vehicle_stops": "uq_vehicle_stops_active_vehicle",
        "shipment_route_assignments": "uq_shipment_route_assignments_active_shipment",
    }
    for table_name, index_name in expected.items():
        indexes = {str(index.name): index for index in Base.metadata.tables[table_name].indexes}
        assert indexes[index_name].unique
        assert indexes[index_name].dialect_options["postgresql"]["where"] is not None


def test_one_unresolved_delay_and_prolonged_stop_alert() -> None:
    indexes = {str(index.name): index for index in Base.metadata.tables["alerts"].indexes}
    delay = indexes["uq_alerts_unresolved_shipment_delay"]
    stop = indexes["uq_alerts_unresolved_prolonged_stop"]
    assert delay.unique and [column.name for column in delay.columns] == ["shipment_id"]
    assert stop.unique and [column.name for column in stop.columns] == ["vehicle_id"]


def test_intelligence_event_dedupe_key_is_unique() -> None:
    column = Base.metadata.tables["intelligence_events"].c.dedupe_key
    assert column.unique


def test_nullable_json_columns_store_python_none_as_sql_null() -> None:
    """A nullable JSON column must map None to SQL NULL, not the JSON value null.

    Otherwise ``col IS NULL`` checks and constraints miss it: a straight-line
    route revision (no geometry) violated ``ck_route_revisions_geometry_is_array``.
    """
    from sqlalchemy import JSON

    offenders = [
        f"{table.name}.{column.name}"
        for table in Base.metadata.sorted_tables
        for column in table.columns
        if isinstance(column.type, JSON) and column.nullable and not column.type.none_as_null
    ]
    assert offenders == []
