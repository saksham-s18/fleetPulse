"""Many rows for one organization, written by PostgreSQL itself.

Used by ``test_analytics_performance.py`` with thousands of shipments, and as a
command for a benchmark with as many as you like (never on a database that you
want to keep; it needs ``--yes``)::

    python -m tests.integration.analytics_load --yes --shipments 200000
"""

from __future__ import annotations

import argparse
import asyncio
import statistics
import time
from datetime import UTC, date, datetime, timedelta
from uuid import UUID, uuid4

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import get_settings
from app.infrastructure.database import create_engine, create_session_factory
from app.models import Organization
from app.models.enums import ReportKind
from app.security.tenancy import tenant_scope
from app.services.analytics.exports import export_report
from app.services.analytics.service import AnalyticsQuery, AnalyticsService

#: Shipment ``i`` was created at a regular time of the last ``days`` days, was
#: due a day later and took 18 to 28 hours. Of 50 shipments one was cancelled;
#: those of the last two days are open.
_FLEET = """
INSERT INTO vehicles (id, organization_id, registration_number, vehicle_type, status, created_at)
SELECT md5(:org || 'v' || i)::uuid, CAST(:org AS uuid), 'V' || i,
       (ARRAY['van', 'truck', 'trailer'])[1 + i % 3],
       CASE WHEN i % 20 = 0 THEN 'inactive' ELSE 'active' END, now() - :days * interval '1 day'
FROM generate_series(0, :vehicles - 1) i;

INSERT INTO drivers (id, organization_id, full_name, license_number, license_expires_on)
SELECT md5(:org || 'd' || i)::uuid, CAST(:org AS uuid), 'Driver ' || i, 'L' || i,
       current_date + i % 400
FROM generate_series(0, :vehicles - 1) i;

INSERT INTO routes (id, organization_id, name, current_revision)
SELECT md5(:org || 'r' || i)::uuid, CAST(:org AS uuid), 'Route ' || i, 1
FROM generate_series(0, 99) i;

INSERT INTO route_revisions (id, route_id, revision, stops, distance_m, duration_s, provider)
SELECT md5(:org || 'rr' || i)::uuid, md5(:org || 'r' || i)::uuid, 1, '[]', 80000, 7200, 'load'
FROM generate_series(0, 99) i;

INSERT INTO gps_telemetry (event_id, vehicle_id, latitude, longitude, speed_kmh, recorded_at)
SELECT gen_random_uuid(), md5(:org || 'v' || i)::uuid, 52, 13, 40, now() - n * interval '1 minute'
FROM generate_series(0, :vehicles - 1) i, generate_series(0, :positions - 1) n;

INSERT INTO vehicle_movement (vehicle_id, state, last_recorded_at, latitude, longitude)
SELECT md5(:org || 'v' || i)::uuid, CASE WHEN i % 3 = 0 THEN 'stopped' ELSE 'moving' END, now(),
       52, 13
FROM generate_series(0, :vehicles - 1) i;
"""
_SHIPMENTS = """
CREATE TEMP TABLE load ON COMMIT DROP AS
SELECT i, md5(:org || 's' || i)::uuid AS shipment, md5(:org || 't' || i)::uuid AS trip,
       md5(:org || 'v' || i % :vehicles)::uuid AS vehicle,
       md5(:org || 'd' || i % :vehicles)::uuid AS driver,
       md5(:org || 'rr' || i % 100)::uuid AS revision,
       created, created + interval '24 hours' AS due,
       created + (18 + i % 11) * interval '1 hour' AS arrived,
       CASE WHEN i % 50 = 0 THEN 'cancelled'
            WHEN created > now() - interval '2 days' THEN 'created' ELSE 'delivered' END AS status
FROM generate_series(:first, :last - 1) i,
     LATERAL (SELECT now() - :days * interval '1 day' * (1 - i::float / :shipments)) x (created);

INSERT INTO shipments (id, organization_id, reference, origin, destination, status, created_at,
                       latest_delivery_at, delivered_at)
SELECT shipment, CAST(:org AS uuid), 'S' || i, '{}', '{}', status, created, due,
       CASE WHEN status = 'delivered' THEN arrived END
FROM load;

INSERT INTO vehicle_assignments (id, organization_id, vehicle_id, driver_id, shipment_id,
                                 assigned_at, ended_at)
SELECT gen_random_uuid(), CAST(:org AS uuid), vehicle, driver, shipment,
       created + interval '1 hour', arrived + interval '1 minute'
FROM load WHERE status = 'delivered';

INSERT INTO shipment_route_assignments (id, shipment_id, route_revision_id, assigned_at)
SELECT gen_random_uuid(), shipment, revision, created FROM load WHERE status = 'delivered';

INSERT INTO status_changes (id, organization_id, shipment_id, from_status, to_status, changed_at)
SELECT gen_random_uuid(), CAST(:org AS uuid), shipment, step.before, step.after, step.at
FROM load, LATERAL (VALUES
    ('created', 'assigned', created + interval '1 hour', 'delivered'),
    ('assigned', 'in_transit', arrived - interval '2 hours', 'delivered'),
    ('in_transit', 'delivered', arrived, 'delivered'),
    ('created', 'cancelled', created + interval '2 hours', 'cancelled')
) step (before, after, at, wanted) WHERE status = step.wanted;

INSERT INTO vehicle_trips (id, vehicle_id, shipment_id, status, started_at, ended_at,
                           start_latitude, start_longitude, distance_m)
SELECT trip, vehicle, shipment, 'completed', arrived - interval '2 hours', arrived, 52, 13, 80000
FROM load WHERE status = 'delivered';

INSERT INTO vehicle_stops (id, vehicle_id, trip_id, shipment_id, status, started_at, ended_at,
                           latitude, longitude, prolonged)
SELECT gen_random_uuid(), vehicle, trip, shipment, 'completed',
       arrived - (90 - 40 * n) * interval '1 minute', arrived - (75 - 40 * n) * interval '1 minute',
       52 + (i % 97) / 100.0, 13 + (i % 89) / 100.0, i % 10 = 0
FROM load, generate_series(0, 1) n WHERE status = 'delivered';

INSERT INTO intelligence_events (id, event_type, schema_version, dedupe_key, vehicle_id,
                                 shipment_id, organization_id, occurred_at, notification_pending,
                                 published_at, payload)
SELECT gen_random_uuid(), kind, '1.0', gen_random_uuid(), vehicle, shipment, CAST(:org AS uuid),
       arrived - minutes * interval '1 minute', false, now(), payload
FROM load, LATERAL (VALUES
    ('shipment.eta.updated', 110, true, jsonb_build_object('eta', arrived - interval '5 min')),
    ('shipment.eta.updated', 80, true, jsonb_build_object('eta', arrived + interval '9 min')),
    ('shipment.eta.updated', 20, true, jsonb_build_object('eta', arrived)),
    ('shipment.delayed', 60, arrived > due, '{"status": "delayed"}'),
    ('vehicle.route_deviation', 45, i % 12 = 0, jsonb_build_object(
        'route_revision_id', revision, 'deviation_meters', 300 + i % 900,
        'position', jsonb_build_object('latitude', 52 + (i % 31) / 100.0, 'longitude', 13)))
) event (kind, minutes, wanted, payload) WHERE status = 'delivered' AND wanted;
"""
TABLES = (
    "vehicles",
    "drivers",
    "routes",
    "route_revisions",
    "shipments",
    "vehicle_assignments",
    "shipment_route_assignments",
    "status_changes",
    "vehicle_trips",
    "vehicle_stops",
    "intelligence_events",
    "gps_telemetry",
    "vehicle_movement",
)


async def load(
    session: AsyncSession,
    organization_id: UUID,
    *,
    shipments: int,
    vehicles: int,
    days: int = 365,
    positions: int = 1,
    first: int = 0,
    last: int | None = None,
) -> None:
    """Add the rows in the caller's transaction.

    ``first`` and ``last`` (excluded) load a part of the shipments; the part
    that starts at 0 brings the vehicles, drivers and routes.
    """
    values = {
        "org": str(organization_id),
        "shipments": shipments,
        "vehicles": vehicles,
        "days": days,
        "positions": positions,
        "first": first,
        "last": shipments if last is None else last,
    }
    casts = {f":{name}": f"CAST(:{name} AS int)" for name in values if name != "org"}
    script = _SHIPMENTS if first else _FLEET + ";\n" + _SHIPMENTS
    for statement in filter(None, (part.strip() for part in script.split(";\n"))):
        used = {name: value for name, value in values.items() if f":{name}" in statement}
        for name, cast in casts.items():
            statement = statement.replace(name, cast)
        statement = statement.replace("CAST(:org AS uuid)", "CAST(CAST(:org AS text) AS uuid)")
        statement = statement.replace("md5(:org ||", "md5(CAST(:org AS text) ||")
        await session.execute(text(statement), used)
    await session.execute(text("DROP TABLE load"))


async def analyze(session: AsyncSession) -> None:
    """Fresh planner statistics, as autovacuum provides them in operation."""
    await session.execute(text(f"ANALYZE {', '.join(TABLES)}"))


async def _measure(
    factory: async_sessionmaker[AsyncSession], organization_id: UUID, days: int, repeat: int
) -> None:
    settings = get_settings()
    query = AnalyticsQuery(
        date_from=None if days == 30 else _days_ago(days), page_size=100, compare=True
    )
    questions = ("overview", "fleet", "shipments", "drivers", "routes", "trends")
    with tenant_scope(organization_id):
        for name in (*questions, *ReportKind):
            seconds = []
            for _ in range(repeat):
                started = time.perf_counter()
                async with factory() as session:
                    service = AnalyticsService(session, settings, organization_id)
                    try:
                        if isinstance(name, ReportKind):
                            file = await export_report(service, name, query, max_rows=500_000)
                            note = f"{file.rows} rows"
                        else:
                            await getattr(service, name)(query)
                            note = "with the previous period"
                    except Exception as exc:
                        note = f"FAILED: {type(exc).__name__}"
                seconds.append(time.perf_counter() - started)
            print(f"{days:4d} d  {name:20s} {statistics.median(seconds) * 1000:8.0f} ms  {note}")


def _days_ago(days: int) -> date:
    return (datetime.now(UTC) - timedelta(days=days - 1)).date()


async def _main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--yes", action="store_true", required=True)
    parser.add_argument("--shipments", type=int, default=100_000)
    parser.add_argument("--vehicles", type=int, default=1_000)
    parser.add_argument("--tenants", type=int, default=5)
    parser.add_argument("--positions", type=int, default=200)
    parser.add_argument("--batch", type=int, default=50_000, help="shipments per transaction")
    parser.add_argument("--repeat", type=int, default=3)
    options = parser.parse_args()
    engine = create_engine(get_settings())
    factory = create_session_factory(engine)
    ids = []
    async with factory() as session:
        for number in range(options.tenants):
            share = 1 if number == 0 else 10 * (options.tenants - 1)
            organization = Organization(id=uuid4(), name=f"Load {number}", slug=f"load-{uuid4()}")
            session.add(organization)
            await session.flush()
            ids.append(organization.id)
            shipments = options.shipments // share
            for first in range(0, shipments, options.batch):
                await load(
                    session,
                    organization.id,
                    shipments=shipments,
                    vehicles=max(10, options.vehicles // share),
                    positions=options.positions,
                    first=first,
                    last=min(shipments, first + options.batch),
                )
                await session.commit()
                print(f"organization {number}: {min(shipments, first + options.batch)} shipments")
        await analyze(session)
        await session.commit()
    print("organizations:", *ids)
    for organization_id in (ids[0], ids[-1]):
        for days in (30, 365):
            await _measure(factory, organization_id, days, options.repeat)
    await engine.dispose()


if __name__ == "__main__":
    asyncio.run(_main())
