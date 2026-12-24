"""Vehicle inactivity detection.

A vehicle is *inactive* when it has status ``active``, has reported at least
once, and its newest telemetry was *received* more than ``threshold_seconds``
ago (``received_at`` is assigned by PostgreSQL, so device clock errors cannot
hide or fake silence). Vehicles that never reported are not considered: they
never started.

Alert semantics (one alert per silence *episode*):

- The alert's ``dedupe_key`` contains the time the vehicle was last heard from.
  Running a cycle again, or on several workers at once, finds the same episode
  and creates nothing new; the partial unique index additionally allows only one
  unresolved inactivity alert per vehicle.
- It is resolved automatically when the vehicle reports again (a newer
  ``received_at`` inside the threshold) or stops being ``active``.
- If an operator resolves it while the vehicle is still silent, no new alert is
  raised for the same episode; a vehicle that reports and then goes silent again
  starts a new episode and raises a new alert.

Operational safety (all opt-in on the class, enforced by the worker's CLI):

- ``vehicle_scope`` restricts the scan to explicit vehicles;
- ``max_age_seconds`` treats vehicles silent for longer than that as dormant
  (historical test data, retired vehicles): they never raise alerts;
- ``startup_grace_seconds`` suppresses *raising* alerts for that long after the
  monitor was created, so a recovering ingestion pipeline can drain its backlog
  before silence is judged (resolving keeps working);
- ``dry_run`` executes the real statements, including every unique-index check,
  and then rolls the transaction back: it reports exactly what a real cycle would
  do and writes nothing, and it never touches metrics.

Scanning is keyset-paginated, so memory stays bounded for large fleets, and the
per-vehicle "newest telemetry" lookup uses the ``(vehicle_id, received_at DESC)``
index.
"""

import logging
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from uuid import UUID

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.models.enums import AlertSeverity, AlertStatus, AlertType
from app.observability.metrics import (
    ALERTS_CREATED,
    ALERTS_OPEN,
    ALERTS_RESOLVED_BY_SYSTEM,
    MONITOR_CYCLES,
)
from app.repositories.alert import AlertRepository, NewAlert
from app.services.intelligence.events import EventType, VehicleInactive, record_event

logger = logging.getLogger(__name__)

DEFAULT_BATCH_SIZE = 500
SAMPLE_LIMIT = 20

_INACTIVE_VEHICLES = text(
    """
    SELECT v.id AS vehicle_id,
           t.received_at AS last_seen_at,
           t.recorded_at AS last_recorded_at,
           a.shipment_id AS shipment_id
    FROM vehicles v
    JOIN LATERAL (
        SELECT received_at, recorded_at
        FROM gps_telemetry
        WHERE vehicle_id = v.id
        ORDER BY received_at DESC
        LIMIT 1
    ) t ON true
    LEFT JOIN vehicle_assignments a ON a.vehicle_id = v.id AND a.ended_at IS NULL
    WHERE v.status = 'active'
      AND t.received_at < clock_timestamp() - make_interval(secs => :threshold)
      AND (
        CAST(:max_age AS double precision) IS NULL
        OR t.received_at
           >= clock_timestamp() - make_interval(secs => CAST(:max_age AS double precision))
      )
      AND (CAST(:after AS uuid) IS NULL OR v.id > CAST(:after AS uuid))
      AND (CAST(:scope AS uuid[]) IS NULL OR v.id = ANY(CAST(:scope AS uuid[])))
    ORDER BY v.id
    LIMIT :batch
    """
)

_CLEARED_ALERTS = text(
    """
    SELECT al.id AS alert_id,
           v.status AS vehicle_status,
           t.received_at AS last_seen_at
    FROM alerts al
    JOIN vehicles v ON v.id = al.vehicle_id
    LEFT JOIN LATERAL (
        SELECT received_at
        FROM gps_telemetry
        WHERE vehicle_id = al.vehicle_id
        ORDER BY received_at DESC
        LIMIT 1
    ) t ON true
    WHERE al.type = 'VEHICLE_INACTIVE'
      AND al.status <> 'resolved'
      AND (CAST(:scope AS uuid[]) IS NULL OR al.vehicle_id = ANY(CAST(:scope AS uuid[])))
      AND (CAST(:after AS uuid) IS NULL OR al.id > CAST(:after AS uuid))
      AND (
        v.status <> 'active'
        OR t.received_at >= clock_timestamp() - make_interval(secs => :threshold)
      )
    ORDER BY al.id
    LIMIT :batch
    """
)


@dataclass(slots=True)
class CycleResult:
    inactive_vehicles: int = 0
    alerts_created: int = 0
    alerts_resolved: int = 0
    dry_run: bool = False
    #: True while the startup grace period suppressed raising alerts this cycle.
    in_grace: bool = False
    #: Up to :data:`SAMPLE_LIMIT` vehicle ids a dry run would alert / resolve.
    would_alert: list[UUID] = field(default_factory=list)


class InactivityMonitor:
    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        *,
        threshold_seconds: int,
        batch_size: int = DEFAULT_BATCH_SIZE,
        vehicle_scope: Sequence[UUID] | None = None,
        max_age_seconds: int | None = None,
        startup_grace_seconds: float = 0.0,
        dry_run: bool = False,
        should_stop: Callable[[], bool] = lambda: False,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if threshold_seconds < 1:
            raise ValueError("threshold_seconds must be at least 1")
        if batch_size < 1:
            raise ValueError("batch_size must be at least 1")
        if max_age_seconds is not None and max_age_seconds <= threshold_seconds:
            raise ValueError("max_age_seconds must exceed threshold_seconds")
        if startup_grace_seconds < 0:
            raise ValueError("startup_grace_seconds must not be negative")
        if vehicle_scope is not None and not vehicle_scope:
            raise ValueError("vehicle_scope must not be empty (use None for the whole fleet)")
        self._session_factory = session_factory
        self._threshold = threshold_seconds
        self._max_age = max_age_seconds
        self._dry_run = dry_run
        self._should_stop = should_stop
        self._clock = clock
        self._grace_until = clock() + startup_grace_seconds
        self._batch_size = batch_size
        #: Restrict the monitor to these vehicles (``None`` = the whole fleet).
        self._scope = None if vehicle_scope is None else list(vehicle_scope)

    async def run_cycle(self) -> CycleResult:
        """Raise alerts for newly silent vehicles and resolve cleared ones."""
        result = CycleResult(dry_run=self._dry_run)
        try:
            await self._resolve_cleared(result)
            if self._clock() < self._grace_until:
                result.in_grace = True
            elif not self._should_stop():
                await self._raise_new(result)
            if not self._dry_run:
                await self._refresh_gauge()
        except Exception:
            MONITOR_CYCLES.labels("error").inc()
            raise
        MONITOR_CYCLES.labels("ok").inc()
        return result

    async def _raise_new(self, result: CycleResult) -> None:
        after: UUID | None = None
        while True:
            async with self._session_factory() as session:
                rows = (
                    await session.execute(
                        _INACTIVE_VEHICLES,
                        {
                            "threshold": float(self._threshold),
                            "after": after,
                            "batch": self._batch_size,
                            "scope": self._scope,
                            "max_age": None if self._max_age is None else float(self._max_age),
                        },
                    )
                ).all()
                alerts = AlertRepository(session)
                created_count = 0
                for row in rows:
                    result.inactive_vehicles += 1
                    last_seen: datetime = row.last_seen_at
                    silent_for = (datetime.now(UTC) - last_seen).total_seconds()
                    episode = f"inactive:{row.vehicle_id}:{int(last_seen.timestamp() * 1000)}"
                    noticed_at = last_seen + timedelta(seconds=self._threshold)
                    created = await alerts.create_if_absent(
                        NewAlert(
                            type=AlertType.VEHICLE_INACTIVE,
                            severity=AlertSeverity.WARNING,
                            vehicle_id=row.vehicle_id,
                            shipment_id=row.shipment_id,
                            dedupe_key=episode,
                            title="Vehicle stopped reporting",
                            message=(
                                f"No GPS data from vehicle {row.vehicle_id} since "
                                f"{last_seen.isoformat()} (threshold {self._threshold} s)."
                            ),
                            occurred_at=noticed_at,
                            details={
                                "last_seen_at": last_seen.isoformat(),
                                "last_recorded_at": row.last_recorded_at.isoformat(),
                                "threshold_seconds": self._threshold,
                                "silent_for_seconds": round(silent_for),
                            },
                        )
                    )
                    if created is not None:
                        created_count += 1
                        # Same transaction: announced if and only if it is raised.
                        await record_event(
                            session,
                            event_type=EventType.VEHICLE_INACTIVE,
                            dedupe_key=episode,
                            occurred_at=noticed_at,
                            payload=VehicleInactive(
                                last_seen_at=last_seen, threshold_seconds=self._threshold
                            ),
                            vehicle_id=row.vehicle_id,
                            shipment_id=row.shipment_id,
                            correlation_id=f"alert:{created}",
                        )
                        if len(result.would_alert) < SAMPLE_LIMIT:
                            result.would_alert.append(row.vehicle_id)
                await self._finish_transaction(session)
            result.alerts_created += created_count
            if created_count and not self._dry_run:
                ALERTS_CREATED.labels(
                    AlertType.VEHICLE_INACTIVE.value, AlertSeverity.WARNING.value
                ).inc(created_count)
            if len(rows) < self._batch_size or self._should_stop():
                return
            after = rows[-1].vehicle_id

    async def _finish_transaction(self, session: AsyncSession) -> None:
        """Commit, or - in a dry run - discard everything the batch did."""
        if self._dry_run:
            await session.rollback()
        else:
            await session.commit()

    async def _resolve_cleared(self, result: CycleResult) -> None:
        after: UUID | None = None
        while True:
            async with self._session_factory() as session:
                rows = (
                    await session.execute(
                        _CLEARED_ALERTS,
                        {
                            "threshold": float(self._threshold),
                            "batch": self._batch_size,
                            "scope": self._scope,
                            "after": after,
                        },
                    )
                ).all()
                notes = {
                    row.alert_id: (
                        "the vehicle is no longer active"
                        if row.vehicle_status != "active"
                        else "the vehicle reported again"
                    )
                    for row in rows
                }
                resolved = await AlertRepository(session).resolve_ids(
                    list(notes), note_by_id=notes, now=datetime.now(UTC)
                )
                await self._finish_transaction(session)
            result.alerts_resolved += len(resolved)
            if resolved and not self._dry_run:
                ALERTS_RESOLVED_BY_SYSTEM.labels(AlertType.VEHICLE_INACTIVE.value).inc(
                    len(resolved)
                )
            # Keyset pagination: progress never depends on the rows disappearing.
            if len(rows) < self._batch_size or self._should_stop():
                return
            after = rows[-1].alert_id

    async def _refresh_gauge(self) -> None:
        async with self._session_factory() as session:
            counts = await AlertRepository(session).count_unresolved_by_type()
        for alert_type in AlertType:
            for status in (AlertStatus.OPEN, AlertStatus.ACKNOWLEDGED):
                ALERTS_OPEN.labels(alert_type.value, status.value).set(
                    counts.get((alert_type, status), 0)
                )
