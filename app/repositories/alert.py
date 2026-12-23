"""PostgreSQL persistence for alerts and their status history.

Creation is idempotent at the database level. ``create_if_absent`` issues
``INSERT ... ON CONFLICT DO NOTHING``, which covers *every* unique constraint at
once: the per-trigger ``dedupe_key`` (a redelivered event cannot raise a second
alert) and the partial unique indexes that allow only one unresolved inactivity
alert per vehicle and one unresolved deviation alert per vehicle and shipment.
Whether an alert was actually created is reported to the caller, so metrics and
logs count each alert exactly once.
"""

from dataclasses import dataclass, field
from datetime import datetime
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import and_, func, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql.elements import ColumnElement

from app.models.alert import Alert, AlertTransition
from app.models.enums import AlertSeverity, AlertStatus, AlertType
from app.models.vehicle import Vehicle

SYSTEM_ACTOR = "system"


@dataclass(frozen=True, slots=True)
class NewAlert:
    """Everything needed to raise one alert."""

    type: AlertType
    severity: AlertSeverity
    vehicle_id: UUID
    dedupe_key: str
    title: str
    message: str
    occurred_at: datetime
    shipment_id: UUID | None = None
    geofence_id: UUID | None = None
    event_id: UUID | None = None
    details: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class AlertFilters:
    status: AlertStatus | None = None
    type: AlertType | None = None
    severity: AlertSeverity | None = None
    vehicle_id: UUID | None = None
    shipment_id: UUID | None = None
    geofence_id: UUID | None = None
    created_from: datetime | None = None
    created_to: datetime | None = None
    unresolved_only: bool = False

    def clauses(self) -> list[ColumnElement[bool]]:
        clauses: list[ColumnElement[bool]] = []
        if self.status is not None:
            clauses.append(Alert.status == self.status)
        if self.unresolved_only:
            clauses.append(Alert.status != AlertStatus.RESOLVED)
        if self.type is not None:
            clauses.append(Alert.type == self.type)
        if self.severity is not None:
            clauses.append(Alert.severity == self.severity)
        if self.vehicle_id is not None:
            clauses.append(Alert.vehicle_id == self.vehicle_id)
        if self.shipment_id is not None:
            clauses.append(Alert.shipment_id == self.shipment_id)
        if self.geofence_id is not None:
            clauses.append(Alert.geofence_id == self.geofence_id)
        if self.created_from is not None:
            clauses.append(Alert.created_at >= self.created_from)
        if self.created_to is not None:
            clauses.append(Alert.created_at <= self.created_to)
        return clauses


class AlertRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def create_if_absent(self, new: NewAlert) -> UUID | None:
        """Insert the alert unless an equivalent one exists; return its id if created."""
        alert_id = uuid4()
        statement = (
            pg_insert(Alert)
            .values(
                id=alert_id,
                type=new.type,
                severity=new.severity,
                status=AlertStatus.OPEN,
                # Workers have no tenant context: the alert belongs to the
                # organization of the vehicle it is about.
                organization_id=select(Vehicle.organization_id)
                .where(Vehicle.id == new.vehicle_id)
                .scalar_subquery(),
                vehicle_id=new.vehicle_id,
                shipment_id=new.shipment_id,
                geofence_id=new.geofence_id,
                event_id=new.event_id,
                dedupe_key=new.dedupe_key,
                title=new.title,
                message=new.message,
                details=new.details,
                occurred_at=new.occurred_at,
            )
            .on_conflict_do_nothing()
            .returning(Alert.id)
        )
        created = (await self._session.execute(statement)).scalar_one_or_none()
        if created is None:
            return None
        self._session.add(
            AlertTransition(
                alert_id=created,
                from_status=None,
                to_status=AlertStatus.OPEN,
                actor=SYSTEM_ACTOR,
                note="alert raised",
            )
        )
        return created

    async def get(self, alert_id: UUID, *, for_update: bool = False) -> Alert | None:
        statement = select(Alert).where(Alert.id == alert_id)
        if for_update:
            statement = statement.with_for_update()
        return (await self._session.execute(statement)).scalar_one_or_none()

    async def list_page(
        self, filters: AlertFilters, *, offset: int, limit: int
    ) -> tuple[list[Alert], int]:
        clauses = filters.clauses()
        total = await self._session.scalar(select(func.count()).select_from(Alert).where(*clauses))
        rows = await self._session.execute(
            select(Alert)
            .where(*clauses)
            .order_by(Alert.created_at.desc(), Alert.id)
            .offset(offset)
            .limit(limit)
        )
        return list(rows.scalars()), int(total or 0)

    async def history(self, alert_id: UUID) -> list[AlertTransition]:
        rows = await self._session.execute(
            select(AlertTransition)
            .where(AlertTransition.alert_id == alert_id)
            .order_by(AlertTransition.created_at, AlertTransition.id)
        )
        return list(rows.scalars())

    def apply_transition(
        self,
        alert: Alert,
        to_status: AlertStatus,
        *,
        actor: str,
        note: str | None,
        now: datetime,
        actor_user_id: UUID | None = None,
    ) -> None:
        """Move ``alert`` to ``to_status`` and record the history entry.

        The caller owns the validity check (see ``AlertService``); this method
        only keeps the timestamps consistent with the ``status_timestamps``
        check constraint.
        """
        previous = alert.status
        alert.status = to_status
        if to_status is AlertStatus.ACKNOWLEDGED:
            alert.acknowledged_at = now
            alert.acknowledged_by = actor
            alert.acknowledged_by_user_id = actor_user_id
        elif to_status is AlertStatus.RESOLVED:
            alert.resolved_at = now
            alert.resolved_by = actor
            alert.resolved_by_user_id = actor_user_id
            alert.resolution_note = note
        self._session.add(
            AlertTransition(
                alert_id=alert.id,
                from_status=previous,
                to_status=to_status,
                actor=actor,
                actor_user_id=actor_user_id,
                note=note,
            )
        )

    async def resolve_unresolved(
        self,
        *,
        type: AlertType,
        vehicle_id: UUID,
        shipment_id: UUID | None,
        note: str,
        now: datetime,
        occurred_before: datetime | None = None,
    ) -> list[UUID]:
        """System-resolve the unresolved alerts of one kind for a vehicle (and shipment).

        With ``occurred_before`` only alerts that were raised before that moment
        are resolved, so a late, older event can never close a newer alert.
        """
        conditions = [
            Alert.type == type,
            Alert.vehicle_id == vehicle_id,
            Alert.status != AlertStatus.RESOLVED,
        ]
        if shipment_id is not None:
            conditions.append(Alert.shipment_id == shipment_id)
        if occurred_before is not None:
            conditions.append(Alert.occurred_at < occurred_before)
        alerts = (
            await self._session.execute(select(Alert).where(and_(*conditions)).with_for_update())
        ).scalars()
        resolved: list[UUID] = []
        for alert in alerts:
            self.apply_transition(
                alert, AlertStatus.RESOLVED, actor=SYSTEM_ACTOR, note=note, now=now
            )
            resolved.append(alert.id)
        return resolved

    async def find_unresolved(
        self,
        *,
        type: AlertType,
        vehicle_id: UUID | None = None,
        shipment_id: UUID | None = None,
    ) -> Alert | None:
        """The (single) unresolved alert of one kind, locked for update.

        Used for kinds a partial unique index keeps to one unresolved alert per
        shipment (``SHIPMENT_DELAY``) or per vehicle (``PROLONGED_STOP``).
        """
        if vehicle_id is None and shipment_id is None:
            raise ValueError("vehicle_id or shipment_id is required")
        conditions = [Alert.type == type, Alert.status != AlertStatus.RESOLVED]
        if vehicle_id is not None:
            conditions.append(Alert.vehicle_id == vehicle_id)
        if shipment_id is not None:
            conditions.append(Alert.shipment_id == shipment_id)
        statement = (
            select(Alert)
            .where(and_(*conditions))
            .order_by(Alert.created_at.desc())
            .limit(1)
            .with_for_update()
        )
        return (await self._session.execute(statement)).scalar_one_or_none()

    def escalate(
        self,
        alert: Alert,
        severity: AlertSeverity,
        *,
        note: str,
        details: dict[str, Any] | None = None,
    ) -> None:
        """Raise ``alert``'s severity in place, keeping its status and history.

        The status does not change; the escalation is recorded as a history
        entry (``from_status == to_status``) so the timeline shows it.
        """
        alert.severity = severity
        if details:
            alert.details = {**(alert.details or {}), **details}
        self._session.add(
            AlertTransition(
                alert_id=alert.id,
                from_status=alert.status,
                to_status=alert.status,
                actor=SYSTEM_ACTOR,
                note=note,
            )
        )

    async def count_unresolved_by_type(self) -> dict[tuple[AlertType, AlertStatus], int]:
        rows = await self._session.execute(
            select(Alert.type, Alert.status, func.count())
            .where(Alert.status != AlertStatus.RESOLVED)
            .group_by(Alert.type, Alert.status)
        )
        return {(kind, status): int(count) for kind, status, count in rows.all()}

    async def resolve_ids(
        self, alert_ids: list[UUID], *, note_by_id: dict[UUID, str], now: datetime
    ) -> list[UUID]:
        """System-resolve specific alerts that are still unresolved."""
        if not alert_ids:
            return []
        alerts = (
            await self._session.execute(
                select(Alert)
                .where(Alert.id.in_(alert_ids), Alert.status != AlertStatus.RESOLVED)
                .order_by(Alert.id)
                .with_for_update()
            )
        ).scalars()
        resolved: list[UUID] = []
        for alert in alerts:
            self.apply_transition(
                alert,
                AlertStatus.RESOLVED,
                actor=SYSTEM_ACTOR,
                note=note_by_id.get(alert.id),
                now=now,
            )
            resolved.append(alert.id)
        return resolved
