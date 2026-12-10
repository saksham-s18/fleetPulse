"""Alert queries and the open -> acknowledged -> resolved lifecycle.

Allowed transitions::

    open -> acknowledged -> resolved
    open ----------------> resolved

Repeating the transition an alert has already made (acknowledging an
acknowledged alert, resolving a resolved one) is a harmless no-op that returns
the alert unchanged, so clients can retry safely. Going backwards, or
acknowledging a resolved alert, is a conflict (HTTP 409).
"""

from datetime import UTC, datetime
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from app.core.exceptions import ConflictError, InvalidQueryError, NotFoundError
from app.models.alert import Alert
from app.models.enums import AlertSeverity, AlertStatus, AlertType
from app.repositories.alert import AlertFilters, AlertRepository
from app.schemas.alert import (
    AlertAction,
    AlertDetail,
    AlertRead,
    AlertTransitionRead,
)
from app.schemas.common import Page
from app.security.context import current_actor_label, current_actor_user_id
from app.services.audit import AuditAction, AuditService
from app.services.pagination import build_page
from app.services.transactions import commit_session


class AlertService:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session
        self._alerts = AlertRepository(session)
        self._audit = AuditService(session)

    async def _require(self, alert_id: UUID, *, for_update: bool = False) -> Alert:
        alert = await self._alerts.get(alert_id, for_update=for_update)
        if alert is None:
            raise NotFoundError("Alert not found.")
        return alert

    async def _detail(self, alert: Alert) -> AlertDetail:
        history = await self._alerts.history(alert.id)
        return AlertDetail(
            **AlertRead.from_alert(alert).model_dump(),
            history=[AlertTransitionRead.from_transition(item) for item in history],
        )

    async def get(self, alert_id: UUID) -> AlertDetail:
        return await self._detail(await self._require(alert_id))

    async def list(
        self,
        *,
        page: int,
        page_size: int,
        status: AlertStatus | None = None,
        type: AlertType | None = None,
        severity: AlertSeverity | None = None,
        vehicle_id: UUID | None = None,
        shipment_id: UUID | None = None,
        geofence_id: UUID | None = None,
        created_from: datetime | None = None,
        created_to: datetime | None = None,
        unresolved_only: bool = False,
    ) -> Page[AlertRead]:
        if created_from is not None and created_to is not None and created_from > created_to:
            raise InvalidQueryError("created_from must not be after created_to.")
        filters = AlertFilters(
            status=status,
            type=type,
            severity=severity,
            vehicle_id=vehicle_id,
            shipment_id=shipment_id,
            geofence_id=geofence_id,
            created_from=created_from,
            created_to=created_to,
            unresolved_only=unresolved_only,
        )
        alerts, total = await self._alerts.list_page(
            filters, offset=(page - 1) * page_size, limit=page_size
        )
        return build_page([AlertRead.from_alert(alert) for alert in alerts], total, page, page_size)

    async def acknowledge(self, alert_id: UUID, action: AlertAction) -> AlertDetail:
        alert = await self._require(alert_id, for_update=True)
        if alert.status is AlertStatus.RESOLVED:
            await self._session.rollback()
            raise ConflictError("A resolved alert cannot be acknowledged.")
        if alert.status is AlertStatus.OPEN:
            actor_label = current_actor_label() or action.actor
            self._alerts.apply_transition(
                alert,
                AlertStatus.ACKNOWLEDGED,
                actor=actor_label,
                actor_user_id=current_actor_user_id(),
                note=action.note,
                now=datetime.now(UTC),
            )
            self._audit.record(
                AuditAction.ALERT_ACKNOWLEDGE,
                resource_type="alert",
                resource_id=alert.id,
                details={"note": action.note},
            )
            await commit_session(self._session)
        else:
            await self._session.rollback()  # already acknowledged: nothing to do
        return await self._detail(await self._require(alert_id))

    async def resolve(self, alert_id: UUID, action: AlertAction) -> AlertDetail:
        alert = await self._require(alert_id, for_update=True)
        if alert.status is not AlertStatus.RESOLVED:
            actor_label = current_actor_label() or action.actor
            self._alerts.apply_transition(
                alert,
                AlertStatus.RESOLVED,
                actor=actor_label,
                actor_user_id=current_actor_user_id(),
                note=action.note,
                now=datetime.now(UTC),
            )
            self._audit.record(
                AuditAction.ALERT_RESOLVE,
                resource_type="alert",
                resource_id=alert.id,
                details={"note": action.note},
            )
            await commit_session(self._session)
        else:
            await self._session.rollback()  # already resolved: nothing to do
        return await self._detail(await self._require(alert_id))
