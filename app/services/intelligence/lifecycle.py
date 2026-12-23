"""Shipment lifecycle hooks: delivery and cancellation close the intelligence.

Called by :class:`app.services.shipment.ShipmentService` inside the status
change's own transaction, so the shipment can never be ``delivered`` while its
delay alert is still open (or the reverse).

* ``delivered``: the delay status becomes ``delivered`` (with ``delivered_late``
  or ``delivered_on_time`` evidence against the deadline), the unresolved
  ``SHIPMENT_DELAY`` alert is resolved, and the error of the last ETA is
  observed (``fleetpulse_intelligence_eta_error_seconds``).
* ``cancelled``: the unresolved ``SHIPMENT_DELAY`` alert is resolved; the last
  computed status is kept as history.
"""

from __future__ import annotations

from datetime import datetime

from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.models.enums import AlertStatus, AlertType, EtaConfidence, ShipmentStatus
from app.models.shipment import Shipment
from app.observability.metrics import ALERTS_RESOLVED_BY_SYSTEM, INTELLIGENCE_ETA_ERROR
from app.repositories.alert import SYSTEM_ACTOR, AlertRepository
from app.services.intelligence.config import IntelligenceConfig
from app.services.intelligence.delay import classify
from app.services.intelligence.engine import (
    apply_delay_change,
    delivery_window,
    lock_intelligence,
)


async def close_shipment_intelligence(
    session: AsyncSession,
    shipment: Shipment,
    *,
    now: datetime,
    correlation_id: str,
    config: IntelligenceConfig | None = None,
) -> None:
    config = config or IntelligenceConfig.from_settings(get_settings())
    if not config.enabled:
        return
    if shipment.status is ShipmentStatus.CANCELLED:
        alerts = AlertRepository(session)
        # At most one unresolved delay alert per shipment (partial unique index).
        alert = await alerts.find_unresolved(type=AlertType.SHIPMENT_DELAY, shipment_id=shipment.id)
        if alert is not None:
            alerts.apply_transition(
                alert,
                AlertStatus.RESOLVED,
                actor=SYSTEM_ACTOR,
                note="the shipment was cancelled",
                now=now,
            )
            ALERTS_RESOLVED_BY_SYSTEM.labels(AlertType.SHIPMENT_DELAY.value).inc()
        return
    if shipment.status is not ShipmentStatus.DELIVERED or shipment.delivered_at is None:
        return

    intelligence = await lock_intelligence(session, shipment.id)
    assert intelligence is not None  # waited for the lock
    if intelligence.eta_at is not None:
        INTELLIGENCE_ETA_ERROR.observe(
            abs((shipment.delivered_at - intelligence.eta_at).total_seconds())
        )
    assessment = classify(
        as_of=now,
        window=delivery_window(shipment),
        eta=intelligence.eta_at,
        confidence=EtaConfidence.HIGH,
        delivered_at=shipment.delivered_at,
        previous=intelligence.delay_status,
        config=config.delay,
    )
    await apply_delay_change(
        session,
        intelligence,
        assessment,
        eta=intelligence.eta_at,
        occurred_at=shipment.delivered_at,
        evaluated_at=now,
        correlation_id=correlation_id,
        config=config,
    )
