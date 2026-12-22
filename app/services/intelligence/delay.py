"""Delivery-window classification with hysteresis.

A shipment's *deadline* is ``latest_delivery_at`` when set, otherwise
``expected_delivery_at``. The classification, in order:

1. ``delivered`` - the shipment was delivered (on time or late is reported in
   the reasons, with the delay at delivery).
2. ``unknown`` - there is no deadline (``no_delivery_window``).
3. *Overdue* - the deadline has passed and the shipment is not delivered:
   ``delayed`` or ``severely_delayed`` by how late it already is. This needs no
   GPS at all, so a vehicle that went silent cannot hide a missed deadline.
4. ``unknown`` - no ETA, or an ETA of ``unknown`` confidence
   (``insufficient_telemetry``).
5. Otherwise, with ``delay = ETA - deadline``:

   ======================  ===============================================
   ``severely_delayed``    delay > ``severe_delay_seconds``
   ``delayed``             0 < delay <= ``severe_delay_seconds``
   ``at_risk``             -``at_risk_margin_seconds`` < delay <= 0
   ``on_time``             otherwise
   ======================  ===============================================

Hysteresis: getting *worse* is reported immediately; getting *better* requires
the delay to improve by ``hysteresis_seconds`` beyond the threshold. An ETA
hovering around a boundary therefore produces one transition, not a stream.

An ETA before ``earliest_delivery_at`` is reported as an ``early_arrival``
reason; it does not change the classification.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from app.models.enums import DelayStatus, EtaConfidence

#: Severity ranks of the four "live" classifications.
_RANK = {
    DelayStatus.ON_TIME: 0,
    DelayStatus.AT_RISK: 1,
    DelayStatus.DELAYED: 2,
    DelayStatus.SEVERELY_DELAYED: 3,
}


@dataclass(frozen=True, slots=True)
class DelayConfig:
    at_risk_margin_seconds: float = 900.0
    severe_delay_seconds: float = 3_600.0
    hysteresis_seconds: float = 300.0

    def __post_init__(self) -> None:
        if self.at_risk_margin_seconds < 0:
            raise ValueError("at_risk_margin_seconds must not be negative")
        if self.severe_delay_seconds <= 0:
            raise ValueError("severe_delay_seconds must be positive")
        if self.hysteresis_seconds < 0:
            raise ValueError("hysteresis_seconds must not be negative")


@dataclass(frozen=True, slots=True)
class DeliveryWindow:
    earliest: datetime | None = None
    expected: datetime | None = None
    latest: datetime | None = None

    @property
    def deadline(self) -> datetime | None:
        return self.latest or self.expected


@dataclass(frozen=True, slots=True)
class DelayAssessment:
    status: DelayStatus
    deadline: datetime | None
    #: Positive = late. ``None`` when it cannot be computed.
    delay_seconds: float | None
    reasons: tuple[dict[str, Any], ...] = field(default_factory=tuple)

    def explanation(self) -> dict[str, Any]:
        return {
            "status": self.status.value,
            "deadline": None if self.deadline is None else self.deadline.isoformat(),
            "delay_seconds": None if self.delay_seconds is None else round(self.delay_seconds),
            "reasons": list(self.reasons),
        }


def _raw(delay: float, config: DelayConfig) -> DelayStatus:
    if delay > config.severe_delay_seconds:
        return DelayStatus.SEVERELY_DELAYED
    if delay > 0:
        return DelayStatus.DELAYED
    if delay > -config.at_risk_margin_seconds:
        return DelayStatus.AT_RISK
    return DelayStatus.ON_TIME


def _with_hysteresis(
    delay: float, previous: DelayStatus | None, config: DelayConfig
) -> DelayStatus:
    raw = _raw(delay, config)
    if previous not in _RANK or _RANK[raw] >= _RANK[previous]:
        return raw
    damped = _raw(delay + config.hysteresis_seconds, config)
    best = raw if _RANK[damped] <= _RANK[raw] else damped
    return best if _RANK[best] <= _RANK[previous] else previous


def classify(
    *,
    as_of: datetime,
    window: DeliveryWindow,
    eta: datetime | None,
    confidence: EtaConfidence,
    delivered_at: datetime | None,
    previous: DelayStatus | None,
    config: DelayConfig,
) -> DelayAssessment:
    """Classify a shipment against its delivery window (see the module docstring)."""
    deadline = window.deadline
    if delivered_at is not None:
        delay = None if deadline is None else (delivered_at - deadline).total_seconds()
        reason = (
            {"code": "delivered", "message": "The shipment was delivered."}
            if delay is None
            else {
                "code": "delivered_late" if delay > 0 else "delivered_on_time",
                "message": f"Delivered {abs(round(delay))} s "
                f"{'after' if delay > 0 else 'before'} the deadline.",
            }
        )
        return DelayAssessment(DelayStatus.DELIVERED, deadline, delay, (reason,))
    if deadline is None:
        return DelayAssessment(
            DelayStatus.UNKNOWN,
            None,
            None,
            (
                {
                    "code": "no_delivery_window",
                    "message": "The shipment has no expected or latest delivery time.",
                },
            ),
        )

    overdue = (as_of - deadline).total_seconds()
    if overdue > 0:
        lateness = overdue
        if eta is not None and confidence is not EtaConfidence.UNKNOWN:
            lateness = max(overdue, (eta - deadline).total_seconds())
        status = _with_hysteresis(lateness, previous, config)
        return DelayAssessment(
            status,
            deadline,
            lateness,
            (
                {
                    "code": "deadline_passed",
                    "message": f"The deadline passed {round(overdue)} s ago and the "
                    "shipment is not delivered.",
                },
            ),
        )

    if eta is None or confidence is EtaConfidence.UNKNOWN:
        return DelayAssessment(
            DelayStatus.UNKNOWN,
            deadline,
            None,
            (
                {
                    "code": "insufficient_telemetry",
                    "message": "No reliable ETA: the vehicle position is missing or stale.",
                },
            ),
        )

    delay = (eta - deadline).total_seconds()
    status = _with_hysteresis(delay, previous, config)
    reasons: list[dict[str, Any]] = [
        {
            "code": "eta_vs_deadline",
            "message": f"ETA is {abs(round(delay))} s "
            f"{'after' if delay > 0 else 'before'} the deadline.",
        }
    ]
    if status is not _raw(delay, config):
        reasons.append(
            {
                "code": "hysteresis",
                "message": f"Kept '{status.value}' until the ETA improves by "
                f"{round(config.hysteresis_seconds)} s beyond the threshold.",
            }
        )
    if confidence is EtaConfidence.LOW:
        reasons.append({"code": "low_confidence", "message": "The ETA has low confidence."})
    if window.earliest is not None and eta < window.earliest:
        reasons.append(
            {
                "code": "early_arrival",
                "message": "The vehicle is expected before the earliest delivery time.",
            }
        )
    return DelayAssessment(status, deadline, delay, tuple(reasons))
