"""Build the intelligence engine's configuration from application settings.

The pure modules (:mod:`.eta`, :mod:`.delay`, :mod:`.movement`) own their
validation rules; settings validation calls :meth:`IntelligenceConfig.from_settings`
so a misconfiguration fails at startup, not on the first GPS event.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

from app.services.intelligence.delay import DelayConfig
from app.services.intelligence.eta import EtaConfig
from app.services.intelligence.movement import MovementConfig

if TYPE_CHECKING:
    from app.core.config import Settings


@dataclass(frozen=True, slots=True)
class IntelligenceConfig:
    enabled: bool
    planning_speed_kmph: float
    eta: EtaConfig
    delay: DelayConfig
    movement: MovementConfig
    at_risk_alerts: bool
    sweep_enabled: bool
    sweep_batch_size: int

    @classmethod
    def from_settings(cls, settings: Settings) -> IntelligenceConfig:
        return cls(
            enabled=settings.intelligence_enabled,
            planning_speed_kmph=settings.intelligence_planning_speed_kmph,
            eta=EtaConfig(
                default_speed_kmph=settings.intelligence_planning_speed_kmph,
                min_speed_kmph=settings.intelligence_eta_min_speed_kmph,
                max_speed_kmph=settings.intelligence_eta_max_speed_kmph,
                fresh_seconds=settings.intelligence_eta_fresh_seconds,
                stale_seconds=settings.intelligence_eta_stale_seconds,
                arrival_radius_m=settings.intelligence_arrival_radius_meters,
                change_event_seconds=settings.intelligence_eta_change_event_seconds,
            ),
            delay=DelayConfig(
                at_risk_margin_seconds=settings.intelligence_at_risk_margin_seconds,
                severe_delay_seconds=settings.intelligence_severe_delay_seconds,
                hysteresis_seconds=settings.intelligence_delay_hysteresis_seconds,
            ),
            movement=MovementConfig(
                moving_speed_kmph=settings.intelligence_moving_speed_kmph,
                stationary_radius_m=settings.intelligence_stationary_radius_meters,
                stop_min_seconds=settings.intelligence_stop_min_seconds,
                prolonged_stop_seconds=settings.intelligence_prolonged_stop_seconds,
                trip_end_stop_seconds=settings.intelligence_trip_end_stop_seconds,
                max_gap_seconds=settings.intelligence_max_gap_seconds,
                arrival_radius_m=settings.intelligence_arrival_radius_meters,
                # A plausibility filter must never reject what ingest accepted
                # as physically possible, nor exceed it.
                max_plausible_speed_kmph=min(250.0, settings.gps_max_speed_kmh),
            ),
            at_risk_alerts=settings.intelligence_at_risk_alerts_enabled,
            sweep_enabled=settings.intelligence_sweep_enabled,
            sweep_batch_size=settings.intelligence_sweep_batch_size,
        )
