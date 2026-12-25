"""Analytics responses.

Conventions: a rate is a fraction from 0 to 1 and always comes with its
numerator and denominator; a value that cannot be computed is ``null`` with a
``status`` that says why, never 0. Durations and distances name their unit.
"""

from __future__ import annotations

from datetime import date, datetime
from enum import StrEnum
from typing import Self
from uuid import UUID

from pydantic import BaseModel, Field

from app.models.enums import (
    DelayStatus,
    DriverAvailability,
    DriverStatus,
    LicenseStatus,
    ShipmentStatus,
    VehicleStatus,
)
from app.schemas.common import Page


class DataStatus(StrEnum):
    OK = "ok"
    #: Nothing, or too little, was measured in this period.
    INSUFFICIENT_DATA = "insufficient_data"


def _rounded(value: float | None, digits: int = 1) -> float | None:
    return None if value is None else round(float(value), digits)


class Rate(BaseModel):
    """A share of a stated whole."""

    value: float | None = Field(description="0 to 1; null without enough data.")
    numerator: float
    denominator: float
    status: DataStatus

    @classmethod
    def of(cls, numerator: float, denominator: float, *, minimum: int = 1) -> Self:
        enough = denominator > 0 and denominator >= minimum
        return cls(
            value=round(min(1.0, numerator / denominator), 4) if enough else None,
            numerator=round(numerator, 2),
            denominator=round(denominator, 2),
            status=DataStatus.OK if enough else DataStatus.INSUFFICIENT_DATA,
        )


class Distribution(BaseModel):
    """Average, median and 90th percentile of ``sample`` measured values."""

    mean: float | None
    median: float | None
    p90: float | None
    sample: int
    status: DataStatus

    @classmethod
    def of(cls, sample: int, mean: float | None, median: float | None, p90: float | None) -> Self:
        known = sample > 0
        return cls(
            mean=_rounded(mean) if known else None,
            median=_rounded(median) if known else None,
            p90=_rounded(p90) if known else None,
            sample=sample,
            status=DataStatus.OK if known else DataStatus.INSUFFICIENT_DATA,
        )


class Change(BaseModel):
    """One figure compared with the previous period."""

    current: float | None
    previous: float | None
    change: float | None = Field(description="current - previous")
    change_ratio: float | None = Field(description="Relative change; null if previous is 0.")

    @classmethod
    def of(cls, current: float | None, previous: float | None) -> Self:
        difference = None if current is None or previous is None else current - previous
        return cls(
            current=current,
            previous=previous,
            change=_rounded(difference, 4),
            change_ratio=(
                round(difference / previous, 4) if difference is not None and previous else None
            ),
        )


class PeriodRead(BaseModel):
    """Whole local days: from ``starts_at`` (included) to ``ends_at`` (excluded)."""

    first_day: date
    last_day: date
    timezone: str
    starts_at: datetime
    ends_at: datetime
    is_complete: bool = Field(description="False while the last day is still running.")


class Report(BaseModel):
    """What every analytics answer says about itself."""

    period: PeriodRead
    generated_at: datetime
    cached: bool = Field(default=False, description="Served from the short-lived cache.")


# -- fleet -------------------------------------------------------------------


class VehicleState(StrEnum):
    """What a vehicle is doing now. Every vehicle is in exactly one state."""

    #: Deactivated: status ``inactive``.
    OUT_OF_SERVICE = "out_of_service"
    MAINTENANCE = "maintenance"
    #: In service, but it has never sent a valid position.
    NEVER_REPORTED = "never_reported"
    #: In service, but the last position is too old to say anything about now.
    GPS_STALE = "gps_stale"
    MOVING = "moving"
    #: Standing still with a current position, on a delivery.
    STOPPED_ON_DELIVERY = "stopped_on_delivery"
    #: Standing still with a current position and nothing assigned.
    IDLE = "idle"
    #: Position is current, but movement was not evaluated (yet).
    MOVEMENT_UNKNOWN = "movement_unknown"


class FleetNow(BaseModel):
    """The fleet at ``as_of``; independent of the reporting period."""

    as_of: datetime
    total: int
    active: int
    in_maintenance: int
    deactivated: int
    gps_fresh: int = Field(description="Active vehicles with a current position.")
    gps_stale: int = Field(description="Active vehicles whose last position is too old.")
    gps_never_reported: int
    states: dict[VehicleState, int] = Field(description="Adds up to total.")
    maintenance_due: int = Field(description="Scheduled within the next days.")
    maintenance_overdue: int


class FleetActivity(BaseModel):
    vehicles_in_service: int = Field(description="In service at any time in the period.")
    vehicles_used: int = Field(description="Of those, with at least one trip.")
    vehicles_unused: int
    active_vehicle_rate: Rate = Field(description="vehicles_used / vehicles_in_service")
    utilization_rate: Rate = Field(description="Hours on trips / hours in service.")
    trips_completed: int
    trips_unfinished: int = Field(
        description="Started, end not known; not part of distance and hours."
    )
    distance_km: float
    operating_hours: float = Field(description="Duration of completed trips, stops included.")
    stopped_hours: float = Field(
        description="Observed stops of 3 minutes or more within those trips."
    )
    stops_not_observed: int = Field(
        description="Stops across a GPS gap; their time is not in stopped_hours."
    )
    prolonged_stops: int
    maintenance_completed: int


class VehicleRef(BaseModel):
    id: UUID
    registration_number: str
    vehicle_type: str
    status: VehicleStatus


class VehiclePerformance(BaseModel):
    vehicle: VehicleRef
    in_service_hours: float
    trips: int
    active_days: int = Field(description="Local days on which a trip started.")
    distance_km: float
    operating_hours: float
    stopped_hours: float
    utilization_rate: Rate


class FleetAnalytics(Report):
    now: FleetNow
    current: FleetActivity
    previous: FleetActivity | None = None
    vehicles: Page[VehiclePerformance]


# -- shipments -----------------------------------------------------------------


class ShipmentsNow(BaseModel):
    """All shipments at ``as_of``; independent of the reporting period."""

    as_of: datetime
    total: int
    by_status: dict[ShipmentStatus, int]
    open: int = Field(description="Neither delivered nor cancelled.")
    open_by_delay_status: dict[DelayStatus, int] = Field(
        description="Last evaluated delay status of open shipments."
    )
    open_past_deadline: int


class DueShipments(BaseModel):
    """What became of the shipments whose deadline was in the period, as known now."""

    due: int
    delivered_on_time: int
    delivered_late: int
    overdue: int = Field(description="Past the deadline and still open.")
    not_yet_due: int
    cancelled: int
    kept_rate: Rate = Field(
        description="delivered_on_time / (delivered_on_time + delivered_late + overdue)"
    )


class DelayBand(BaseModel):
    label: str
    from_minutes: int | None
    to_minutes: int | None
    shipments: int


class EtaAccuracy(BaseModel):
    """The arrival time announced an hour before delivery, against the actual one."""

    horizon_minutes: int
    absolute_error_minutes: Distribution
    bias_minutes: float | None = Field(description="Positive: arrived later than announced.")
    within_15_minutes: Rate
    within_30_minutes: Rate


class StatusTransition(BaseModel):
    from_status: str | None
    to_status: str
    count: int


class ShipmentOutcomes(BaseModel):
    created: int
    delivered: int
    cancelled: int
    success_rate: Rate = Field(description="delivered / (delivered + cancelled) in the period")
    on_time: int
    late: int
    delivered_without_deadline: int
    on_time_rate: Rate = Field(description="on_time / deliveries that had a deadline")
    due: DueShipments
    hours_to_delivery: Distribution = Field(description="From creation to delivery.")
    planned_hours: Distribution = Field(description="From creation to the deadline.")
    transit_hours: Distribution = Field(description="From the start of transit to delivery.")
    minutes_past_deadline: Distribution = Field(description="Negative: early.")
    delay_distribution: list[DelayBand]
    eta_accuracy: EtaAccuracy
    became_at_risk: int
    became_delayed: int
    became_severely_delayed: int
    transitions: list[StatusTransition]


class ShipmentAnalytics(Report):
    now: ShipmentsNow
    current: ShipmentOutcomes
    previous: ShipmentOutcomes | None = None
    cancellations_without_date: int = Field(
        description="Cancelled before cancellation times were recorded; in no period."
    )


# -- drivers -------------------------------------------------------------------


class DriversNow(BaseModel):
    as_of: datetime
    total: int
    active: int
    inactive: int
    available: int = Field(description="Active and available.")
    assigned: int = Field(description="Active, with a current delivery assignment.")
    unassigned: int
    licenses: dict[LicenseStatus, int] = Field(description="Active drivers by licence validity.")


class DriverActivity(BaseModel):
    assignments: int = Field(description="Assignments that started in the period.")
    deliveries: int
    on_time: int
    late: int
    not_attributable: int = Field(
        description="Deliveries left out of on_time_rate: no deadline, more than one driver, "
        "or assigned after the deadline."
    )
    on_time_rate: Rate = Field(description="on_time / (on_time + late)")
    average_minutes_late: float | None = Field(description="Of the late ones.")
    trips: int
    distance_km: float
    operating_hours: float


class DriversActivity(DriverActivity):
    drivers_with_deliveries: int


class DriverRef(BaseModel):
    id: UUID
    full_name: str
    status: DriverStatus
    availability: DriverAvailability
    license_status: LicenseStatus
    license_expires_on: date | None


class DriverPerformance(BaseModel):
    driver: DriverRef
    activity: DriverActivity


class DriverAnalytics(Report):
    now: DriversNow
    current: DriversActivity
    previous: DriversActivity | None = None
    drivers: Page[DriverPerformance]


# -- routes ----------------------------------------------------------------------


class RouteActivity(BaseModel):
    shipments_planned: int = Field(description="Shipments put on the route in the period.")
    deliveries: int
    on_time: int
    late: int
    on_time_rate: Rate
    average_minutes_late: float | None = Field(description="Of the late ones.")
    deviations: int
    shipments_deviated: int
    average_deviation_meters: float | None
    largest_deviation_meters: float | None
    planned_trip_hours: float | None
    average_trip_hours: float | None
    stops_per_trip: float | None
    prolonged_stops: int


class RouteRef(BaseModel):
    id: UUID
    name: str
    is_active: bool


class RoutePerformance(BaseModel):
    route: RouteRef
    activity: RouteActivity


class HotspotKind(StrEnum):
    PROLONGED_STOP = "prolonged_stop"
    ROUTE_DEVIATION = "route_deviation"


class Hotspot(BaseModel):
    """An area of about one kilometre in which something happened repeatedly."""

    kind: HotspotKind
    latitude: float
    longitude: float
    count: int
    vehicles: int


class RouteAnalytics(Report):
    current: RouteActivity
    previous: RouteActivity | None = None
    routes: Page[RoutePerformance]
    hotspots: list[Hotspot]


# -- overview, trends ----------------------------------------------------------------


class Overview(Report):
    """The headline figures, each compared with the previous period."""

    fleet: FleetNow
    shipments: ShipmentsNow
    drivers: DriversNow
    kpis: dict[str, Change]


class TrendPoint(BaseModel):
    first_day: date
    last_day: date
    is_complete: bool
    shipments_created: int = 0
    shipments_delivered: int = 0
    shipments_cancelled: int = 0
    delivered_on_time: int = 0
    delivered_late: int = 0
    on_time_rate: Rate
    became_delayed: int = 0
    vehicles_in_service: int = 0
    vehicles_used: int = 0
    active_vehicle_rate: Rate
    trips: int = 0
    distance_km: float = 0.0
    operating_hours: float = 0.0
    drivers_delivering: int = 0
    route_deviations: int = 0
    prolonged_stops: int = 0


class Trends(Report):
    interval: str
    points: list[TrendPoint]
    previous: list[TrendPoint] | None = None


# -- one vehicle, driver or shipment ----------------------------------------------------


class VehicleReport(Report):
    vehicle: VehicleRef
    state: VehicleState
    last_position_at: datetime | None
    current: FleetActivity
    previous: FleetActivity | None = None
    deliveries: ShipmentOutcomes
    trend: list[TrendPoint]


class DriverReport(Report):
    driver: DriverRef
    is_assigned: bool
    current: DriverActivity
    previous: DriverActivity | None = None
    trend: list[TrendPoint]


class ShipmentLeg(BaseModel):
    vehicle_id: UUID
    driver_id: UUID
    assigned_at: datetime
    ended_at: datetime | None


class ShipmentStep(BaseModel):
    from_status: str | None
    to_status: str
    changed_at: datetime


class ShipmentReport(BaseModel):
    """How one shipment went, from everything recorded about it."""

    generated_at: datetime
    shipment_id: UUID
    reference: str
    status: ShipmentStatus
    created_at: datetime
    deadline: datetime | None
    delivered_at: datetime | None
    minutes_past_deadline: float | None = Field(
        description="Of the delivery, or of now if it is open. Negative: before the deadline."
    )
    delay_status: DelayStatus = Field(description="Last evaluated.")
    hours_to_delivery: float | None
    planned_hours: float | None
    transit_hours: float | None
    history: list[ShipmentStep] = Field(description="Recorded changes after the creation.")
    history_is_complete: bool = Field(
        description="False when a change happened before changes were recorded."
    )
    legs: list[ShipmentLeg]
    trips: int
    distance_km: float
    stops: int
    prolonged_stops: int
    route_deviations: int
    eta_updates: int
    eta_error_minutes: float | None = Field(
        description="Actual minus the arrival announced an hour before."
    )
