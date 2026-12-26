"""The demo fleet: who, what and where. Everything in it is invented.

Times are relative to the *anchor*, the moment at which the seed was started, so
the fleet always has a past month and a present.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any

from simulator.scenarios import Path, Point

#: Vehicles, drivers and routes are this old. Shipments begin later.
IN_USE_SINCE = timedelta(days=38)

DEPOT: Point = (52.352, 13.315)


# -- routes ------------------------------------------------------------
@dataclass(frozen=True, slots=True)
class PlannedRoute:
    key: str
    name: str
    description: str
    #: The road, as a line that looks right on the map.
    path: tuple[Point, ...]
    #: Points of the path at which something happens, by their index.
    stops: tuple[tuple[int, str], ...]

    @property
    def length_km(self) -> float:
        return Path(self.path).length / 1000

    @property
    def destination(self) -> dict[str, Any]:
        return self._stop(*self.stops[-1])

    @property
    def origin(self) -> dict[str, Any]:
        return self._stop(*self.stops[0])

    @property
    def body(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "description": self.description,
            "stops": [self._stop(*stop) for stop in self.stops],
            "geometry": [list(point) for point in self.path],
        }

    def _stop(self, index: int, name: str) -> dict[str, Any]:
        latitude, longitude = self.path[index]
        return {"name": name, "latitude": latitude, "longitude": longitude}


ROUTES = (
    PlannedRoute(
        "hamburg",
        "Berlin to Hamburg",
        "Demo data. Long haul along the A10 and A24.",
        (
            DEPOT, (52.318, 13.2), (52.3, 13.0), (52.345, 12.86), (52.52, 12.87), (52.72, 12.9),
            (52.925, 12.8), (53.16, 12.48), (53.32, 11.73), (53.42, 11.2), (53.5, 10.75),
            (53.53, 10.3), (53.551, 9.994),
        ),
        ((0, "Berlin South depot"), (6, "Neuruppin parcel hub"), (7, "Wittstock service area"),
         (12, "Hamburg freight terminal")),
    ),
    PlannedRoute(
        "leipzig",
        "Berlin to Leipzig",
        "Demo data. Daily run along the A9.",
        (
            DEPOT, (52.318, 13.2), (52.29, 12.99), (52.12, 12.83), (51.93, 12.6), (51.78, 12.4),
            (51.6, 12.25), (51.44, 12.26), (51.34, 12.374),
        ),
        ((0, "Berlin South depot"), (3, "Bad Belzig branch"), (5, "Dessau warehouse"),
         (8, "Leipzig distribution centre")),
    ),
    PlannedRoute(
        "dresden",
        "Berlin to Dresden",
        "Demo data. Refrigerated goods along the A13.",
        (
            DEPOT, (52.318, 13.42), (52.3, 13.63), (52.1, 13.72), (51.87, 13.93), (51.6, 13.87),
            (51.37, 13.77), (51.21, 13.72), (51.05, 13.74),
        ),
        ((0, "Berlin South depot"), (2, "Königs Wusterhausen"), (4, "Lübbenau cold store"),
         (8, "Dresden wholesale market")),
    ),
    PlannedRoute(
        "oder",
        "Berlin to Frankfurt (Oder)",
        "Demo data. Regional run along the A12.",
        (
            DEPOT, (52.318, 13.42), (52.3, 13.63), (52.33, 13.9), (52.36, 14.06), (52.31, 14.35),
            (52.343, 14.551),
        ),
        ((0, "Berlin South depot"), (4, "Fürstenwalde works"), (6, "Frankfurt (Oder) branch")),
    ),
    PlannedRoute(
        "city",
        "Berlin city round",
        "Demo data. Parcels for shops in the centre.",
        (
            DEPOT, (52.41, 13.35), (52.4755, 13.3655), (52.5096, 13.376), (52.5219, 13.4132),
            (52.5105, 13.4348), (52.481, 13.435),
        ),
        ((0, "Berlin South depot"), (3, "Potsdamer Platz"), (4, "Alexanderplatz"),
         (5, "Friedrichshain"), (6, "Neukölln pick-up point")),
    ),
)  # fmt: skip


def route(key: str) -> PlannedRoute:
    return next(item for item in ROUTES if item.key == key)


# -- geofences ------------------------------------------------------------
@dataclass(frozen=True, slots=True)
class Zone:
    key: str
    body: dict[str, Any]


def _circle(key: str, name: str, centre: Point, radius: float, **more: Any) -> Zone:
    return Zone(
        key,
        {
            "name": name,
            "description": "Demo data.",
            "shape": "circle",
            "center_latitude": centre[0],
            "center_longitude": centre[1],
            "radius_meters": radius,
            **more,
        },
    )


_CITY = ((52.548, 13.388), (52.541, 13.43), (52.515, 13.475), (52.47, 13.45), (52.468, 13.36),
         (52.497, 13.285), (52.53, 13.3))  # fmt: skip

GEOFENCES = (
    _circle("depot", "Berlin South depot", DEPOT, 900.0, notify_on_enter=True),
    _circle("terminal", "Hamburg freight terminal", route("hamburg").path[-1], 1800.0,
            notify_on_enter=True),
    # Counts only vehicles that stay, not those that pass.
    _circle("leipzig", "Leipzig distribution centre", route("leipzig").path[-1], 1500.0,
            dwell_seconds=180, notify_on_exit=True),
    Zone(
        "city",
        {
            "name": "Berlin low-emission zone",
            "description": "Demo data.",
            "shape": "polygon",
            "vertices": [{"latitude": lat, "longitude": lon} for lat, lon in _CITY],
            "notify_on_enter": True,
            "notify_on_exit": True,
        },
    ),
)  # fmt: skip


# -- drivers ------------------------------------------------------------
@dataclass(frozen=True, slots=True)
class DemoDriver:
    key: str
    full_name: str
    license_class: str
    #: Days from now; negative is expired.
    license_days: int
    #: What changes once the deliveries of the past are done.
    later: dict[str, Any] = field(default_factory=dict)
    later_license_days: int | None = None

    def body(self, anchor: datetime) -> dict[str, Any]:
        number = DRIVERS.index(self) + 1
        account = self.full_name.lower().replace(" ", ".").replace("ü", "ue")
        return {
            "full_name": self.full_name,
            # 030 23125 000-999 is reserved for fiction by the German regulator.
            "phone": f"+49 30 23125 {100 + number}",
            "email": f"{account}@example.com",
            "license_number": f"DEMO-L-{number:04d}",
            "license_class": self.license_class,
            "license_issuing_country": "DE",
            "license_expires_on": _day(anchor, self.license_days),
        }

    def change(self, anchor: datetime) -> dict[str, Any] | None:
        changes = dict(self.later)
        if self.later_license_days is not None:
            changes["license_expires_on"] = _day(anchor, self.later_license_days)
        return changes or None


def _day(anchor: datetime, days: int) -> str:
    return (anchor + timedelta(days=days)).date().isoformat()


DRIVERS = (
    DemoDriver("lena", "Lena Hartwig", "CE", 900),
    DemoDriver("murat", "Murat Aksoy", "CE", 640),
    DemoDriver("jonas", "Jonas Feldmann", "CE", 410),
    DemoDriver("priya", "Priya Raman", "B", 1500),
    DemoDriver("tomasz", "Tomasz Wrona", "C", 300),
    DemoDriver("carla", "Carla Benedetti", "B", 760),
    # Runs out soon: a reminder.
    DemoDriver("nils", "Nils Ohlsen", "CE", 12),
    # Has run out, noticed while on leave. Nobody with an expired licence gets a delivery.
    DemoDriver("amira", "Amira Haddad", "C", 200, {"availability": "on_leave"}, -4),
)


# -- vehicles and their devices ------------------------------------------------------------
@dataclass(frozen=True, slots=True)
class DemoVehicle:
    key: str
    kind: str
    fuel: str
    capacity_kg: float
    volume_m3: float
    #: The usual driver.
    driver: str | None
    #: What it shows in the application.
    shows: str
    #: Reports while the traffic runs.
    reports: bool = False

    @property
    def number(self) -> int:
        return VEHICLES.index(self) + 1

    @property
    def body(self) -> dict[str, Any]:
        return {
            "registration_number": f"B-FP {100 + self.number}",
            "vehicle_type": self.kind,
            "capacity_kg": self.capacity_kg,
            "capacity_volume_m3": self.volume_m3,
            "fuel_type": self.fuel,
        }

    @property
    def device(self) -> dict[str, Any]:
        return {
            "serial_number": f"DEMO-GPS-{self.number:04d}",
            "label": f"Tracker of B-FP {100 + self.number}",
            "model": "RoadTrack 4G" if self.number % 3 else "RoadTrack Mini",
            "firmware_version": "2.4.1" if self.number % 4 else "2.3.0",
        }


VEHICLES = (
    DemoVehicle("v01", "truck", "diesel", 12000, 60, "lena", "on the road, on time", True),
    DemoVehicle("v02", "truck", "diesel", 18000, 82, "murat", "on the road, delayed", True),
    DemoVehicle("v03", "refrigerated_truck", "diesel", 9000, 45, "jonas",
                "on the road, severely delayed after a breakdown and a detour", True),
    DemoVehicle("v04", "van", "electric", 1100, 11, "priya", "delivering in the city", True),
    DemoVehicle("v05", "box_truck", "hybrid", 3500, 28, "tomasz", "on the road, on time", True),
    DemoVehicle("v06", "van", "petrol", 1300, 13, "carla",
                "parked at the depot, has a delivery for tomorrow", True),
    DemoVehicle("v07", "semi_trailer", "diesel", 24000, 90, "nils",
                "active, but silent since its last delivery"),
    DemoVehicle("v08", "flatbed", "diesel", 7500, 30, None, "in the workshop"),
    DemoVehicle("v09", "minibus", "cng", 900, 8, None, "out of service"),
    DemoVehicle("v10", "cargo_bike", "electric", 150, 1.5, None, "new, has never reported"),
)  # fmt: skip


# -- shipments ------------------------------------------------------------
@dataclass(frozen=True, slots=True)
class DemoShipment:
    number: int
    route: str
    outcome: str
    vehicle: str | None = None
    driver: str | None = None
    #: Before the anchor: when the vehicle left, or when the shipment was entered.
    before: timedelta = timedelta()
    #: Minutes left at the delivery; for the others, minutes from now to the deadline.
    spare_minutes: int = 0
    #: Whether the empty vehicle drives home afterwards.
    returns: bool = True

    @property
    def reference(self) -> str:
        return f"DEMO-{self.number}"


def _delivered(
    number: int, route: str, vehicle: str, driver: str, *, spare: int, returns: bool = True,
    **before: float,
) -> DemoShipment:  # fmt: skip
    return DemoShipment(
        number, route, "delivered", vehicle, driver, timedelta(**before), spare, returns
    )


def _under_way(
    number: int, route: str, vehicle: str, driver: str, *, minutes: int, due: int
) -> DemoShipment:
    return DemoShipment(
        number, route, "in_transit", vehicle, driver, timedelta(minutes=minutes), due
    )


SHIPMENTS = (
    _delivered(1001, "city", "v09", "carla", days=24, hours=2, spare=35),
    _delivered(1002, "hamburg", "v01", "lena", days=20, hours=4, spare=50),
    _delivered(1003, "leipzig", "v02", "murat", days=17, hours=3, spare=40),
    _delivered(1004, "dresden", "v03", "jonas", days=13, hours=5, spare=-75),
    _delivered(1005, "oder", "v05", "tomasz", days=11, hours=1, spare=20),
    _delivered(1006, "hamburg", "v01", "lena", days=9, hours=3, spare=-25),
    _delivered(1007, "dresden", "v08", "amira", days=8, hours=2, spare=30),
    _delivered(1008, "city", "v04", "priya", days=6, hours=4, spare=-12),
    _delivered(1009, "leipzig", "v07", "nils", days=3, hours=2, spare=45, returns=False),
    _delivered(1010, "oder", "v06", "carla", hours=22, spare=30),
    _delivered(1011, "city", "v04", "priya", hours=6, spare=15),
    DemoShipment(1012, "oder", "cancelled", before=timedelta(days=5)),
    _under_way(1013, "hamburg", "v01", "lena", minutes=130, due=300),
    _under_way(1014, "leipzig", "v02", "murat", minutes=75, due=25),
    _under_way(1015, "dresden", "v03", "jonas", minutes=160, due=-50),
    _under_way(1016, "city", "v04", "priya", minutes=24, due=150),
    _under_way(1017, "oder", "v05", "tomasz", minutes=42, due=170),
    DemoShipment(1018, "leipzig", "assigned", "v06", "carla", timedelta(hours=3), 26 * 60),
    DemoShipment(1019, "hamburg", "created", before=timedelta(hours=9), spare_minutes=30 * 60),
    DemoShipment(1020, "dresden", "created", before=timedelta(hours=2), spare_minutes=52 * 60),
)


# -- maintenance ------------------------------------------------------------
@dataclass(frozen=True, slots=True)
class Work:
    key: str
    vehicle: str
    kind: str
    title: str
    outcome: str
    #: Planned for, relative to the anchor; ``None`` is not planned yet.
    due: timedelta | None
    hours: float = 0
    notes: str | None = None
    finding: str | None = None

    def body(self, anchor: datetime) -> dict[str, Any]:
        return {
            "kind": self.kind,
            "title": self.title,
            "notes": self.notes,
            "scheduled_for": None if self.due is None else (anchor + self.due).isoformat(),
        }


MAINTENANCE = (
    Work("m01", "v01", "inspection", "Annual safety inspection", "completed",
         timedelta(days=-26), 3, finding="Passed. Tyres have 6 mm left."),
    Work("m02", "v03", "service", "Oil change and filters", "completed",
         timedelta(days=-21), 2.5, finding="Oil, oil filter and air filter replaced."),
    Work("m03", "v02", "service", "Brake service, front axle", "completed",
         timedelta(days=-12), 5, finding="Pads replaced, discs within limits."),
    Work("m04", "v05", "repair", "Replace tail lift hydraulics", "completed",
         timedelta(days=-7), 9, finding="Hydraulic pump replaced and tested under load."),
    Work("m05", "v08", "repair", "Gearbox leak", "in_progress", timedelta(hours=-20),
         notes="Waiting for a seal kit."),
    Work("m06", "v07", "inspection", "Trailer brake test", "scheduled", timedelta(days=-2)),
    Work("m07", "v02", "service", "Tachograph calibration", "scheduled", timedelta(days=2)),
    Work("m08", "v04", "service", "Battery health check", "scheduled", timedelta(days=20)),
    Work("m09", "v06", "other", "Refit shelving", "scheduled", None),
    Work("m10", "v10", "inspection", "Handover inspection", "cancelled", timedelta(days=-10),
         finding="Done by the dealer."),
)  # fmt: skip

#: Taken out of service, and when.
RETIRED = {"v09": timedelta(days=12)}
