"""GPS ingestion and Redis live-location read endpoints."""

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Query, status

from app.api.dependencies import (
    DeviceIngestLimiterDep,
    GpsDuplicateGuardDep,
    GpsIngestServiceDep,
    IngestAuthorizerDep,
    LiveFleetDep,
    LiveLocationServiceDep,
)
from app.api.pagination import PageNumber
from app.api.security import require_permission
from app.core.exceptions import (
    ConflictError,
    EventInFlightError,
    NotFoundError,
    RateLimitedError,
)
from app.schemas.errors import ErrorResponse
from app.schemas.gps import GpsEvent, GpsIngestAck
from app.schemas.live_location import (
    DistanceUnit,
    LiveLocationPage,
    LiveLocationRead,
    NearbySearchResponse,
)
from app.security.permissions import Permission
from app.security.principal import Principal
from app.services.gps_dedupe import DuplicateCheck
from app.services.live_location import MAX_NEARBY_LIMIT, MAX_PAGE_SIZE

router = APIRouter(prefix="/locations", tags=["locations"])

# A resend that races the first submission retries after this many seconds.
IN_FLIGHT_RETRY_AFTER_SECONDS = 1

_READ = [Depends(require_permission(Permission.LOCATION_READ))]

_READ_ERROR_RESPONSES: dict[int | str, dict[str, object]] = {
    404: {"model": ErrorResponse, "description": "No live location exists for the vehicle."},
    422: {"model": ErrorResponse, "description": "A query parameter failed validation."},
    503: {
        "model": ErrorResponse,
        "description": "The Redis live-location projection is unavailable.",
    },
}


_INGEST_ERROR_RESPONSES: dict[int | str, dict[str, object]] = {
    401: {
        "model": ErrorResponse,
        "description": "Missing, invalid, revoked or expired credential.",
    },
    403: {
        "model": ErrorResponse,
        "description": "The credential may not report GPS for this vehicle (a device "
        "reporting another vehicle, or a shared credential reporting a vehicle that "
        "has a device identity).",
    },
    404: {"model": ErrorResponse, "description": "Vehicle or shipment not found."},
    409: {
        "model": ErrorResponse,
        "description": "Vehicle inactive, shipment not on the active assignment, a device "
        "reused an event id with a different payload (`conflict`), or the same event is "
        "still being accepted by an earlier request (`event_in_flight`, with Retry-After).",
    },
    422: {"model": ErrorResponse, "description": "The event failed validation."},
    429: {
        "model": ErrorResponse,
        "description": "Device submission rate or failed-authentication budget exceeded; "
        "honour Retry-After.",
    },
    503: {"model": ErrorResponse, "description": "Kafka did not acknowledge the event."},
}


@router.post(
    "",
    response_model=GpsIngestAck,
    status_code=status.HTTP_202_ACCEPTED,
    summary="Ingest a GPS event",
    responses=_INGEST_ERROR_RESPONSES,
)
async def ingest_location(
    # Resolved first, so unauthenticated requests never open a DB session.
    principal: Annotated[Principal, Depends(require_permission(Permission.GPS_INGEST))],
    payload: GpsEvent,
    service: GpsIngestServiceDep,
    authorizer: IngestAuthorizerDep,
    limiter: DeviceIngestLimiterDep,
    duplicates: GpsDuplicateGuardDep,
) -> GpsIngestAck:
    """Validate a GPS event and accept it through the temporary HTTP path.

    A ``202`` response means the event passed validation and was acknowledged
    by Kafka; it is not durably stored in PostgreSQL yet.

    Devices authenticate with ``X-Device-Token`` and may report only their own
    vehicle. Device submissions are rate limited per vehicle across all API
    replicas, and a resent event (same id, same payload) is acknowledged with
    ``duplicate: true`` without being published again.
    """
    if principal.is_device:
        retry_after = await limiter.acquire(f"vehicle:{principal.device_vehicle_id}")
        if retry_after is not None:
            raise RateLimitedError(
                "GPS submission rate exceeded for this device. Try again later.",
                retry_after=retry_after,
            )
    await authorizer.authorize(principal, payload)
    if not principal.is_device:
        return await service.ingest(payload)

    claim = await duplicates.claim(payload)
    if claim.check is DuplicateCheck.DUPLICATE:
        return GpsIngestAck(
            event_id=payload.event_id,
            vehicle_id=payload.vehicle_id,
            shipment_id=payload.shipment_id,
            duplicate=True,
        )
    if claim.check is DuplicateCheck.CONFLICT:
        await authorizer.record_conflict(payload)
        raise ConflictError(
            "This event id was already accepted with a different payload; "
            "a corrected observation needs a new event id."
        )
    if claim.check is DuplicateCheck.IN_FLIGHT:
        raise EventInFlightError(
            "This event is still being accepted by an earlier request; retry shortly.",
            headers={"Retry-After": str(IN_FLIGHT_RETRY_AFTER_SECONDS)},
        )
    try:
        ack = await service.ingest(payload)
    except BaseException:
        # Not acknowledged by Kafka: free the event id so the retry publishes.
        await duplicates.release(claim)
        raise
    await duplicates.accept(claim)
    return ack


@router.get(
    "/nearby",
    response_model=NearbySearchResponse,
    summary="Find nearby vehicles",
    description=(
        "Search the Redis GEO index for vehicles within a radius of a centre "
        "point. Results are ordered nearest first. Distances and the echoed "
        "radius use the requested unit. Stale locations are included by "
        "default; set `exclude_stale=true` to drop them from a bounded "
        "candidate window."
    ),
    responses=_READ_ERROR_RESPONSES,
    dependencies=_READ,
)
async def find_nearby_locations(
    service: LiveLocationServiceDep,
    fleet: LiveFleetDep,
    latitude: Annotated[
        float,
        Query(
            ge=-90,
            le=90,
            description="Centre latitude in decimal degrees (-90 to 90).",
        ),
    ],
    longitude: Annotated[
        float,
        Query(
            ge=-180,
            le=180,
            description="Centre longitude in decimal degrees (-180 to 180).",
        ),
    ],
    radius: Annotated[
        float,
        Query(gt=0, description="Positive search radius expressed in `unit`."),
    ],
    unit: Annotated[
        DistanceUnit,
        Query(description="Distance unit: metres (`m`), kilometres (`km`) or miles (`mi`)."),
    ] = DistanceUnit.KILOMETERS,
    limit: Annotated[
        int,
        Query(
            ge=1,
            le=MAX_NEARBY_LIMIT,
            description="Maximum number of vehicles to return (nearest first).",
        ),
    ] = 50,
    exclude_stale: Annotated[
        bool,
        Query(description="Exclude locations older than the configured stale threshold."),
    ] = False,
) -> NearbySearchResponse:
    """Return indexed vehicles within the radius, nearest first."""
    return await service.find_nearby_vehicles(
        latitude,
        longitude,
        radius,
        unit=unit,
        limit=limit,
        exclude_stale=exclude_stale,
        fleet=fleet,
    )


@router.get(
    "",
    response_model=LiveLocationPage,
    summary="List live vehicle locations",
    description=(
        "Return a page of latest locations from the Redis live-location "
        "projection. Ordering is deterministic for a fixed dataset (GEO index "
        "rank). The projection is live, so `total` is an instantaneous count "
        "and a vehicle may move between pages while a client paginates. "
        "Filtering by `is_stale` streams the whole GEO index in bounded "
        "batches; unfiltered paging reads only one page of hashes."
    ),
    responses=_READ_ERROR_RESPONSES,
    dependencies=_READ,
)
async def list_locations(
    service: LiveLocationServiceDep,
    fleet: LiveFleetDep,
    page: PageNumber = 1,
    page_size: Annotated[
        int,
        Query(
            ge=1,
            le=MAX_PAGE_SIZE,
            description="Items per page (default 20, capped by configuration).",
        ),
    ] = 20,
    is_stale: Annotated[
        bool | None,
        Query(description="Optional freshness filter; omit to include stale and fresh."),
    ] = None,
    vehicle_id: Annotated[
        UUID | None,
        Query(description="Optional vehicle UUID filter."),
    ] = None,
) -> LiveLocationPage:
    """Return a page of live locations with freshness metadata."""
    return await service.list_vehicle_locations(
        page=page,
        page_size=page_size,
        is_stale=is_stale,
        vehicle_id=vehicle_id,
        fleet=fleet,
    )


@router.get(
    "/{vehicle_id}",
    response_model=LiveLocationRead,
    summary="Get a vehicle's latest location",
    description=(
        "Read one vehicle's latest location from Redis, including freshness "
        "metadata. Returns 404 when the vehicle has never reported a location. "
        "The last known position is kept when a vehicle goes silent; it is "
        "reported as stale rather than removed."
    ),
    responses=_READ_ERROR_RESPONSES,
    dependencies=_READ,
)
async def get_vehicle_location(
    vehicle_id: UUID,
    service: LiveLocationServiceDep,
    fleet: LiveFleetDep,
) -> LiveLocationRead:
    """Return the latest live location for one vehicle."""
    visible = fleet is None or vehicle_id in fleet
    location = await service.get_vehicle_location(vehicle_id) if visible else None
    if location is None:
        raise NotFoundError("No live location found for this vehicle.")
    return location
