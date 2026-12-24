"""Health probe endpoints used by orchestrators and load balancers."""

from typing import Annotated

from fastapi import APIRouter, Depends, Request, Response, status
from sqlalchemy.ext.asyncio import AsyncEngine

from app.infrastructure.database import check_database, get_database_engine
from app.observability.dependencies import DependencyMonitor
from app.schemas.health import DependenciesResponse, LivenessResponse, ReadinessResponse

router = APIRouter(prefix="/health", tags=["health"])


@router.get(
    "/live",
    response_model=LivenessResponse,
    summary="Liveness probe",
    description="Report that the application process is running.",
)
def liveness() -> LivenessResponse:
    """Return a successful response while the process is alive.

    This probe never touches PostgreSQL, so a database outage cannot cause the
    process to be restarted.
    """
    return LivenessResponse()


@router.get(
    "/ready",
    response_model=ReadinessResponse,
    summary="Readiness probe",
    description="Report that the application can reach PostgreSQL.",
    responses={
        status.HTTP_503_SERVICE_UNAVAILABLE: {
            "model": ReadinessResponse,
            "description": "PostgreSQL is unavailable.",
        }
    },
)
async def readiness(
    response: Response,
    engine: Annotated[AsyncEngine, Depends(get_database_engine)],
) -> ReadinessResponse:
    """Return readiness based on actual database connectivity."""
    if await check_database(engine):
        return ReadinessResponse(status="ready", checks={"database": "ok"})

    response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE
    return ReadinessResponse(status="not_ready", checks={"database": "unavailable"})


@router.get(
    "/dependencies",
    response_model=DependenciesResponse,
    summary="State of the API's backends",
    description="For operators and dashboards, not for probes: always answers 200 with the "
    "result of the last periodic check. Redis or Kafka being unavailable degrades single "
    "features; only PostgreSQL decides readiness.",
)
def dependencies(request: Request) -> DependenciesResponse:
    monitor: DependencyMonitor = request.app.state.dependencies
    checks = monitor.report()
    return DependenciesResponse(
        status="degraded" if "unavailable" in checks.values() else "ok", checks=checks
    )
