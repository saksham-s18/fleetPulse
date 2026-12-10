"""Prometheus scrape endpoint of the API process.

The exposition contains operational counters only (no vehicle ids, URLs, event
ids or connection settings: label values are fixed enumerations and route
templates). It is still operational data, so expose it to the monitoring
network only, never publicly.
"""

from fastapi import APIRouter, Depends, Response

from app.api.security import require_metrics_access
from app.observability.metrics import CONTENT_TYPE, render_metrics

router = APIRouter(tags=["observability"])


@router.get(
    "/metrics",
    include_in_schema=False,
    summary="Prometheus metrics",
    response_class=Response,
    dependencies=[Depends(require_metrics_access)],
)
def metrics() -> Response:
    return Response(content=render_metrics(), media_type=CONTENT_TYPE)
