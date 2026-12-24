"""Pydantic response models for health probes."""

from typing import Literal

from pydantic import BaseModel, Field

from app.observability.dependencies import DependencyName, DependencyStatus


class LivenessResponse(BaseModel):
    """Response returned when the process is alive."""

    status: Literal["ok"] = "ok"


class DependenciesResponse(BaseModel):
    """Last observed state of each backend: a component name and a word."""

    status: Literal["ok", "degraded"]
    checks: dict[DependencyName, DependencyStatus]


class ReadinessResponse(BaseModel):
    """Response describing whether the service can accept traffic."""

    status: Literal["ready", "not_ready"]
    checks: dict[str, str] = Field(default_factory=dict)
