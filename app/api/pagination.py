"""Shared query-parameter types for paginated list endpoints."""

from typing import Annotated

from fastapi import Query

from app.schemas.common import MAX_PAGE

__all__ = ["MAX_PAGE", "PageNumber"]

PageNumber = Annotated[
    int,
    Query(ge=1, le=MAX_PAGE, description=f"1-based page number (at most {MAX_PAGE})."),
]
