"""Shared request/response schemas."""

from pydantic import BaseModel, ConfigDict, Field

# Highest accepted ``page`` on offset-paginated endpoints. Bounded so
# ``OFFSET (page - 1) * page_size`` always fits a PostgreSQL bigint (an
# unbounded value used to surface as a 500) and so deep offset scans stay
# cheap: 10,000 pages of the largest page size reach 2 million rows. Deeper
# traversal belongs to filters or the keyset-paginated endpoints.
MAX_PAGE = 10_000


#: Describes ``expected_updated_at``, the guard of updates against lost changes.
EXPECTED = (
    "The `updated_at` that was read before editing. If the record changed since, the request is "
    "refused with 409 `stale_update` instead of undoing that change."
)


class RequestModel(BaseModel):
    """Base model for request payloads with strict, normalised input."""

    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)


class Location(RequestModel):
    """A named geographic point used as a shipment origin or destination."""

    name: str = Field(min_length=1, max_length=200)
    latitude: float = Field(ge=-90, le=90)
    longitude: float = Field(ge=-180, le=180)


class Page[T](BaseModel):
    """A page of results plus pagination metadata."""

    items: list[T]
    total: int = Field(ge=0)
    page: int = Field(ge=1)
    page_size: int = Field(ge=1)
    pages: int = Field(ge=0)
