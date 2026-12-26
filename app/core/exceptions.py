"""Domain exceptions mapped to consistent HTTP error responses.

Services raise these exceptions instead of FastAPI's ``HTTPException`` so the
business layer stays independent of the web framework. The API error handlers
translate them into the public error envelope.
"""

from typing import Any


class FleetPulseError(Exception):
    """Base class for expected application errors."""

    status_code: int = 500
    code: str = "internal_error"

    def __init__(
        self,
        message: str,
        *,
        details: Any = None,
        headers: dict[str, str] | None = None,
    ) -> None:
        super().__init__(message)
        self.message = message
        self.details = details
        self.headers = headers


class AuthenticationError(FleetPulseError):
    """Credentials are missing, invalid, expired or no longer usable."""

    status_code = 401
    code = "unauthorized"

    def __init__(self, message: str = "Authentication required.") -> None:
        super().__init__(message, headers={"WWW-Authenticate": "Bearer"})


class AuthorizationError(FleetPulseError):
    """The authenticated principal lacks the required permission."""

    status_code = 403
    code = "forbidden"


class OrganizationRequiredError(FleetPulseError):
    """The user belongs to several organizations and named none of them."""

    status_code = 400
    code = "organization_required"


class OrganizationInactiveError(AuthorizationError):
    """The organization is suspended or closed."""

    code = "organization_inactive"


class RateLimitedError(FleetPulseError):
    """Too many failed authentication attempts; retry later."""

    status_code = 429
    code = "rate_limited"

    def __init__(self, message: str, *, retry_after: int) -> None:
        super().__init__(message, headers={"Retry-After": str(retry_after)})


class BadRequestError(FleetPulseError):
    """The request is syntactically valid but semantically invalid."""

    status_code = 400
    code = "bad_request"


class NotFoundError(FleetPulseError):
    """A requested entity does not exist."""

    status_code = 404
    code = "not_found"


class InvalidQueryError(FleetPulseError):
    """A query parameter is valid syntactically but outside configured limits.

    Used for bounds that are runtime configuration (for example the maximum
    nearby radius or page size) and therefore cannot be expressed as a static
    FastAPI ``Query`` constraint.
    """

    status_code = 422
    code = "validation_error"


class InvalidEventError(FleetPulseError):
    """A schema-valid event violates a runtime integrity rule (event time, speed).

    Mapped to the same ``422 validation_error`` envelope as schema failures,
    with the violated rule in ``details``.
    """

    status_code = 422
    code = "validation_error"


class ConflictError(FleetPulseError):
    """The request conflicts with current state or a uniqueness constraint."""

    status_code = 409
    code = "conflict"


class StaleUpdateError(ConflictError):
    """The record changed after the caller read it; saving would undo that change."""

    code = "stale_update"

    def __init__(self) -> None:
        super().__init__("Someone changed this in the meantime. Load it again, then save.")


class EventInFlightError(ConflictError):
    """The same GPS event is still being published by an earlier request."""

    code = "event_in_flight"


class ServiceUnavailableError(FleetPulseError):
    """A downstream delivery dependency is temporarily unavailable.

    Used when a validated GPS event cannot be handed to the ingestion
    pipeline (Kafka). The response never contains broker details.
    """

    status_code = 503
    code = "service_unavailable"
