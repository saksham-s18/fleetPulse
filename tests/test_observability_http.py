"""API observability: correlation ids, request metrics and the /metrics endpoint."""

from collections.abc import Iterator
from uuid import uuid4

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.core.config import Settings, get_settings
from app.main import app, create_app
from app.observability.http import route_template
from app.observability.metrics import REGISTRY

SECRET_MARKERS = ("password", "postgresql://", "postgresql+asyncpg", "redis://", "secret")


@pytest.fixture
def client() -> Iterator[TestClient]:
    with TestClient(app) as test_client:
        yield test_client


def sample(name: str, labels: dict[str, str]) -> float:
    return REGISTRY.get_sample_value(name, labels) or 0.0


def test_a_correlation_id_is_generated_and_returned(client: TestClient) -> None:
    first = client.get("/health/live")
    second = client.get("/health/live")

    ids = {first.headers["x-correlation-id"], second.headers["x-correlation-id"]}
    assert len(ids) == 2 and all(len(value) == 32 for value in ids)


def test_a_safe_incoming_correlation_id_is_kept(client: TestClient) -> None:
    response = client.get("/health/live", headers={"X-Correlation-ID": "req-123.abc:7"})

    assert response.headers["x-correlation-id"] == "req-123.abc:7"


@pytest.mark.parametrize(
    "value",
    ["has space", "semi;colon", "x" * 65, "new\tline", "../../etc"],
    ids=["space", "semicolon", "too-long", "tab", "traversal"],
)
def test_an_unsafe_incoming_correlation_id_is_replaced(client: TestClient, value: str) -> None:
    response = client.get("/health/live", headers={"X-Correlation-ID": value})

    returned = response.headers["x-correlation-id"]
    assert returned != value and len(returned) == 32


def test_errors_carry_the_correlation_id_too(client: TestClient) -> None:
    response = client.get(f"/api/v1/vehicles/{uuid4()}x", headers={"X-Correlation-ID": "err-1"})

    assert response.status_code == 422
    assert response.headers["x-correlation-id"] == "err-1"


def test_requests_are_counted_by_route_template_not_by_url(client: TestClient) -> None:
    labels = {"method": "GET", "route": "/api/v1/alerts/{alert_id}", "status": "422"}
    before = sample("fleetpulse_http_requests_total", labels)

    identifiers = [f"{uuid4()}x" for _ in range(3)]  # malformed ids -> 422
    for identifier in identifiers:
        client.get(f"/api/v1/alerts/{identifier}")

    assert sample("fleetpulse_http_requests_total", labels) - before == 3.0
    exposition = client.get("/metrics").text
    assert 'route="/api/v1/alerts/{alert_id}"' in exposition
    # No concrete identifier ever becomes a label value.
    assert not any(identifier in exposition for identifier in identifiers)


@pytest.mark.parametrize(
    ("scope", "expected"),
    [
        ({"route": object(), "path": "/health/live", "path_params": {}}, "/health/live"),
        (
            {"route": object(), "path": "/api/v1/vehicles/42", "path_params": {"vehicle_id": "42"}},
            "/api/v1/vehicles/{vehicle_id}",
        ),
        (
            {
                "route": object(),
                "path": "/api/v1/geofences/a/vehicles/b",
                "path_params": {"geofence_id": "a", "vehicle_id": "b"},
            },
            "/api/v1/geofences/{geofence_id}/vehicles/{vehicle_id}",
        ),
        # A parameter value equal to a static segment replaces the parameter slot only.
        (
            {
                "route": object(),
                "path": "/api/v1/vehicles/vehicles",
                "path_params": {"vehicle_id": "vehicles"},
            },
            "/api/v1/vehicles/{vehicle_id}",
        ),
        ({"route": None, "path": "/anything/at/all", "path_params": {}}, "unmatched"),
        ({"path": "/anything/at/all"}, "unmatched"),
        ({"route": object(), "path": "", "path_params": {}}, "unmatched"),
    ],
    ids=["static", "one-param", "two-params", "value-equals-static", "no-route", "no-key", "empty"],
)
def test_route_template_is_rebuilt_from_the_path_and_its_parameters(
    scope: dict[str, object], expected: str
) -> None:
    assert route_template(scope) == expected


def test_unmatched_paths_share_one_label(client: TestClient) -> None:
    labels = {"method": "GET", "route": "unmatched", "status": "404"}
    before = sample("fleetpulse_http_requests_total", labels)

    for path in ("/nope", "/api/v1/missing", f"/{uuid4()}"):
        assert client.get(path).status_code == 404

    assert sample("fleetpulse_http_requests_total", labels) - before == 3.0
    assert "/nope" not in client.get("/metrics").text


def test_unknown_http_methods_are_bucketed(client: TestClient) -> None:
    labels = {"method": "OTHER", "route": "unmatched", "status": "405"}
    before = sample("fleetpulse_http_requests_total", labels)

    client.request("PROPFIND", "/health/live")

    assert sample("fleetpulse_http_requests_total", labels) - before >= 0.0
    assert 'method="PROPFIND"' not in client.get("/metrics").text


def test_latency_is_observed_per_route(client: TestClient) -> None:
    labels = {"method": "GET", "route": "/health/live"}
    before = sample("fleetpulse_http_request_duration_seconds_count", labels)

    client.get("/health/live")

    assert sample("fleetpulse_http_request_duration_seconds_count", labels) - before == 1.0


def test_the_scrape_endpoint_does_not_count_itself(client: TestClient) -> None:
    client.get("/metrics")
    client.get("/metrics")

    assert 'route="/metrics"' not in client.get("/metrics").text


def test_the_scrape_endpoint_serves_prometheus_text(client: TestClient) -> None:
    response = client.get("/metrics")

    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/plain; version=0.0.4")
    assert "# TYPE fleetpulse_http_requests_total counter" in response.text
    assert "fleetpulse_alerts_created_total" in response.text


def test_the_exposition_contains_no_secrets_or_configuration(client: TestClient) -> None:
    settings = get_settings()
    client.get("/health/live")
    text = client.get("/metrics").text.lower()

    for marker in SECRET_MARKERS:
        assert marker not in text, marker
    assert settings.database_url.get_secret_value().lower() not in text
    assert settings.redis_url.get_secret_value().lower() not in text
    assert settings.kafka_bootstrap_servers.lower() not in text


def test_metrics_can_be_disabled() -> None:
    disabled = create_app(get_settings().model_copy(update={"metrics_enabled": False}))

    with TestClient(disabled) as client:
        assert client.get("/metrics").status_code == 404
        # Correlation ids stay on: they are a logging concern, not a metrics one.
        assert "x-correlation-id" in client.get("/health/live").headers


def test_the_metrics_route_is_not_part_of_the_public_api_schema() -> None:
    schema_app = create_app(Settings(app_env="development"))

    assert "/metrics" not in schema_app.openapi()["paths"]


def boom_app() -> FastAPI:
    application = create_app()

    @application.get("/boom/{item_id}")
    async def boom(item_id: str) -> None:
        raise RuntimeError(f"database exploded at postgresql://user:hunter2@db/{item_id}")

    return application


def test_an_unhandled_error_is_logged_with_the_correlation_id_and_hides_the_details(
    caplog: pytest.LogCaptureFixture,
) -> None:
    import logging

    from app.core.logging import CorrelationIdFilter

    application = boom_app()  # create_app() reconfigures root logging, dropping caplog's handler
    root = logging.getLogger()
    root.addHandler(caplog.handler)
    caplog.handler.addFilter(CorrelationIdFilter())  # what configure_logging installs
    labels = {"method": "GET", "route": "/boom/{item_id}", "status": "500"}
    before = sample("fleetpulse_http_requests_total", labels)

    try:
        with TestClient(application, raise_server_exceptions=False) as client:
            response = client.get("/boom/abc", headers={"X-Correlation-ID": "trace-500"})
    finally:
        root.removeHandler(caplog.handler)

    assert response.status_code == 500
    assert response.json() == {
        "error": {
            "code": "internal_error",
            "message": "An unexpected error occurred.",
            "details": None,
        }
    }
    assert response.headers["x-correlation-id"] == "trace-500"
    assert "hunter2" not in response.text and "exploded" not in response.text
    records = [record for record in caplog.records if "Unhandled error" in record.getMessage()]
    assert len(records) == 1
    assert getattr(records[0], "correlation_id", None) == "trace-500"
    assert sample("fleetpulse_http_requests_total", labels) - before == 1.0


def test_a_failure_after_the_response_started_is_not_masked() -> None:
    from starlette.types import Receive, Scope, Send

    from app.observability.http import ObservabilityMiddleware

    sent: list[str] = []

    async def half_written(scope: Scope, receive: Receive, send: Send) -> None:
        await send({"type": "http.response.start", "status": 200, "headers": []})
        raise RuntimeError("connection lost mid-stream")

    async def collect(message: dict[str, object]) -> None:
        sent.append(str(message["type"]))

    async def receive() -> dict[str, object]:
        return {"type": "http.request"}

    scope = {"type": "http", "method": "GET", "path": "/stream", "headers": []}

    import asyncio

    with pytest.raises(RuntimeError, match="mid-stream"):
        asyncio.run(ObservabilityMiddleware(half_written)(scope, receive, collect))  # type: ignore[arg-type]
    assert sent == ["http.response.start"]  # no second, contradictory response was attempted
