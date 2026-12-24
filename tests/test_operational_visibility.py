"""Dependency health, database error metrics and identifiers in logs."""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Awaitable, Callable
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient
from pydantic import SecretStr
from sqlalchemy import text

from app.core.config import Settings
from app.core.context import bind_log_context, correlation_scope
from app.core.logging import CorrelationIdFilter, JsonFormatter
from app.infrastructure.database import create_engine
from app.main import app
from app.observability.dependencies import DependencyMonitor
from app.observability.metrics import DATABASE_ERRORS, DEPENDENCY_UP


def answers(*values: bool) -> Callable[[], Awaitable[bool]]:
    left = list(values)

    async def check() -> bool:
        return left.pop(0)

    return check


# --------------------------------------------------------------- dependencies
@pytest.mark.asyncio
async def test_each_dependency_is_reported_on_its_own() -> None:
    monitor = DependencyMonitor(
        {"database": answers(True, True), "redis": answers(False, True), "kafka": None}
    )
    assert monitor.report() == {"database": "unknown", "redis": "unknown", "kafka": "disabled"}

    await monitor.check()
    assert monitor.report() == {"database": "ok", "redis": "unavailable", "kafka": "disabled"}
    assert DEPENDENCY_UP.labels("redis")._value.get() == 0

    await monitor.check()
    assert monitor.report()["redis"] == "ok"
    assert DEPENDENCY_UP.labels("redis")._value.get() == 1


@pytest.mark.asyncio
async def test_a_check_that_hangs_or_fails_counts_as_unavailable() -> None:
    async def hangs() -> bool:
        await asyncio.sleep(3600)
        return True

    async def fails() -> bool:
        raise RuntimeError("driver bug")

    monitor = DependencyMonitor({"redis": hangs, "kafka": fails}, timeout_seconds=0.01)
    await monitor.check()
    assert monitor.report() == {"redis": "unavailable", "kafka": "unavailable"}


def test_the_dependency_report_is_not_a_probe_and_names_no_infrastructure() -> None:
    with TestClient(app) as client:
        client.app.state.dependencies = DependencyMonitor(  # type: ignore[attr-defined]
            {"database": None, "kafka": answers(False)}
        )
        asyncio.run(client.app.state.dependencies.check())  # type: ignore[attr-defined]
        response = client.get("/health/dependencies")
    assert response.status_code == 200  # an outage must not restart or drain the API
    assert response.json() == {
        "status": "degraded",
        "checks": {"database": "disabled", "kafka": "unavailable"},
    }


# ------------------------------------------------------------ database errors
@pytest.mark.asyncio
async def test_failed_database_operations_are_counted_by_kind() -> None:
    engine = create_engine(
        Settings(
            _env_file=None,
            database_url=SecretStr("postgresql+asyncpg://nobody@127.0.0.1:1/none"),
            db_connect_timeout_seconds=1,
        )
    )
    counter = DATABASE_ERRORS.labels("worker", "connection")
    before = counter._value.get()
    try:
        with pytest.raises(OSError):
            async with engine.connect() as connection:
                await connection.execute(text("SELECT 1"))
    finally:
        await engine.dispose()
    assert counter._value.get() == before + 1


# --------------------------------------------------------------------- logs
def rendered(message: str) -> dict[str, object]:
    record = logging.LogRecord("test", logging.INFO, __file__, 1, message, None, None)
    CorrelationIdFilter().filter(record)
    parsed: dict[str, object] = json.loads(JsonFormatter().format(record))
    return parsed


def test_log_lines_carry_the_identifiers_bound_to_the_work() -> None:
    organization_id, event_id = uuid4(), uuid4()
    with correlation_scope("req-1"):
        assert "organization_id" not in rendered("before")
        bind_log_context(organization_id=organization_id, event_id=event_id, shipment_id=None)
        line = rendered("inside")
    assert line["correlation_id"] == "req-1"
    assert line["organization_id"] == str(organization_id)
    assert line["event_id"] == str(event_id)
    assert "shipment_id" not in line
    with correlation_scope("req-2"):  # nothing leaks into the next request or message
        assert "organization_id" not in rendered("after")


def test_a_bound_identifier_cannot_replace_a_log_field() -> None:
    with correlation_scope("req-1"), pytest.raises(ValueError, match="message"):
        bind_log_context(message="spoofed")
