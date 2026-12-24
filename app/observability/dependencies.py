"""Periodic checks of the API's backends, for operators.

Not a probe. Liveness ignores dependencies, readiness asks only for the one
nothing works without (PostgreSQL). Redis and Kafka failures degrade single
features, so they are *reported*: as ``fleetpulse_dependency_up`` and by
``GET /health/dependencies``, which serves the last result and therefore cannot
be used to put load on a struggling backend.
"""

import asyncio
import logging
from collections.abc import Awaitable, Callable, Mapping
from typing import Literal

from app.observability.metrics import DEPENDENCY_UP

logger = logging.getLogger(__name__)

DependencyCheck = Callable[[], Awaitable[bool]]
DependencyName = Literal["database", "redis", "kafka"]
DependencyStatus = Literal["ok", "unavailable", "disabled", "unknown"]


class DependencyMonitor:
    """Knows the last observed state of every backend."""

    def __init__(
        self,
        checks: Mapping[DependencyName, DependencyCheck | None],
        *,
        interval_seconds: float = 15.0,
        timeout_seconds: float = 5.0,
    ) -> None:
        self._checks = {name: check for name, check in checks.items() if check is not None}
        self._interval = interval_seconds
        self._timeout = timeout_seconds
        self._states: dict[DependencyName, DependencyStatus] = {
            name: "disabled" if check is None else "unknown" for name, check in checks.items()
        }

    def report(self) -> dict[DependencyName, DependencyStatus]:
        return dict(self._states)

    async def check(self) -> None:
        """Check every backend once, all at the same time."""
        await asyncio.gather(*(self._check(name, check) for name, check in self._checks.items()))

    async def run(self) -> None:
        """Check for ever; the owner cancels the task."""
        while True:
            await self.check()
            await asyncio.sleep(self._interval)

    async def _check(self, name: DependencyName, check: DependencyCheck) -> None:
        try:
            healthy = await asyncio.wait_for(check(), self._timeout)
        except Exception as exc:  # whatever the client raised, it did not answer
            logger.warning("Dependency check of %s failed (%s)", name, type(exc).__name__)
            healthy = False
        self._states[name] = "ok" if healthy else "unavailable"
        DEPENDENCY_UP.labels(name).set(1 if healthy else 0)
