"""Small in-process sliding-window limiter for failed logins.

FleetPulse deliberately avoids adding Redis as a mandatory dependency for
authentication. The limiter is therefore per process: behind multiple API
replicas each process enforces its own budget. This is documented as a
limitation; it still stops credential stuffing against a single instance and
never blocks requests based on user-controlled labels.
"""

import asyncio
import time
from collections.abc import Callable

_MAX_TRACKED_KEYS = 10_000


class LoginRateLimiter:
    def __init__(
        self,
        *,
        attempts: int,
        window_seconds: float,
        enabled: bool = True,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if attempts < 1:
            raise ValueError("attempts must be at least 1")
        if window_seconds <= 0:
            raise ValueError("window_seconds must be positive")
        self._attempts = attempts
        self._window = window_seconds
        self._enabled = enabled
        self._clock = clock
        self._failures: dict[str, list[float]] = {}
        self._lock = asyncio.Lock()

    async def retry_after(self, key: str) -> int | None:
        """Return seconds to wait when ``key`` is over budget, else ``None``."""
        if not self._enabled:
            return None
        async with self._lock:
            now = self._clock()
            attempts = self._recent(key, now)
            if len(attempts) < self._attempts:
                return None
            oldest = min(attempts)
            return max(1, int(self._window - (now - oldest)) + 1)

    async def record_failure(self, key: str) -> None:
        if not self._enabled:
            return
        async with self._lock:
            now = self._clock()
            self._recent(key, now)
            self._failures.setdefault(key, []).append(now)
            if len(self._failures) > _MAX_TRACKED_KEYS:
                self._prune_all(now)

    async def reset(self, key: str) -> None:
        if not self._enabled:
            return
        async with self._lock:
            self._failures.pop(key, None)

    def _recent(self, key: str, now: float) -> list[float]:
        cutoff = now - self._window
        attempts = [value for value in self._failures.get(key, ()) if value > cutoff]
        if attempts:
            self._failures[key] = attempts
        else:
            self._failures.pop(key, None)
        return attempts

    def _prune_all(self, now: float) -> None:
        cutoff = now - self._window
        for key in list(self._failures):
            kept = [value for value in self._failures[key] if value > cutoff]
            if kept:
                self._failures[key] = kept
            else:
                del self._failures[key]
        if len(self._failures) > _MAX_TRACKED_KEYS:
            self._failures.clear()
