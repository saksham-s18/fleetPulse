"""Rate limiters shared by every API replica through Redis.

Two shapes are needed:

- **Failure limiters** (failed logins, failed device authentications) count
  failures per key in a fixed window and refuse further attempts once the
  budget is spent. :class:`RedisFailureLimiter` keeps the counter in Redis so
  the budget is global across replicas.
- **Request limiters** (device GPS ingestion) smooth a sustained rate with a
  bounded burst. :class:`RedisRequestLimiter` implements GCRA (the generic
  cell-rate algorithm) in one Lua script: a single key per subject holding
  the "theoretical arrival time", read and updated atomically, using the Redis
  server clock so replica clock skew cannot widen the budget.

Redis is a rebuildable projection in FleetPulse, so a limiter must not turn a
Redis outage into an API outage. When Redis is unreachable (or not configured,
as in unit tests) each limiter falls back to an in-process equivalent whose
budget is the configured one divided by ``fallback_replicas``
(``RATE_LIMIT_FALLBACK_REPLICAS``, the most API processes that can run at
once), rounded down but never below one. While every process sees the outage
the fleet-wide total therefore stays at or under the configured limit. This
is *bounded*, not *equivalent*: a process that is added beyond
``fallback_replicas`` adds its own budget, a client's requests spread unevenly
over processes can be refused earlier than the shared limit would, and state
is lost when a process restarts. ``fleetpulse_rate_limit_backend_fallbacks_total``
records every fallback; ``FleetPulseRateLimitFallback`` alerts on it. Keys are
hashed before they reach Redis, so email addresses
and client addresses are never stored there in clear text.
"""

import asyncio
import hashlib
import logging
import time
from collections.abc import Awaitable, Callable
from typing import Any, Protocol, cast

from redis.asyncio import Redis
from redis.exceptions import RedisError

from app.observability.metrics import RATE_LIMIT_BACKEND_FALLBACKS, RATE_LIMIT_DECISIONS

logger = logging.getLogger(__name__)

RedisGetter = Callable[[], Redis | None]

_MAX_TRACKED_KEYS = 10_000


class FailureLimiter(Protocol):
    """Counts failures per key and reports how long a key must wait."""

    async def retry_after(self, key: str) -> int | None: ...

    async def record_failure(self, key: str) -> None: ...

    async def reset(self, key: str) -> None: ...


class RequestLimiter(Protocol):
    """Admits or refuses one request for a key."""

    async def acquire(self, key: str) -> int | None:
        """Return ``None`` when admitted, else whole seconds to wait."""
        ...


class LoginRateLimiter:
    """In-process sliding-window failure limiter (also the Redis fallback)."""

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


def _hashed(key: str) -> str:
    return hashlib.sha256(key.encode("utf-8")).hexdigest()[:32]


def _seconds(milliseconds: int) -> int:
    return max(1, -(-milliseconds // 1000))


_FAILURE_RECORD = """
local n = redis.call('INCR', KEYS[1])
if n == 1 or redis.call('PTTL', KEYS[1]) < 0 then
  redis.call('PEXPIRE', KEYS[1], ARGV[1])
end
return n
"""

_FAILURE_CHECK = """
local n = tonumber(redis.call('GET', KEYS[1]) or '0')
if n < tonumber(ARGV[1]) then return -1 end
local ttl = redis.call('PTTL', KEYS[1])
if ttl < 0 then return tonumber(ARGV[2]) end
return ttl
"""

# GCRA: KEYS[1] holds the theoretical arrival time (ms, Redis clock).
# ARGV[1] = emission interval T (ms); ARGV[2] = burst tolerance (ms).
_GCRA = """
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local interval = tonumber(ARGV[1])
local tolerance = tonumber(ARGV[2])
local tat = tonumber(redis.call('GET', KEYS[1]) or '0')
if tat < now then tat = now end
if tat - now > tolerance then
  return tat - now - tolerance
end
local new_tat = tat + interval
local ttl = new_tat - now
redis.call('SET', KEYS[1], string.format('%.0f', new_tat), 'PX', string.format('%.0f', ttl))
return -1
"""


async def _eval(client: Redis, script: str, key: str, *args: int) -> int:
    reply = await cast(Awaitable[Any], client.eval(script, 1, key, *(str(value) for value in args)))
    return int(reply)


def fallback_share(value: int, replicas: int) -> int:
    """One process's share of a fleet-wide budget (at least 1)."""
    if replicas < 1:
        raise ValueError("fallback replicas must be at least 1")
    return max(1, value // replicas)


def _record_fallback(name: str, exc: BaseException) -> None:
    RATE_LIMIT_BACKEND_FALLBACKS.labels(name).inc()
    logger.warning("Rate limiter %s fell back to in-process state (%s)", name, type(exc).__name__)


class RedisFailureLimiter:
    """Fixed-window failure counter shared through Redis."""

    def __init__(
        self,
        redis: RedisGetter,
        *,
        name: str,
        key_prefix: str,
        attempts: int,
        window_seconds: float,
        enabled: bool = True,
        fallback: LoginRateLimiter | None = None,
        fallback_replicas: int = 1,
    ) -> None:
        if attempts < 1:
            raise ValueError("attempts must be at least 1")
        if window_seconds <= 0:
            raise ValueError("window_seconds must be positive")
        self.fallback_attempts = fallback_share(attempts, fallback_replicas)
        self._redis = redis
        self._name = name
        self._prefix = f"{key_prefix}:ratelimit:{name}"
        self._attempts = attempts
        self._window_ms = max(1, int(window_seconds * 1000))
        self._enabled = enabled
        self._fallback = fallback or LoginRateLimiter(
            attempts=self.fallback_attempts, window_seconds=window_seconds, enabled=enabled
        )

    def _key(self, key: str) -> str:
        return f"{self._prefix}:{_hashed(key)}"

    async def retry_after(self, key: str) -> int | None:
        if not self._enabled:
            return None
        client = self._redis()
        if client is None:
            result = await self._fallback.retry_after(key)
        else:
            try:
                ttl = await _eval(
                    client, _FAILURE_CHECK, self._key(key), self._attempts, self._window_ms
                )
            except (RedisError, OSError, TimeoutError) as exc:
                _record_fallback(self._name, exc)
                result = await self._fallback.retry_after(key)
            else:
                result = None if ttl < 0 else _seconds(ttl)
        RATE_LIMIT_DECISIONS.labels(self._name, "allowed" if result is None else "limited").inc()
        return result

    async def record_failure(self, key: str) -> None:
        if not self._enabled:
            return
        client = self._redis()
        if client is None:
            await self._fallback.record_failure(key)
            return
        try:
            await _eval(client, _FAILURE_RECORD, self._key(key), self._window_ms)
        except (RedisError, OSError, TimeoutError) as exc:
            _record_fallback(self._name, exc)
            await self._fallback.record_failure(key)

    async def reset(self, key: str) -> None:
        if not self._enabled:
            return
        await self._fallback.reset(key)
        client = self._redis()
        if client is None:
            return
        try:
            await client.delete(self._key(key))
        except (RedisError, OSError, TimeoutError) as exc:
            _record_fallback(self._name, exc)


class InProcessRequestLimiter:
    """GCRA in process memory: the fallback for :class:`RedisRequestLimiter`."""

    def __init__(
        self,
        *,
        per_minute: int,
        burst: int,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if per_minute < 1 or burst < 1:
            raise ValueError("per_minute and burst must be at least 1")
        self._interval = 60.0 / per_minute
        self._tolerance = self._interval * (burst - 1)
        self._clock = clock
        self._tat: dict[str, float] = {}
        self._lock = asyncio.Lock()

    async def acquire(self, key: str) -> int | None:
        async with self._lock:
            now = self._clock()
            tat = max(self._tat.get(key, now), now)
            if tat - now > self._tolerance:
                return _seconds(int((tat - now - self._tolerance) * 1000))
            self._tat[key] = tat + self._interval
            if len(self._tat) > _MAX_TRACKED_KEYS:
                self._tat = {k: v for k, v in self._tat.items() if v > now}
                if len(self._tat) > _MAX_TRACKED_KEYS:
                    self._tat.clear()
            return None


class RedisRequestLimiter:
    """GCRA request limiter shared by every replica through Redis."""

    def __init__(
        self,
        redis: RedisGetter,
        *,
        name: str,
        key_prefix: str,
        per_minute: int,
        burst: int,
        enabled: bool = True,
        fallback: InProcessRequestLimiter | None = None,
        fallback_replicas: int = 1,
    ) -> None:
        if per_minute < 1 or burst < 1:
            raise ValueError("per_minute and burst must be at least 1")
        self.fallback_per_minute = fallback_share(per_minute, fallback_replicas)
        self.fallback_burst = fallback_share(burst, fallback_replicas)
        self._redis = redis
        self._name = name
        self._prefix = f"{key_prefix}:ratelimit:{name}"
        self._interval_ms = max(1, round(60_000 / per_minute))
        self._tolerance_ms = self._interval_ms * (burst - 1)
        self._enabled = enabled
        self._fallback = fallback or InProcessRequestLimiter(
            per_minute=self.fallback_per_minute, burst=self.fallback_burst
        )

    async def acquire(self, key: str) -> int | None:
        if not self._enabled:
            return None
        client = self._redis()
        if client is None:
            result = await self._fallback.acquire(key)
        else:
            try:
                wait_ms = await _eval(
                    client,
                    _GCRA,
                    f"{self._prefix}:{_hashed(key)}",
                    self._interval_ms,
                    self._tolerance_ms,
                )
            except (RedisError, OSError, TimeoutError) as exc:
                _record_fallback(self._name, exc)
                result = await self._fallback.acquire(key)
            else:
                result = None if wait_ms < 0 else _seconds(wait_ms)
        RATE_LIMIT_DECISIONS.labels(self._name, "allowed" if result is None else "limited").inc()
        return result
