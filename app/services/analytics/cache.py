"""A short-lived cache of finished answers, in Redis.

Isolation: the organization is part of the key, and the key is only built after
the caller was authenticated and authorized for that organization, so a removed
member or a suspended organization never gets this far.

Freshness: an answer is reused for ``ANALYTICS_CACHE_TTL_SECONDS`` at most.
Everything that changes its meaning (period, time zone, thresholds from the
organization's settings, filters, page) is part of the key as well, so a
changed setting takes effect at once and nothing has to be invalidated.

Redis is optional here: without it every answer is computed.
"""

from __future__ import annotations

import hashlib
import json
import logging
from uuid import UUID

from pydantic import BaseModel, ValidationError
from redis.asyncio import Redis
from redis.exceptions import RedisError

from app.observability.metrics import ANALYTICS_CACHE

logger = logging.getLogger(__name__)

#: Change it when the meaning or shape of an answer changes: during a rolling
#: deployment two versions share one Redis.
VERSION = 1


class AnalyticsCache:
    def __init__(self, redis: Redis | None, *, prefix: str, ttl_seconds: int) -> None:
        self._redis = redis if ttl_seconds > 0 else None
        self._prefix = prefix
        self._ttl = ttl_seconds

    def key(self, organization_id: UUID, report: str, parameters: dict[str, object]) -> str:
        canonical = json.dumps(parameters, sort_keys=True, default=str)
        digest = hashlib.sha256(canonical.encode()).hexdigest()
        return f"{self._prefix}:analytics:v{VERSION}:{organization_id}:{report}:{digest}"

    async def get[T: BaseModel](self, key: str, model: type[T]) -> T | None:
        if self._redis is None:
            return None
        try:
            stored = await self._redis.get(key)
            answer = None if stored is None else model.model_validate_json(stored)
        except (RedisError, OSError, TimeoutError, ValidationError) as exc:
            logger.warning("Analytics cache read failed (%s)", type(exc).__name__)
            ANALYTICS_CACHE.labels("error").inc()
            return None
        ANALYTICS_CACHE.labels("miss" if answer is None else "hit").inc()
        return answer

    async def put(self, key: str, answer: BaseModel) -> None:
        if self._redis is None:
            return
        try:
            await self._redis.set(key, answer.model_dump_json(), ex=self._ttl)
        except (RedisError, OSError, TimeoutError) as exc:
            logger.warning("Analytics cache write failed (%s)", type(exc).__name__)
            ANALYTICS_CACHE.labels("error").inc()
