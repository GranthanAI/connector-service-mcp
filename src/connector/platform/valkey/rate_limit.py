"""RateLimiter (token bucket) and ConcurrencyLimiter (semaphore of expiring slots).

Valkey down: both FAIL OPEN and count the failure (the chat matters more than a limit).
"""

import math
import secrets
import time
from collections.abc import AsyncIterator, Callable, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Any

from redis.asyncio import Redis

from connector.platform.observability import RATE_LIMITED, VALKEY_ERRORS
from connector.platform.records import RateDecision
from connector.platform.valkey.client import VALKEY_DOWN, script_text
from connector.platform.valkey.keys import KeyBuilder


@dataclass(frozen=True)
class Bucket:
    rate_per_second: float
    burst: int


def default_buckets(
    tool_calls_per_min: int, connects_per_hour: int, list_per_min: int = 120
) -> dict[str, Bucket]:
    """LLD 9: tool_calls_user 30/min burst 10; connect_user 10/hour; list_user 120/min."""
    return {
        "tool_calls_user": Bucket(tool_calls_per_min / 60, min(10, tool_calls_per_min)),
        "connect_user": Bucket(connects_per_hour / 3600, connects_per_hour),
        "list_user": Bucket(list_per_min / 60, list_per_min),
    }


def _now_ms() -> int:
    return int(time.time() * 1000)


class ValkeyRateLimiter:
    def __init__(
        self,
        client: Redis,
        keys: KeyBuilder,
        buckets: Mapping[str, Bucket],
        now_ms: Callable[[], int] = _now_ms,
    ) -> None:
        self._client = client
        self._keys = keys
        self._buckets = buckets
        self._now_ms = now_ms
        self._script: Any = client.register_script(script_text("token_bucket.lua"))

    async def take(self, bucket: str, key: str) -> RateDecision:
        cfg = self._buckets[bucket]  # an unknown bucket is a programming error
        try:
            allowed, retry_ms = await self._script(
                keys=[self._keys.rate(bucket, key)],
                args=[repr(cfg.rate_per_second / 1000), cfg.burst, self._now_ms(), 1],
            )
        except VALKEY_DOWN:
            VALKEY_ERRORS.labels("rate_limit").inc()
            return RateDecision(True)
        if int(allowed) == 1:
            return RateDecision(True)
        RATE_LIMITED.labels(bucket).inc()
        return RateDecision(False, math.ceil(int(retry_ms)) / 1000)


class ValkeyConcurrencyLimiter:
    def __init__(self, client: Redis, now_ms: Callable[[], int] = _now_ms) -> None:
        self._client = client
        self._now_ms = now_ms
        self._acquire: Any = client.register_script(script_text("semaphore_acquire.lua"))
        self._release: Any = client.register_script(script_text("semaphore_release.lua"))

    @asynccontextmanager
    async def slot(self, key: str, limit: int, ttl_ms: int) -> AsyncIterator[bool]:
        slot_id = secrets.token_hex(8)
        try:
            got = (
                int(await self._acquire(keys=[key], args=[limit, slot_id, self._now_ms(), ttl_ms]))
                == 1
            )
        except VALKEY_DOWN:
            VALKEY_ERRORS.labels("semaphore").inc()
            yield True  # fail open
            return
        try:
            yield got
        finally:
            if got:
                try:
                    await self._release(keys=[key], args=[slot_id])
                except VALKEY_DOWN:
                    VALKEY_ERRORS.labels("semaphore").inc()  # the slot expires on its own
