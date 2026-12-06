"""DistributedLock: SET NX PX with a random owner token, released only by the owner (unlock.lua).

Valkey down: raises AppUnavailable. A refresh without a lock is never attempted (two refreshes would burn a
rotating refresh token and sign the user out).
"""

import asyncio
import random
import secrets
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

import structlog
from redis.asyncio import Redis

from connector.platform.errors import AppUnavailable
from connector.platform.observability import VALKEY_ERRORS
from connector.platform.valkey.client import VALKEY_DOWN, script_text

log = structlog.get_logger("connector.locks")


class ValkeyLock:
    def __init__(self, client: Redis) -> None:
        self._client = client
        self._unlock: Any = client.register_script(script_text("unlock.lua"))

    @asynccontextmanager
    async def hold(self, key: str, ttl_ms: int, wait_ms: int) -> AsyncIterator[bool]:
        token = secrets.token_hex(16)
        deadline = time.monotonic() + wait_ms / 1000
        got = False
        attempt = 0
        try:
            while True:
                got = bool(await self._client.set(key, token, nx=True, px=ttl_ms))
                if got:
                    break
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                attempt += 1
                backoff = min(0.2, 0.01 * (2 ** min(attempt, 5)))
                await asyncio.sleep(min(remaining, backoff * (0.5 + random.random())))
        except VALKEY_DOWN:
            VALKEY_ERRORS.labels("lock").inc()
            raise AppUnavailable("lock store unavailable") from None
        try:
            yield got
        finally:
            if got:
                try:
                    await self._unlock(keys=[key], args=[token])
                except VALKEY_DOWN:
                    VALKEY_ERRORS.labels("lock").inc()
                    log.warning("lock_release_failed")  # the TTL frees it
