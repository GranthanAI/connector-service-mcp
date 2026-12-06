"""Bulkhead per app, per process (LLD 6.6, D9): at most `limit` calls in flight to one app. When it is full the call
is refused at once (RATE_LIMITED, retryable) instead of queueing, so one slow app cannot eat all the workers."""

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from connector.platform.errors import RateLimited
from connector.platform.observability import BULKHEAD_REJECTED


class Bulkhead:
    def __init__(self, app_id: str, limit: int) -> None:
        self.app_id = app_id
        self._limit = limit
        self._in_flight = 0

    @property
    def in_flight(self) -> int:
        return self._in_flight

    @asynccontextmanager
    async def slot(self) -> AsyncIterator[None]:
        if self._in_flight >= self._limit:
            BULKHEAD_REJECTED.labels(self.app_id).inc()
            raise RateLimited("too many calls to this app at once", retry_after=1)
        self._in_flight += 1
        try:
            yield
        finally:
            self._in_flight -= 1
            await asyncio.sleep(0)  # let a waiting task run
