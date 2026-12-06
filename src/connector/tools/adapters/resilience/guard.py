"""ResilienceGuard: AppGuard over one bulkhead and one circuit breaker per app (created on first use, per process)."""

from collections.abc import Awaitable, Callable

from connector.platform.ports import Clock
from connector.tools.adapters.resilience.breaker import CircuitBreaker
from connector.tools.adapters.resilience.bulkhead import Bulkhead


class ResilienceGuard:
    def __init__(
        self, clock: Clock, max_concurrency: int, threshold: int = 5, reset_s: float = 30.0
    ) -> None:
        self._clock = clock
        self._max = max_concurrency
        self._threshold = threshold
        self._reset_s = reset_s
        self._breakers: dict[str, CircuitBreaker] = {}
        self._bulkheads: dict[str, Bulkhead] = {}

    def breaker(self, app_id: str) -> CircuitBreaker:
        if app_id not in self._breakers:
            self._breakers[app_id] = CircuitBreaker(
                app_id, self._clock, self._threshold, self._reset_s
            )
        return self._breakers[app_id]

    def bulkhead(self, app_id: str) -> Bulkhead:
        if app_id not in self._bulkheads:
            self._bulkheads[app_id] = Bulkhead(app_id, self._max)
        return self._bulkheads[app_id]

    async def run[T](self, app_id: str, fn: Callable[[], Awaitable[T]]) -> T:
        async with self.bulkhead(app_id).slot():
            return await self.breaker(app_id).call(fn)
