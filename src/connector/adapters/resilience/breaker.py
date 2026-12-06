"""CircuitBreaker per app, per process (LLD 6.6, D9).

closed -> open after `threshold` consecutive failures (default 5); while open every call fails at once with
AppUnavailable and never reaches the app; after `reset_s` (default 30 s) ONE probe is let through (half-open): success
closes the breaker, failure re-opens it. Only AppUnavailable and CallTimeout count as failures: an app that answers
401, 403, 429 or "this tool failed" is up.
"""

from collections.abc import Awaitable, Callable
from enum import IntEnum

from connector.platform.errors import AppUnavailable, CallTimeout
from connector.platform.observability import BREAKER_STATE
from connector.platform.ports import Clock


class BreakerState(IntEnum):
    CLOSED = 0
    HALF_OPEN = 1
    OPEN = 2


class CircuitBreaker:
    def __init__(
        self, app_id: str, clock: Clock, threshold: int = 5, reset_s: float = 30.0
    ) -> None:
        self.app_id = app_id
        self._clock = clock
        self._threshold = threshold
        self._reset_s = reset_s
        self._failures = 0
        self._opened_at = 0.0
        self._state = BreakerState.CLOSED
        self._probing = False
        BREAKER_STATE.labels(app_id).set(0)

    @property
    def state(self) -> BreakerState:
        return self._state

    def _set(self, state: BreakerState) -> None:
        self._state = state
        BREAKER_STATE.labels(self.app_id).set(int(state))

    def _now(self) -> float:
        return self._clock.now().timestamp()

    async def call[T](self, fn: Callable[[], Awaitable[T]]) -> T:
        if self._state is BreakerState.OPEN:
            if self._now() - self._opened_at >= self._reset_s and not self._probing:
                self._set(BreakerState.HALF_OPEN)
                self._probing = True
            else:
                raise AppUnavailable(
                    "this app is failing; not trying it for a moment", retry_after=self._retry_in()
                )
        elif self._state is BreakerState.HALF_OPEN:
            raise AppUnavailable("this app is being probed", retry_after=1)  # one probe at a time
        try:
            result = await fn()
        except (AppUnavailable, CallTimeout):
            self._failed()
            raise
        except BaseException:
            self._succeeded()  # the app answered (even with an error): it is up
            raise
        self._succeeded()
        return result

    def _retry_in(self) -> int:
        return max(1, int(self._reset_s - (self._now() - self._opened_at)))

    def _failed(self) -> None:
        self._probing = False
        self._failures += 1
        if self._state is BreakerState.HALF_OPEN or self._failures >= self._threshold:
            self._opened_at = self._now()
            self._set(BreakerState.OPEN)

    def _succeeded(self) -> None:
        self._probing = False
        self._failures = 0
        if self._state is not BreakerState.CLOSED:
            self._set(BreakerState.CLOSED)
