"""The real clock. Tests use tests.support.clock.FrozenClock."""

from datetime import UTC, datetime


class SystemClock:
    def now(self) -> datetime:
        return datetime.now(UTC)
