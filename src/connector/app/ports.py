"""Ports the use cases depend on. Phase 2 adds the rest (LLD 5.1); Phase 0 needs only the clock."""

from datetime import datetime
from typing import Protocol


class Clock(Protocol):
    def now(self) -> datetime:
        """Timezone-aware UTC."""
        ...


class Probe(Protocol):
    """A readiness check: returns when the dependency works, raises when it does not."""

    async def __call__(self) -> None: ...
