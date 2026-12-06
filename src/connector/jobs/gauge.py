"""P7d: the `connector_connections{app,status}` gauge, refreshed every 5 minutes by the worker with one GROUP BY."""

import asyncio
import contextlib
from collections.abc import Callable

import structlog

from connector.platform.observability import CONNECTIONS
from connector.platform.ports import UnitOfWork

log = structlog.get_logger("connector.gauge")
EVERY_S = 300.0


class ConnectionGauge:
    def __init__(self, uow_factory: Callable[[], UnitOfWork], known_apps: list[str]) -> None:
        self._uow_factory = uow_factory
        self._known_apps = known_apps
        self._seen: set[tuple[str, str]] = set()

    async def refresh(self) -> dict[tuple[str, str], int]:
        async with self._uow_factory() as uow:
            counts = await uow.maintenance.connection_counts()
        wanted = set(counts) | {
            (app, status)
            for app in self._known_apps
            for status in ("active", "needs_reauth", "revoked")
        }
        for app, status in wanted | self._seen:
            CONNECTIONS.labels(app, status).set(
                counts.get((app, status), 0)
            )  # gone groups drop to 0
        self._seen = wanted
        return counts

    async def run(self, stop: asyncio.Event, every_s: float = EVERY_S) -> None:
        while not stop.is_set():
            try:
                await self.refresh()
            except Exception as exc:
                log.warning("gauge_refresh_failed", error=type(exc).__name__)
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(stop.wait(), every_s)
