"""The worker's small HTTP server (P8-worker): /healthz, /readyz and /metrics on WORKER_HEALTH_PORT.

No public routes and no business logic. A container platform asks `/readyz`: Postgres must answer, every Kafka consumer
must have partitions assigned, and the outbox relay must have completed a loop in the last 60 seconds. Anything else
is a 503 that names the failing part (never an exception text). `LagReporter` fills `consumer_lag{topic,partition,group}`
every 30 seconds.
"""

import asyncio
import contextlib
import time
from collections.abc import Callable, Sequence
from typing import Protocol

import structlog
import uvicorn
from fastapi import FastAPI, Response
from fastapi.responses import JSONResponse

from connector.platform.observability import CONSUMER_LAG, metrics_payload
from connector.platform.ports import Probe

log = structlog.get_logger("connector.worker_health")
RELAY_STALE_AFTER_S = 60.0
LAG_EVERY_S = 30.0


class RelayLike(Protocol):
    @property
    def last_ok_at(self) -> float | None: ...


class ConsumerLike(Protocol):
    @property
    def group_id(self) -> str: ...
    @property
    def assigned(self) -> bool: ...
    @property
    def failing(self) -> str | None: ...
    async def lag(self) -> dict[tuple[str, int], int]: ...


class WorkerHealth:
    def __init__(
        self,
        postgres: Probe,
        relay: RelayLike,
        consumers: Sequence[ConsumerLike],
        *,
        probe_timeout_s: float = 2.0,
        relay_stale_after_s: float = RELAY_STALE_AFTER_S,
        now: Callable[[], float] = time.monotonic,
        started_at: float | None = None,
    ) -> None:
        self._postgres = postgres
        self._relay = relay
        self._consumers = list(consumers)
        self._timeout = probe_timeout_s
        self._stale = relay_stale_after_s
        self._now = now
        self._started = started_at if started_at is not None else now()

    async def _postgres_ok(self) -> bool:
        try:
            await asyncio.wait_for(self._postgres(), self._timeout)
        except Exception:  # never put the exception text in the answer: it can carry host names
            return False
        return True

    def _relay_ok(self) -> bool:
        last = self._relay.last_ok_at
        reference = last if last is not None else self._started
        # a worker that has only just started has had no time to tick yet: give it the stale window from its start
        return self._now() - reference <= self._stale

    async def report(self) -> tuple[bool, dict[str, str]]:
        details = {
            "postgres": "ok" if await self._postgres_ok() else "error",
            "outbox_relay": "ok" if self._relay_ok() else "stale",
        }
        for c in self._consumers:
            details[f"consumer:{c.group_id}"] = (
                "ok" if c.assigned and c.failing is None else "not_assigned"
            )
        return all(v == "ok" for v in details.values()), details


def create_health_app(health: WorkerHealth) -> FastAPI:
    app = FastAPI(title="connector-worker health", docs_url=None, redoc_url=None, openapi_url=None)

    @app.get("/healthz")
    async def healthz() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/readyz")
    async def readyz() -> JSONResponse:
        ok, details = await health.report()
        return JSONResponse(
            {"status": "ok" if ok else "not_ready", "details": details},
            status_code=200 if ok else 503,
        )

    @app.get("/metrics")
    async def metrics() -> Response:
        body, content_type = metrics_payload()
        return Response(content=body, media_type=content_type)

    return app


class HealthServer:
    """Runs the health app with uvicorn inside the worker's event loop."""

    def __init__(self, app: FastAPI, host: str, port: int) -> None:
        self._server = uvicorn.Server(
            uvicorn.Config(
                app, host=host, port=port, log_level="warning", access_log=False, lifespan="off"
            )
        )

    async def run(self, stop: asyncio.Event) -> None:
        task = asyncio.create_task(self._server.serve(), name="health-server")
        await stop.wait()
        self._server.should_exit = True
        with contextlib.suppress(Exception):
            await asyncio.wait_for(task, 5)
        if not task.done():
            task.cancel()


class LagReporter:
    """consumer_lag{topic,partition,group}: end offset minus the committed offset, every 30 s."""

    def __init__(self, consumers: Sequence[ConsumerLike], every_s: float = LAG_EVERY_S) -> None:
        self._consumers = list(consumers)
        self._every = every_s

    async def report_once(self) -> None:
        for c in self._consumers:
            for (topic, partition), lag in (await c.lag()).items():
                CONSUMER_LAG.labels(topic, str(partition), c.group_id).set(lag)

    async def run(self, stop: asyncio.Event) -> None:
        while not stop.is_set():
            try:
                await self.report_once()
            except Exception as exc:
                log.warning("consumer_lag_failed", error=type(exc).__name__)
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(stop.wait(), self._every)
