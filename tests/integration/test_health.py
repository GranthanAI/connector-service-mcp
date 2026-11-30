import asyncio
import time

import httpx

from connector.adapters.clock import SystemClock
from connector.api.app_factory import create_app
from connector.app.ports import Probe
from connector.settings import Settings
from connector.wiring import Container


def ok() -> Probe:
    async def probe() -> None:
        return None

    return probe


def failing() -> Probe:
    async def probe() -> None:
        raise ConnectionRefusedError("db.internal:5432 refused")

    return probe


def hanging() -> Probe:
    async def probe() -> None:
        await asyncio.sleep(30)

    return probe


def client(**probes: Probe) -> httpx.AsyncClient:
    settings = Settings(_env_file=None, READY_PROBE_TIMEOUT_SECONDS=0.2)  # type: ignore[call-arg]
    container = Container(settings=settings, clock=SystemClock(), probes=probes)
    transport = httpx.ASGITransport(app=create_app(container))
    return httpx.AsyncClient(transport=transport, base_url="http://test")


async def test_healthz_is_up_even_when_everything_else_is_down() -> None:
    async with client(postgres=failing(), valkey=failing(), kafka=failing()) as c:
        r = await c.get("/healthz")
    assert r.status_code == 200
    assert r.json() == {"status": "ok"}


async def test_readyz_ok_when_all_probes_pass() -> None:
    async with client(postgres=ok(), valkey=ok(), kafka=ok()) as c:
        r = await c.get("/readyz")
    assert r.status_code == 200
    assert r.json() == {
        "status": "ok",
        "details": {"postgres": "ok", "valkey": "ok", "kafka": "ok"},
    }


async def test_readyz_503_when_postgres_fails() -> None:
    async with client(postgres=failing(), valkey=ok(), kafka=ok()) as c:
        r = await c.get("/readyz")
    assert r.status_code == 503
    assert r.json()["status"] == "not_ready"
    assert r.json()["details"]["postgres"] == "error"
    assert "refused" not in r.text  # the exception text is never exposed


async def test_readyz_200_degraded_when_only_valkey_fails() -> None:
    async with client(postgres=ok(), valkey=failing(), kafka=ok()) as c:
        r = await c.get("/readyz")
    assert r.status_code == 200
    assert r.json()["status"] == "degraded"
    assert r.json()["details"] == {"postgres": "ok", "valkey": "error", "kafka": "ok"}


async def test_readyz_200_degraded_when_only_kafka_fails() -> None:
    async with client(postgres=ok(), valkey=ok(), kafka=failing()) as c:
        r = await c.get("/readyz")
    assert r.status_code == 200
    assert r.json()["status"] == "degraded"
    assert r.json()["details"]["kafka"] == "error"


async def test_a_hanging_probe_is_cut_at_the_timeout() -> None:
    started = time.monotonic()
    async with client(postgres=hanging(), valkey=hanging(), kafka=hanging()) as c:
        r = await c.get("/readyz")
    assert time.monotonic() - started < 2  # probes run together, each cut at 0.2 s
    assert r.status_code == 503
    assert r.json()["details"] == {"postgres": "timeout", "valkey": "timeout", "kafka": "timeout"}


async def test_a_hanging_valkey_only_degrades() -> None:
    async with client(postgres=ok(), valkey=hanging(), kafka=ok()) as c:
        r = await c.get("/readyz")
    assert r.status_code == 200
    assert r.json()["details"]["valkey"] == "timeout"


async def test_correlation_id_is_echoed_or_generated() -> None:
    async with client(postgres=ok()) as c:
        echoed = await c.get("/healthz", headers={"X-Correlation-ID": "abc-123"})
        generated = await c.get("/healthz")
        unsafe = await c.get("/healthz", headers={"X-Correlation-ID": "bad value\twith spaces"})
    assert echoed.headers["x-correlation-id"] == "abc-123"
    assert len(generated.headers["x-correlation-id"]) == 36
    assert unsafe.headers["x-correlation-id"] != "bad value\twith spaces"


async def test_metrics_lists_the_connector_metrics() -> None:
    async with client(postgres=ok()) as c:
        r = await c.get("/metrics")
    assert r.status_code == 200
    for name in (
        "connector_tool_calls_total",
        "connector_breaker_state",
        "connector_audit_dropped_total",
    ):
        assert name in r.text
