"""The circuit breaker per app: five failures open it, an open breaker never reaches the fake server, one probe after 30 s."""

from uuid import uuid4

import pytest
from sqlalchemy.ext.asyncio import AsyncEngine

from connector.platform.errors import (
    AppRateLimited,
    AppUnavailable,
    CallTimeout,
    RateLimited,
    ToolFailed,
)
from connector.platform.observability import BREAKER_STATE, BULKHEAD_REJECTED
from connector.tools.adapters.resilience.breaker import BreakerState, CircuitBreaker
from connector.tools.adapters.resilience.bulkhead import Bulkhead
from tests.fakes.fake_mcp_server import HttpFailure
from tests.support import infra
from tests.support.clock import FrozenClock
from tests.support.mcp_env import McpEnv, mcp_env


async def warmed(env: McpEnv) -> tuple:  # type: ignore[type-arg]
    user = uuid4()
    await env.add_connection(user, "notion")
    await env.tool_names(user)
    env.server.requests_seen.clear()
    return user, None


async def test_five_failures_open_the_breaker_and_the_next_call_never_reaches_the_app(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        user, _ = await warmed(env)
        env.server.always_status = HttpFailure(500)
        for _ in range(5):
            r = await env.call(user, "notion__fetch", {"id": "1"})
            assert r.status_code == 502 and r.json()["code"] == "APP_UNAVAILABLE"
        reached = len(env.server.requests_seen)
        assert reached >= 5
        assert BREAKER_STATE.labels("notion")._value.get() == 2  # open

        env.server.always_status = None  # the app is back, but the breaker does not know yet
        r = await env.call(user, "notion__fetch", {"id": "1"})
        assert (
            r.status_code == 502
            and r.json()["code"] == "APP_UNAVAILABLE"
            and int(r.headers["retry-after"]) >= 1
        )
        assert (
            len(env.server.requests_seen) == reached
        )  # failed at once: no request left this process
        assert env.server.calls.get("fetch", 0) == 0

        env.clock.advance(seconds=29)
        assert (await env.call(user, "notion__fetch", {"id": "1"})).status_code == 502
        assert len(env.server.requests_seen) == reached
        env.clock.advance(seconds=2)  # 30 s since it opened: one probe goes through
        ok = await env.call(user, "notion__fetch", {"id": "1"})
        assert ok.status_code == 200 and env.server.calls["fetch"] == 1
        assert BREAKER_STATE.labels("notion")._value.get() == 0  # the probe closed it
        assert (await env.call(user, "notion__fetch", {"id": "2"})).status_code == 200


async def test_a_failing_probe_re_opens_the_breaker(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        user, _ = await warmed(env)
        env.server.always_status = HttpFailure(500)
        for _ in range(5):
            await env.call(user, "notion__fetch", {"id": "1"})
        env.clock.advance(seconds=31)
        probe = await env.call(user, "notion__fetch", {"id": "1"})  # the app is still down
        assert probe.status_code == 502
        reached = len(env.server.requests_seen)
        await env.call(user, "notion__fetch", {"id": "1"})
        assert len(env.server.requests_seen) == reached  # open again, for another 30 s
        assert env.container.call_tool._guard.breaker("notion").state is BreakerState.OPEN  # type: ignore[attr-defined]


async def test_breakers_are_per_app(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        user = uuid4()
        await env.add_connection(user, "notion")
        await env.add_connection(user, "github")
        await env.tool_names(user)
        env.server.always_status = HttpFailure(500)
        for _ in range(5):
            await env.call(user, "notion__fetch", {"id": "1"})
        env.server.always_status = None
        assert (
            await env.call(user, "github__fetch", {"id": "1"})
        ).status_code == 200  # another app: its own breaker
        assert (await env.call(user, "notion__fetch", {"id": "1"})).status_code == 502


# --- the breaker and bulkhead on their own ---


async def boom(error: Exception) -> None:
    raise error


async def test_only_unavailable_and_timeout_count_as_failures() -> None:
    clock = FrozenClock()
    breaker = CircuitBreaker("unit-a", clock, threshold=3)
    for error in (AppRateLimited("x"), ToolFailed("x"), RuntimeError("x"), AppRateLimited("x")):
        with pytest.raises(type(error)):
            await breaker.call(lambda e=error: boom(e))  # type: ignore[misc]
    assert breaker.state is BreakerState.CLOSED
    for error in (AppUnavailable("x"), CallTimeout("x"), AppUnavailable("x")):
        with pytest.raises(type(error)):
            await breaker.call(lambda e=error: boom(e))  # type: ignore[misc]
    assert breaker.state is BreakerState.OPEN


async def test_a_success_resets_the_failure_count() -> None:
    breaker = CircuitBreaker("unit-b", FrozenClock(), threshold=3)

    async def fine() -> str:
        return "ok"

    for _ in range(2):
        with pytest.raises(AppUnavailable):
            await breaker.call(lambda: boom(AppUnavailable("x")))
    assert await breaker.call(fine) == "ok"
    for _ in range(2):
        with pytest.raises(AppUnavailable):
            await breaker.call(lambda: boom(AppUnavailable("x")))
    assert breaker.state is BreakerState.CLOSED  # 2 + 2 failures, but never 3 in a row


async def test_only_one_probe_runs_at_a_time() -> None:
    clock = FrozenClock()
    breaker = CircuitBreaker("unit-c", clock, threshold=1, reset_s=30)
    with pytest.raises(AppUnavailable):
        await breaker.call(lambda: boom(AppUnavailable("x")))
    clock.advance(seconds=31)
    import asyncio

    release = asyncio.Event()

    async def probe() -> str:
        await release.wait()
        return "ok"

    first = asyncio.create_task(breaker.call(probe))
    await asyncio.sleep(0.01)
    assert breaker.state is BreakerState.HALF_OPEN
    with pytest.raises(AppUnavailable):  # a second caller while the probe is out
        await breaker.call(probe)
    release.set()
    assert await first == "ok" and breaker.state is BreakerState.CLOSED


async def test_the_bulkhead_refuses_when_full_and_counts_it() -> None:
    import asyncio

    bulkhead = Bulkhead("unit-d", limit=2)
    hold = asyncio.Event()

    async def occupy() -> None:
        async with bulkhead.slot():
            await hold.wait()

    tasks = [asyncio.create_task(occupy()) for _ in range(2)]
    await asyncio.sleep(0.01)
    assert bulkhead.in_flight == 2
    before = BULKHEAD_REJECTED.labels("unit-d")._value.get()
    with pytest.raises(RateLimited):
        async with bulkhead.slot():
            raise AssertionError("must not get a slot")
    assert BULKHEAD_REJECTED.labels("unit-d")._value.get() == before + 1
    hold.set()
    await asyncio.gather(*tasks)
    assert bulkhead.in_flight == 0
    async with bulkhead.slot():
        assert bulkhead.in_flight == 1


async def test_the_breaker_gauge_follows_the_state() -> None:
    clock = FrozenClock()
    breaker = CircuitBreaker("unit-e", clock, threshold=1, reset_s=10)
    assert BREAKER_STATE.labels("unit-e")._value.get() == 0
    with pytest.raises(AppUnavailable):
        await breaker.call(lambda: boom(AppUnavailable("x")))
    assert BREAKER_STATE.labels("unit-e")._value.get() == 2
