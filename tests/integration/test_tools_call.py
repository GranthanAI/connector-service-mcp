"""POST /internal/v1/tools/call: every step of CallTool against a fake MCP server."""

import asyncio
import time
from datetime import timedelta
from uuid import uuid4

from sqlalchemy.ext.asyncio import AsyncEngine

from connector.connections.domain import ConnStatus
from connector.platform.db import tables
from tests.fakes.fake_mcp_server import HttpFailure
from tests.support import infra
from tests.support.mcp_env import McpEnv, mcp_env

QUERY = "quarterly plans"


async def warmed(env: McpEnv, app: str = "notion", **conn_kw: object) -> tuple:  # type: ignore[type-arg]
    user = uuid4()
    conn = await env.add_connection(user, app, **conn_kw)  # type: ignore[arg-type]
    await env.tool_names(
        user
    )  # the app's tool list is now cached, so a call starts straight at the call itself
    env.server.requests_seen.clear()
    env.server.calls.clear()
    return user, conn


async def test_a_read_call_returns_the_text_and_is_audited_without_content(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        user, conn = await warmed(env)
        r = await env.call(
            user, "notion__search", {"query": QUERY}, request_message_id="m-1", trace_id="t-1"
        )
        assert r.status_code == 200 and r.headers["cache-control"] == "no-store"
        assert r.json() == {"status": "ok", "app_id": "notion", "tool": "notion__search",
                            "content": f"found 3 results for {QUERY}", "truncated": False, "result_chars": len(f"found 3 results for {QUERY}")}  # fmt: skip
        assert (
            env.server.calls == {"search": 1} and env.server.last_args["search"]["query"] == QUERY
        )
        (row,) = env.audit.rows
        assert (row.status, row.risk, row.app_id, row.tool) == (
            "ok",
            "read",
            "notion",
            "notion__search",
        )
        assert (
            row.user_id == user
            and row.connection_id == conn
            and row.request_message_id == "m-1"
            and row.trace_id == "t-1"
        )
        assert row.latency_ms >= 0 and row.result_chars == 35 and row.truncated is False
        assert QUERY not in repr(row) and "found" not in repr(row)  # metadata only
        assert ("notion", "notion__search", "ok") in env.metrics.calls


async def test_names_that_are_not_allowed_never_reach_the_app(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        user, _ = await warmed(env)
        for tool in (
            "notion__extra_tool",
            "notion__nope",
            "other__search",
            "search",
            "notion__",
        ):
            r = await env.call(user, tool, {})
            assert r.status_code in (403, 422), tool
            if r.status_code == 403:
                assert r.json()["code"] == "TOOL_NOT_ALLOWED", tool
        assert env.server.calls == {}  # nothing was called on the app
        assert {row.status for row in env.audit.rows} <= {"TOOL_NOT_ALLOWED", "WRITE_NOT_IN_PLAN"}
        # a write tool on a plan without writes is refused at planning, with its own code, and still never reaches the app
        r = await env.call(user, "notion__create_page", {"title": "x"})
        assert r.status_code == 403 and r.json()["code"] == "WRITE_NOT_IN_PLAN"
        assert env.server.calls == {}


async def test_not_connected_and_needs_reauth(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        stranger = await env.call(uuid4(), "notion__search", {"query": "x"})
        assert stranger.status_code == 404 and stranger.json()["code"] == "NOT_CONNECTED"
        user = uuid4()
        await env.add_connection(user, "notion", status=ConnStatus.NEEDS_REAUTH)
        r = await env.call(user, "notion__search", {"query": "x"})
        assert r.status_code == 409 and r.json()["code"] == "NEEDS_REAUTH"
        r = await env.call(
            user, "github__search", {"query": "x"}
        )  # a different app: not connected at all
        assert r.status_code == 404 and r.json()["code"] == "NOT_CONNECTED"
        assert env.server.calls == {}


async def test_another_users_connection_cannot_be_used(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        owner, other = await warmed(env), uuid4()
        r = await env.call(
            other, "notion__search", {"query": "x"}
        )  # tool names carry no connection id: user_id decides
        assert r.status_code == 404 and r.json()["code"] == "NOT_CONNECTED"
        assert env.server.calls == {} and owner[0] != other


async def test_bad_arguments_are_refused_before_the_app_is_called_and_the_message_has_no_values(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        user, _ = await warmed(env)
        r = await env.call(user, "notion__search", {})
        assert (
            r.status_code == 422
            and r.json()["code"] == "INVALID_ARGS"
            and r.json()["detail"] == "$.query: required"
        )
        r = await env.call(user, "notion__search", {"query": 12345, "limit": "SECRET-LIMIT"})
        assert r.status_code == 422 and "12345" not in r.text and "SECRET-LIMIT" not in r.text
        assert (
            "$.query: expected string" in r.json()["detail"]
            and "$.limit: expected integer" in r.json()["detail"]
        )
        assert env.server.calls == {}


async def test_an_app_error_result_is_tool_error_and_does_not_open_the_breaker(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        user, _ = await warmed(env)
        for _ in range(8):
            r = await env.call(user, "notion__explode", {})
            assert (
                r.status_code == 422
                and r.json()["code"] == "TOOL_ERROR"
                and len(r.json()["detail"]) <= 300
            )
        ok = await env.call(
            user, "notion__search", {"query": "x"}
        )  # the app is up: the breaker is closed
        assert ok.status_code == 200
        assert env.container.call_tool._guard.breaker("notion").state.name == "CLOSED"  # type: ignore[attr-defined]


async def test_a_401_once_forces_a_refresh_and_the_retry_succeeds(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        user, conn = await warmed(env)
        env.server.fail_next = [HttpFailure(401)]
        r = await env.call(user, "notion__search", {"query": "x"})
        assert r.status_code == 200 and r.json()["content"] == "found 3 results for x"
        assert (
            len(env.tokens.refreshes) == 1 and env.tokens.refreshes[0]["refresh_token"] == "RT-0"
        )  # a forced refresh
        async with env.container.uow_factory() as uow:
            assert (await uow.connections.get(conn)).status is ConnStatus.ACTIVE  # type: ignore[union-attr]


async def test_a_second_401_marks_the_connection_needs_reauth(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        user, conn = await warmed(env)
        gen = await env.cache.generation(user)
        env.server.fail_next = [HttpFailure(401), HttpFailure(401)]
        r = await env.call(user, "notion__search", {"query": "x"})
        assert r.status_code == 409 and r.json()["code"] == "NEEDS_REAUTH"
        async with env.container.uow_factory() as uow:
            assert (await uow.connections.get(conn)).status is ConnStatus.NEEDS_REAUTH  # type: ignore[union-attr]
        events = [
            e
            for e in await _rows(env, tables.connection_events, conn)
            if e.kind == "refresh_failed"
        ]
        assert events and events[0].details == {"reason": "second_401"}
        assert await env.cache.generation(user) == gen + 1
        again = await env.call(
            user, "notion__search", {"query": "x"}
        )  # and now it fails fast, without calling the app
        assert again.status_code == 409 and env.server.calls == {}
        assert [row.status for row in env.audit.rows] == ["NEEDS_REAUTH", "NEEDS_REAUTH"]


async def _rows(env: McpEnv, table, conn):  # type: ignore[no-untyped-def]
    import sqlalchemy as sa

    async with env.engine.connect() as c:
        return list((await c.execute(sa.select(table).where(table.c.connection_id == conn))).all())


async def test_a_429_carries_retry_after_and_is_not_a_breaker_failure(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        user, _ = await warmed(env)
        env.server.always_status = HttpFailure(429, {"Retry-After": "7"})
        for _ in range(7):
            r = await env.call(user, "notion__search", {"query": "x"})
            assert (
                r.status_code == 429
                and r.json()["code"] == "APP_RATE_LIMITED"
                and r.json()["retry_after"] == 7
            )
            assert r.headers["retry-after"] == "7"
        env.server.always_status = None
        assert (
            await env.call(user, "notion__search", {"query": "x"})
        ).status_code == 200  # the breaker never opened


async def test_a_403_from_the_app_is_tool_not_allowed_and_not_a_breaker_failure(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        user, _ = await warmed(env)
        env.server.always_status = HttpFailure(403)
        for _ in range(7):
            r = await env.call(user, "notion__search", {"query": "x"})
            assert (
                r.status_code == 403
                and r.json()["code"] == "TOOL_NOT_ALLOWED"
                and "app" in r.json()["detail"]
            )
        env.server.always_status = None
        assert (await env.call(user, "notion__search", {"query": "x"})).status_code == 200


async def test_a_slow_app_times_out_inside_the_budget(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(
        app_engine, valkey_box, MCP_CALL_TIMEOUT_S=1.0, TOOL_CALL_DEADLINE_S=12.0
    ) as env:
        user, _ = await warmed(env)
        started = time.monotonic()
        r = await env.call(user, "notion__slow", {"seconds": 30})
        assert (
            r.status_code == 504
            and r.json()["code"] == "TIMEOUT"
            and 0.9 <= time.monotonic() - started < 12
        )


async def test_the_total_deadline_holds_when_the_refresh_is_slow(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(
        app_engine, valkey_box, TOOL_CALL_DEADLINE_S=3.0, MCP_CALL_TIMEOUT_S=10.0
    ) as env:
        user, _ = await warmed(env)
        env.clock.advance(hours=9)  # the stored access token has expired: a refresh is needed first
        env.tokens.refresh_delay = 1.5
        started = time.monotonic()
        r = await env.call(user, "notion__slow", {"seconds": 30})
        elapsed = time.monotonic() - started
        assert r.status_code == 504 and r.json()["code"] == "TIMEOUT"
        assert (
            2.5 <= elapsed < 4.5
        )  # about 3 s (1.5 s refresh + the rest for the app), never the 10 s MCP timeout


async def test_the_per_user_rate_limit_allows_a_burst_of_ten_then_refuses_with_retry_after(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        user, _ = await warmed(env)
        codes = [
            (await env.call(user, "notion__fetch", {"id": str(i)})).status_code for i in range(12)
        ]
        assert codes[:10] == [200] * 10 and set(codes[10:]) == {
            429
        }  # 30/min with a burst of 10 (LLD 9)
        refused = await env.call(user, "notion__fetch", {"id": "x"})
        assert refused.json()["code"] == "RATE_LIMITED" and int(refused.headers["retry-after"]) >= 1
        assert (
            await env.call(uuid4(), "notion__fetch", {"id": "1"})
        ).status_code == 404  # another user: their own bucket


async def test_a_fourth_concurrent_call_for_one_user_is_rate_limited(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        user, _ = await warmed(env)
        results = await asyncio.gather(
            *(env.call(user, "notion__slow", {"seconds": 1.5}) for _ in range(4))
        )
        codes = sorted(r.status_code for r in results)
        assert codes == [200, 200, 200, 429]
        limited = next(r for r in results if r.status_code == 429)
        assert limited.json()["code"] == "RATE_LIMITED"
        after = await env.call(user, "notion__fetch", {"id": "1"})  # the slots were released
        assert after.status_code == 200


async def test_a_long_result_is_cut_at_the_limit_with_an_exact_note(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box, TOOL_RESULT_MAX_CHARS=1000) as env:
        user, _ = await warmed(env)
        r = await env.call(user, "notion__big", {"chars": 5000})
        body = r.json()
        assert r.status_code == 200 and body["truncated"] is True and body["result_chars"] == 5000
        kept, note = body["content"].split("\n[cut: ")
        assert len(kept) <= 1000 and kept.endswith("x")  # cut at a line break near the limit
        assert note == f"{5000 - len(kept)} more characters]"
        short = (await env.call(user, "notion__big", {"chars": 600})).json()
        assert (
            short["truncated"] is False
            and "[cut" not in short["content"]
            and short["result_chars"] == 600
        )
        assert env.audit.rows[0].truncated is True and env.audit.rows[0].result_chars == 5000


async def test_a_list_call_made_with_a_stale_token_refreshes_and_works(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        user = uuid4()
        await env.add_connection(user, "notion", token="stale-token", refresh="RT-0")
        names = await env.tool_names(
            user
        )  # the first request is a 401: one forced refresh, then it works
        assert names and len(env.tokens.refreshes) == 1


async def test_the_call_route_validates_its_input_and_needs_the_llm_token(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        user = str(uuid4())
        assert (await env.client.post("/internal/v1/tools/call", json={})).status_code == 401
        assert (
            await env.client.post("/internal/v1/tools/call", headers=env.admin, json={})
        ).status_code == 403
        for body in (
            {"user_id": user, "tool": "X!"},
            {"user_id": user, "tool": "ab"},
            {"user_id": "no", "tool": "notion__search"},
            {"tool": "notion__search"},
        ):
            r = await env.client.post("/internal/v1/tools/call", headers=env.llm, json=body)
            assert r.status_code == 422 and r.json()["code"] == "INVALID_REQUEST", body


async def test_timedelta_is_used() -> None:
    assert timedelta(seconds=1).total_seconds() == 1
