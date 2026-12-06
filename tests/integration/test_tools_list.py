"""POST /internal/v1/tools/list against a fake MCP server through the real stack."""

import asyncio
import statistics
import time
from datetime import timedelta
from uuid import uuid4

import pytest
from sqlalchemy.ext.asyncio import AsyncEngine

from connector.connections.domain import ConnStatus
from connector.platform.limits import PlanLimits
from tests.fakes.fake_mcp_server import HttpFailure
from tests.support import infra
from tests.support.mcp_env import mcp_env

CATALOGUE_NAMES = {
    "search",
    "fetch",
    "explode",
    "slow",
    "big",
}  # create_page is a write tool: hidden


async def test_nothing_connected_means_no_tools_and_no_calls(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        r = await env.list_tools(uuid4())
        assert r.status_code == 200 and r.json() == {"catalog_version": "test-catalog", "tools": []}
        assert env.server.requests_seen == []


async def test_only_catalogue_tools_are_shown_with_prefixed_names_and_our_text(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        user = uuid4()
        await env.add_connection(user, "notion")
        tools = (await env.list_tools(user)).json()["tools"]
        names = [t["name"] for t in tools]
        assert names == [
            f"notion__{n}" for n in ("search", "fetch", "explode", "slow", "big")
        ]  # catalogue order
        assert (
            "notion__extra_tool" not in names and "notion__create_page" not in names
        )  # extra and write: hidden
        search = tools[0]
        assert (
            search["description"]
            == "Search the user's workspace for a text query. Connected Notion account: acct."
        )  # ours, not the server's
        assert "The server's own description" not in str(tools)
        assert (
            search["user_description"] == "Search your workspace"
            and search["user_selectable"] is True
        )
        assert search["when_to_use"] and search["risk"] == "read" and search["app_id"] == "notion"
        assert tools[1]["user_selectable"] is False  # always sent explicitly
        import re

        assert all(re.fullmatch(r"[a-z0-9_-]{3,64}", n) for n in names)


async def test_schemas_are_trimmed(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        user = uuid4()
        await env.add_connection(user, "notion")
        # long descriptions and examples from the server are cut before they reach the analyzer prompt
        from connector.platform.records import RemoteTool

        conn = (await env.container.uow_factory().__aenter__()).connections  # noqa: F841 (just proves the repo opens)
        long = {
            "type": "object",
            "properties": {"q": {"type": "string", "description": "d" * 500, "examples": ["a"]}},
        }
        for_conn = await env.container.uow_factory().__aenter__()
        rec = (await for_conn.connections.list_for_user(user, live_only=True))[0]
        await env.cache.set_remote_tools(rec.id, "test-catalog", [RemoteTool("search", "x", long)])
        tool = (await env.list_tools(user)).json()["tools"][0]
        assert len(tool["parameters"]["properties"]["q"]["description"]) == 200
        assert "examples" not in tool["parameters"]["properties"]["q"]


async def test_the_github_like_app_sends_exactly_our_three_custom_headers(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        user = uuid4()
        await env.add_connection(user, "github")
        assert (await env.tool_names(user)) == [
            f"github__{n}" for n in ("search", "fetch", "explode", "slow", "big")
        ]
        assert env.server.custom_headers_seen() == {
            "x-mcp-toolsets",
            "x-mcp-tools",
            "x-mcp-readonly",
        }
        first = env.server.requests_seen[0]
        assert first["x-mcp-toolsets"] == "repos,issues" and first["x-mcp-readonly"] == "true"
        assert (
            first["x-mcp-tools"] == "search,fetch,explode,slow,big"
        )  # follows the catalogue's read tools
        assert first["authorization"] == "Bearer good-token" and first["user-agent"].startswith(
            "GranthanAI-Connector/"
        )


async def test_the_notion_like_app_sends_no_custom_headers(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        user = uuid4()
        await env.add_connection(user, "notion")
        await env.tool_names(user)
        assert env.server.custom_headers_seen() == set()


async def test_a_cache_hit_makes_no_mcp_call_and_a_generation_bump_rebuilds(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        user = uuid4()
        await env.add_connection(user, "notion")
        first = await env.tool_names(user)
        requests = len(env.server.requests_seen)
        assert requests > 0
        assert await env.tool_names(user) == first
        assert len(env.server.requests_seen) == requests  # served from the cache
        assert env.metrics.list_events == ["miss", "hit"]
        await env.cache.bump_user_generation(
            user
        )  # a connect, disconnect or status change does this
        env.server.requests_seen.clear()
        await env.cache.bump_user_generation(user)
        assert await env.tool_names(user) == first
        # the remote tool list (15 min) is still cached, so the rebuild does not ask the app again either
        assert env.server.requests_seen == []


async def test_a_new_catalogue_version_asks_the_app_again(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        user = uuid4()
        await env.add_connection(user, "notion")
        await env.tool_names(user)
        before = len(env.server.requests_seen)
        await env.cache.bump_user_generation(user)
        from dataclasses import replace

        newer = replace(env.container.catalog, version="newer")
        env.container.list_tools._fetcher.catalog = newer  # type: ignore[misc]
        env.container.list_tools._catalog = newer
        await env.tool_names(user)
        assert len(env.server.requests_seen) > before


async def test_one_app_down_still_returns_the_other_apps_tools(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        user = uuid4()
        await env.add_connection(
            user, "notion", token="stale-token", refresh=None
        )  # the app rejects this token
        await env.add_connection(user, "github")
        assert await env.tool_names(user) == [
            f"github__{n}" for n in ("search", "fetch", "explode", "slow", "big")
        ]


async def test_a_5xx_from_one_app_drops_only_that_apps_tools(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        user = uuid4()
        await env.add_connection(user, "notion")
        env.server.always_status = HttpFailure(500)
        r = await env.list_tools(user)
        assert (
            r.status_code == 200 and r.json()["tools"] == []
        )  # the list never fails because an app is down


async def test_a_needs_reauth_connection_contributes_no_tools(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        user = uuid4()
        await env.add_connection(user, "notion", status=ConnStatus.NEEDS_REAUTH)
        await env.add_connection(user, "github")
        names = await env.tool_names(user)
        assert names and all(n.startswith("github__") for n in names)


async def test_a_downgraded_plan_lists_only_the_oldest_usable_connections(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        user = uuid4()
        await env.add_connection(user, "github", age_days=0)
        await env.add_connection(user, "notion", age_days=5)
        env.entitlements.limits = PlanLimits(
            1, 0
        )  # back to Free: only the oldest connection counts
        names = await env.tool_names(user)
        assert names and all(n.startswith("github__") for n in names)


async def test_the_tool_cap_applies(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box, MAX_TOOLS_PER_USER=7) as env:
        user = uuid4()
        await env.add_connection(user, "notion")
        await env.add_connection(user, "github")
        names = await env.tool_names(user)
        assert len(names) == 7 and names[0] == "notion__search"  # catalogue order, then cut


async def test_fifty_concurrent_misses_make_one_mcp_session(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box, RATE_TOOL_LISTS_PER_MIN=1000) as env:
        user = uuid4()
        await env.add_connection(user, "notion")
        results = await asyncio.gather(*(env.list_tools(user) for _ in range(50)))
        assert all(r.status_code == 200 for r in results) and len({r.text for r in results}) == 1
        initializes = [r for r in env.server.requests_seen if r.get("mcp-session-id") is None]
        assert len(initializes) == 1  # a single session was opened for all 50 callers


async def test_the_list_route_needs_the_llm_token_and_rate_limits_per_user(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box, RATE_TOOL_LISTS_PER_MIN=5) as env:
        user = uuid4()
        no_auth = await env.client.post("/internal/v1/tools/list", json={"user_id": str(user)})
        admin = await env.client.post(
            "/internal/v1/tools/list", headers=env.admin, json={"user_id": str(user)}
        )
        assert no_auth.status_code == 401 and admin.status_code == 403
        bad = await env.client.post(
            "/internal/v1/tools/list", headers=env.llm, json={"user_id": "nope"}
        )
        assert bad.status_code == 422 and bad.json()["code"] == "INVALID_REQUEST"
        for _ in range(5):
            assert (await env.list_tools(user)).status_code == 200
        limited = await env.list_tools(user)
        assert (
            limited.status_code == 429
            and limited.json()["code"] == "RATE_LIMITED"
            and "retry-after" in limited.headers
        )


async def test_the_user_summary_route(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        user = uuid4()
        await env.add_connection(user, "notion")
        r = await env.client.get(f"/internal/v1/users/{user}/summary", headers=env.admin)
        assert r.status_code == 200
        (conn,) = r.json()["connections"]
        assert (
            conn["app_id"] == "notion"
            and conn["status"] == "active"
            and set(conn) == {"app_id", "status", "created_at", "last_used_at"}
        )
        assert (
            await env.client.get(f"/internal/v1/users/{user}/summary", headers=env.llm)
        ).status_code == 403


@pytest.mark.perf
async def test_p95_of_a_warm_list_is_under_30_ms(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box, RATE_TOOL_LISTS_PER_MIN=10000) as env:
        env.container.rate_limiter = _NoLimit()  # type: ignore[assignment]
        user = uuid4()
        await env.add_connection(user, "notion")
        await env.add_connection(user, "github")
        await env.tool_names(user)  # warm the cache
        samples = []
        for _ in range(200):
            started = time.perf_counter()
            r = await env.list_tools(user)
            samples.append((time.perf_counter() - started) * 1000)
            assert r.status_code == 200
        samples.sort()
        p95 = samples[int(len(samples) * 0.95) - 1]
        print(
            f"\nwarm tools/list over 200 calls: p50 {statistics.median(samples):.1f} ms, p95 {p95:.1f} ms, max {samples[-1]:.1f} ms"
        )
        assert p95 < 30


class _NoLimit:
    async def take(self, bucket: str, key: str):  # type: ignore[no-untyped-def]
        from connector.platform.records import RateDecision

        return RateDecision(True)


async def test_unused_import_guard() -> None:
    assert timedelta(0) == timedelta(0) and pytest
