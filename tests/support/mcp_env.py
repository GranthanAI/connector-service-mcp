"""An environment for the tool tests: a fake MCP server, a catalogue with a "notion-like" and a "github-like" app that
both point at it, the real use cases, routes, Postgres, Valkey (throwaway namespace) and cipher; refresh is faked."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import datetime, timedelta
from uuid import UUID, uuid4

import httpx
from sqlalchemy.ext.asyncio import AsyncEngine

from connector.api.app_factory import create_app
from connector.connections.domain import ConnStatus
from connector.connectors.domain import AppSpec, Catalog, Risk, ToolSpec
from connector.oauth.domain.tokens import TokenSet
from connector.platform.aad import aad_credentials
from connector.platform.db.uow import SqlUnitOfWork
from connector.platform.limits import PlanLimits
from connector.platform.ports import AuditSink
from connector.platform.records import ConnectionRecord, CredentialRecord
from connector.platform.valkey.client import make_client
from connector.platform.valkey.keys import KeyBuilder
from connector.platform.valkey.locks import ValkeyLock
from connector.platform.valkey.rate_limit import (
    ValkeyConcurrencyLimiter,
    ValkeyRateLimiter,
    default_buckets,
)
from connector.platform.valkey.tool_cache import ValkeyToolCache
from connector.platform.valkey.write_counter import ValkeyWriteCounterStore
from connector.platform.wiring import Container
from tests.fakes.fake_mcp_server import FakeMcpServer
from tests.fakes.ports import (
    FakeAuditSink,
    FakeClients,
    FakeDiscovery,
    FakeEntitlements,
    FakeLimitsCache,
    FakeMetrics,
    FakeTokenEndpoint,
)
from tests.support import infra
from tests.support.clock import FrozenClock
from tests.support.containers import ADMIN_TOKEN, LLM_TOKEN, ROOT, make_container, make_settings
from tests.support.notion_env import CIPHER, NOW

READ_TOOLS = {
    "search": dict(user_selectable=True, description="Search the user's workspace for a text query.",
                   user_description="Search your workspace", when_to_use="The user asks about their own pages.",
                   when_not_to_use="General knowledge."),
    "fetch": dict(description="Open one page by id.", user_description="Read a page"),
    "explode": dict(description="A tool that always fails."),
    "slow": dict(description="A slow tool."),
    "big": dict(description="A tool with a long answer."),
}  # fmt: skip


def _specs() -> dict[str, ToolSpec]:
    specs = {name: ToolSpec(name, Risk.READ, **kw) for name, kw in READ_TOOLS.items()}
    specs["create_page"] = ToolSpec(
        "create_page",
        Risk.WRITE,
        summary_template='Create a page "{title}"',
        description="Create a page.",
        forced_args={"allow_async": False},
    )
    specs["create_slow"] = ToolSpec(
        "create_slow", Risk.WRITE, summary_template='Slow create "{title}"'
    )
    specs["create_broken"] = ToolSpec(
        "create_broken", Risk.WRITE, summary_template='Broken create "{title}"'
    )
    return specs


def mcp_catalog(base_catalog: Catalog, mcp_url: str) -> Catalog:
    """Both apps point at the fake server. `github` keeps its real X-MCP-* headers, as in config/catalog.yaml."""
    notion = replace(
        base_catalog.app("notion"),
        mcp_url=mcp_url,
        allowed_hosts=frozenset({"127.0.0.1", "app.test"}),  # app.test: the host of result links
        tools=_specs(),
    )
    github: AppSpec = replace(
        base_catalog.app("github"),
        mcp_url=mcp_url,
        allowed_hosts=frozenset({"127.0.0.1", "app.test"}),  # app.test: the host of result links
        tools=_specs(),
    )
    return Catalog.build("test-catalog", [notion, github])


class McpEnv:
    server: FakeMcpServer
    client: httpx.AsyncClient
    engine: AsyncEngine
    clock: FrozenClock
    container: Container
    metrics: FakeMetrics
    audit: FakeAuditSink
    tokens: FakeTokenEndpoint
    cache: ValkeyToolCache
    entitlements: FakeEntitlements
    limits_cache: FakeLimitsCache
    app: object

    llm = {"Authorization": f"Bearer {LLM_TOKEN}"}
    admin = {"Authorization": f"Bearer {ADMIN_TOKEN}"}

    async def add_connection(
        self,
        user: UUID,
        app: str = "notion",
        *,
        token: str = "good-token",
        refresh: str | None = "RT-0",
        expires_in: timedelta | None = timedelta(hours=8),
        status: ConnStatus = ConnStatus.ACTIVE,
        age_days: int = 0,
    ) -> UUID:
        conn_id = uuid4()
        created: datetime = NOW + timedelta(days=age_days)
        async with SqlUnitOfWork(self.engine) as uow:
            await uow.connections.insert(
                ConnectionRecord(
                    conn_id,
                    user,
                    app,
                    status,
                    self.container.catalog.version,
                    created,
                    account_label="acct",
                    oauth_client_id="fake-client-id",
                    first_authorized_at=created,
                    needs_reauth_since=NOW if status is ConnStatus.NEEDS_REAUTH else None,
                )  # fmt: skip
            )
            await uow.credentials.upsert(
                CredentialRecord(
                    conn_id,
                    CIPHER.encrypt(token.encode(), aad_credentials(conn_id, user, "access")),
                    CIPHER.encrypt(refresh.encode(), aad_credentials(conn_id, user, "refresh"))
                    if refresh
                    else None,
                    NOW + expires_in if expires_in is not None else None,
                    NOW,
                )
            )
            await uow.commit()
        return conn_id

    async def list_tools(self, user: UUID) -> httpx.Response:
        return await self.client.post(
            "/internal/v1/tools/list", headers=self.llm, json={"user_id": str(user)}
        )

    async def call(
        self, user: UUID, tool: str, args: dict | None = None, **extra: object
    ) -> httpx.Response:  # type: ignore[type-arg]
        body = {"user_id": str(user), "tool": tool, "args": args or {}, **extra}
        return await self.client.post("/internal/v1/tools/call", headers=self.llm, json=body)

    async def tool_names(self, user: UUID) -> list[str]:
        r = await self.list_tools(user)
        assert r.status_code == 200, r.text
        return [t["name"] for t in r.json()["tools"]]


@asynccontextmanager
async def mcp_env(
    app_engine: AsyncEngine,
    valkey_box: infra.ValkeySandbox,
    audit: AuditSink | None = None,
    mcp_url_override: str | None = None,
    **settings_over: object,
) -> AsyncIterator[McpEnv]:
    e = McpEnv()
    e.server = FakeMcpServer()
    mcp_url = (
        mcp_url_override or await e.server.start()
    )  # an override: a fake running in another process (the load test)
    valkey = make_client(valkey_box.url)
    keys = KeyBuilder(valkey_box.namespace)
    e.clock, e.engine, e.metrics, e.audit = (
        FrozenClock(NOW),
        app_engine,
        FakeMetrics(),
        FakeAuditSink(),
    )
    e.entitlements = FakeEntitlements(PlanLimits(5, 0))
    e.limits_cache = FakeLimitsCache()
    e.cache = ValkeyToolCache(valkey, keys)
    e.tokens = FakeTokenEndpoint()
    e.tokens.refresh = _refreshing(e)  # type: ignore[method-assign]
    settings = make_settings(**settings_over)
    from connector.connectors.loader import load_catalog

    catalog = mcp_catalog(load_catalog(ROOT / "connectors"), mcp_url)
    e.container = make_container(
        uow_factory=lambda: SqlUnitOfWork(app_engine),
        clock=e.clock,
        cipher=CIPHER,
        tool_cache=e.cache,
        entitlements=e.entitlements,
        limits_cache=e.limits_cache,
        write_store=ValkeyWriteCounterStore(valkey, keys),
        lock=ValkeyLock(valkey),
        rate_limiter=ValkeyRateLimiter(
            valkey,
            keys,
            default_buckets(settings.RATE_TOOL_CALLS_PER_MIN, 10, settings.RATE_TOOL_LISTS_PER_MIN),
        ),
        concurrency=ValkeyConcurrencyLimiter(valkey),
        metrics=e.metrics,
        keys=keys,
        settings=settings,
        catalog=catalog,
        token_endpoint=e.tokens,
        clients=FakeClients(),
        discovery=FakeDiscovery(),
        audit=audit or e.audit,
    )
    app = create_app(e.container)
    e.app = app  # the load test serves it over real HTTP from its own process
    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as e.client:
            yield e
    finally:
        await e.server.stop()
        await valkey.aclose()


def _refreshing(env: McpEnv):  # type: ignore[no-untyped-def]
    """A refresh that hands out the token the fake MCP server accepts."""

    async def refresh(app, client, meta, refresh_token):  # type: ignore[no-untyped-def]
        env.tokens.refreshes.append(
            {"app": app.app_id, "client_id": client.client_id, "refresh_token": refresh_token}
        )
        if env.tokens.refresh_fail is not None:
            raise env.tokens.refresh_fail
        if env.tokens.refresh_delay:
            import asyncio

            await asyncio.sleep(env.tokens.refresh_delay)
        return TokenSet(
            "good-token",
            f"RT-{len(env.tokens.refreshes)}",
            env.clock.now() + timedelta(hours=8),
            None,
        )

    return refresh
