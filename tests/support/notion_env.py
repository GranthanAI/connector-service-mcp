"""A ready-made environment for the Notion / refresh tests: the fake MCP authorization server, the real routes, use
cases, Postgres, Valkey (locks, throwaway namespace) and cipher, and a frozen clock."""

import json
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from urllib.parse import parse_qs, urlsplit
from uuid import UUID, uuid4

import httpx
import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncEngine

from connector.api.app_factory import create_app
from connector.platform.crypto.aesgcm_cipher import AesGcmCipher
from connector.platform.db import tables
from connector.platform.db.uow import SqlUnitOfWork
from connector.platform.limits import PlanLimits
from connector.platform.valkey.client import make_client
from connector.platform.valkey.keys import KeyBuilder
from connector.platform.valkey.locks import ValkeyLock
from connector.platform.valkey.meta_cache import ValkeyOAuthMetaCache
from connector.platform.valkey.tool_cache import ValkeyToolCache
from connector.platform.wiring import Container
from tests.fakes.fake_oauth_server import FakeOAuthServer
from tests.fakes.ports import FakeEntitlements, FakeLimitsCache, FakeMetrics
from tests.support import infra
from tests.support.clock import FrozenClock
from tests.support.containers import GATEWAY_SECRET, make_container, make_settings

NOW = datetime(2026, 12, 1, 9, 0, tzinfo=UTC)
CIPHER = AesGcmCipher.from_config("t1:" + "QUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUE=")
FRONTEND = "http://127.0.0.1:3000"
CALLBACK = "http://127.0.0.1:8011/connectors/v1/oauth/callback"
GATEWAY_CALLBACK = "http://127.0.0.1:8080/api/v1/connectors/oauth/callback"


class NotionEnv:
    server: FakeOAuthServer
    client: httpx.AsyncClient
    browser: httpx.AsyncClient
    engine: AsyncEngine
    clock: FrozenClock
    container: Container
    metrics: FakeMetrics
    cache: ValkeyToolCache
    entitlements: FakeEntitlements

    def headers(self, user: UUID, key: str | None = None) -> dict[str, str]:
        h = {"X-Gateway-Secret": GATEWAY_SECRET, "X-User-Id": str(user)}
        if key:
            h["Idempotency-Key"] = key
        return h

    async def start(
        self, user: UUID, app: str = "notion", body: dict | None = None
    ) -> httpx.Response:  # type: ignore[type-arg]
        return await self.client.post(
            f"/connectors/v1/apps/{app}/connect",
            headers=self.headers(user, uuid4().hex),
            json=body or {},
        )

    async def approve(self, authorize_url: str) -> dict[str, list[str]]:
        r = await self.browser.get(authorize_url)
        assert r.status_code == 302, r.text
        return parse_qs(urlsplit(r.headers["location"]).query)

    async def callback(self, query: dict[str, list[str]]) -> httpx.Response:
        return await self.client.get(
            "/connectors/v1/oauth/callback", params={k: v[0] for k, v in query.items()}
        )

    async def connect(self, user: UUID, app: str = "notion") -> UUID:
        r = await self.start(user, app)
        assert r.status_code == 200, r.text
        cb = await self.callback(await self.approve(r.json()["authorize_url"]))
        assert "connected=" in cb.headers["location"], cb.headers["location"]
        return await self.connection_id(user, app)

    async def connection_id(self, user: UUID, app: str = "notion") -> UUID:
        rows = await self.rows(tables.connections, user_id=user, app_id=app)
        live = [r for r in rows if r.status != "revoked"]
        return live[-1].id

    async def reconnect(self, user: UUID, conn: UUID) -> httpx.Response:
        r = await self.client.post(
            f"/connectors/v1/connections/{conn}/reconnect",
            headers=self.headers(user, uuid4().hex),
            json={},
        )
        if r.status_code != 200:
            return r
        return await self.callback(await self.approve(r.json()["authorize_url"]))

    async def record(self, conn: UUID):  # type: ignore[no-untyped-def]
        async with SqlUnitOfWork(self.engine) as uow:
            rec = await uow.connections.get(conn)
        assert rec is not None
        return rec

    async def rows(self, table: sa.Table, **where: object) -> list:  # type: ignore[type-arg]
        async with self.engine.connect() as c:
            q = sa.select(table)
            for k, v in where.items():
                q = q.where(table.c[k] == v)
            return list((await c.execute(q)).all())

    async def outbox(self, user: UUID, topic: str) -> list[dict]:  # type: ignore[type-arg]
        return [
            json.loads(o.payload)
            for o in await self.rows(tables.outbox, key=str(user))
            if o.topic == topic
        ]

    async def tokens(self, conn: UUID) -> tuple[str, str | None]:
        """The decrypted access and refresh token of a connection (tests only)."""
        rec = await self.record(conn)
        from connector.platform.aad import aad_credentials

        async with SqlUnitOfWork(self.engine) as uow:
            creds = await uow.credentials.get(conn)
        assert creds is not None
        access = CIPHER.decrypt(
            creds.access_token, aad_credentials(conn, rec.user_id, "access")
        ).decode()
        refresh = (
            CIPHER.decrypt(
                creds.refresh_token, aad_credentials(conn, rec.user_id, "refresh")
            ).decode()
            if creds.refresh_token
            else None
        )
        return access, refresh


@asynccontextmanager
async def notion_env(
    app_engine: AsyncEngine,
    valkey_box: infra.ValkeySandbox,
    *,
    extra_redirect_uris: str = GATEWAY_CALLBACK,
    reset_clients: bool = True,
    **settings_over: object,
) -> AsyncIterator[NotionEnv]:
    e = NotionEnv()
    e.server = FakeOAuthServer()
    base = await e.server.start()
    valkey = make_client(valkey_box.url)
    keys = KeyBuilder(valkey_box.namespace)
    e.clock, e.engine, e.metrics = FrozenClock(NOW), app_engine, FakeMetrics()
    e.entitlements = FakeEntitlements(PlanLimits(5, 0))
    e.cache = ValkeyToolCache(valkey, keys)
    e.container = make_container(
        warm_up=False,  # these tests are about OAuth, not tools: no background list after connect
        uow_factory=lambda: SqlUnitOfWork(app_engine),
        clock=e.clock,
        cipher=CIPHER,
        tool_cache=e.cache,
        entitlements=e.entitlements,
        limits_cache=FakeLimitsCache(),
        lock=ValkeyLock(valkey),
        meta_cache=ValkeyOAuthMetaCache(valkey, keys),
        metrics=e.metrics,
        keys=keys,
        settings=make_settings(
            FRONTEND_URL=FRONTEND,
            OAUTH_CALLBACK_URL=CALLBACK,
            OAUTH_EXTRA_REDIRECT_URIS=extra_redirect_uris,
            **settings_over,
        ),
        oauth_base_url=base,
        notion_base_url=base,
    )
    if reset_clients:  # the shared test database keeps clients registered with earlier fake servers
        async with SqlUnitOfWork(app_engine) as uow:
            await uow._conn.execute(
                sa.delete(tables.oauth_clients).where(tables.oauth_clients.c.app_id == "notion")
            )  # type: ignore[union-attr]
            await uow.commit()
    app = create_app(e.container)
    try:
        async with (
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as e.client,
            httpx.AsyncClient(follow_redirects=False) as e.browser,
        ):
            yield e
    finally:
        await e.server.stop()
        await valkey.aclose()
