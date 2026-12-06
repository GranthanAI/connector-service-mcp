"""Adding an app is adding a folder (docs/ARCHITECTURE.md, "add an app in 5 steps").

A temporary connectors/ directory holds ONE new app, "acme", that no code knows about: it signs in with `oauth_discovery`
against the fake OAuth server and talks to the fake MCP server through `remote_mcp`. The service is pointed at the
folder and runs connect -> tools/list -> tools/call -> disconnect, with no change to any Python file.
Nothing here reaches a real app (the fakes listen on 127.0.0.1).
"""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from uuid import uuid4

import httpx
from sqlalchemy.ext.asyncio import AsyncEngine

from connector.api.app_factory import create_app
from connector.connectors.loader import load_catalog
from connector.platform.db.uow import SqlUnitOfWork
from connector.platform.limits import PlanLimits
from connector.platform.valkey.client import make_client
from connector.platform.valkey.keys import KeyBuilder
from connector.platform.valkey.locks import ValkeyLock
from connector.platform.valkey.meta_cache import ValkeyOAuthMetaCache
from connector.platform.valkey.tool_cache import ValkeyToolCache
from tests.fakes.fake_mcp_server import FakeMcpServer
from tests.fakes.fake_oauth_server import FakeOAuthServer
from tests.fakes.ports import FakeEntitlements, FakeLimitsCache, FakeMetrics
from tests.support import infra
from tests.support.clock import FrozenClock
from tests.support.containers import LLM_TOKEN, make_container, make_settings
from tests.support.notion_env import CALLBACK, CIPHER, FRONTEND, NOW, NotionEnv

ACME_YAML = """\
id: acme
name: Acme
description: Search your Acme pages.
icon: acme
auth:
  kind: oauth_discovery
account:
  from: token_response
  label: workspace_name
  ref: workspace_id
revoke:
  kind: none
mcp:
  adapter: remote_mcp
  url: {mcp_url}
  allowed_hosts: [127.0.0.1]
tools:
  search:
    risk: read
    user_selectable: true
  create_page:
    risk: write
    summary_template: 'Create an Acme page "{{title}}"'
"""
ACME_TOOLS = """\
## search
description: Search the user's Acme pages for a text query.
when_to_use: The user asks about their own Acme pages.
when_not_to_use: General knowledge questions.
user_description: Search your Acme pages

## create_page
description: Create an Acme page. Only for an explicit request.
when_to_use: Only when the user explicitly asks for a new page.
when_not_to_use: Never as a side effect of a question.
user_description: Create an Acme page
"""


def write_acme(root: Path, mcp_url: str) -> Path:
    folder = root / "connectors"
    (folder / "acme").mkdir(parents=True)
    (folder / "acme" / "connector.yaml").write_text(
        ACME_YAML.format(mcp_url=mcp_url), encoding="utf-8"
    )
    (folder / "acme" / "tools.md").write_text(ACME_TOOLS, encoding="utf-8")
    return folder


class AcmeEnv(NotionEnv):
    mcp: FakeMcpServer
    llm = {"Authorization": f"Bearer {LLM_TOKEN}"}

    async def tools_list(self, user: object) -> httpx.Response:
        return await self.client.post(
            "/internal/v1/tools/list", headers=self.llm, json={"user_id": str(user)}
        )

    async def tools_call(self, user: object, tool: str, args: dict[str, object]) -> httpx.Response:
        return await self.client.post(
            "/internal/v1/tools/call",
            headers=self.llm,
            json={"user_id": str(user), "tool": tool, "args": args},
        )


@asynccontextmanager
async def acme_env(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox, tmp_path: Path
) -> AsyncIterator[AcmeEnv]:
    e = AcmeEnv()
    e.server = FakeOAuthServer(metadata_route="header")
    base = await e.server.start()
    e.mcp = FakeMcpServer(
        resource_metadata_url=f"{base}/rm-doc"
    )  # the 401 names where the OAuth metadata is
    mcp_url = await e.mcp.start()
    valkey = make_client(valkey_box.url)
    keys = KeyBuilder(valkey_box.namespace)
    folder = write_acme(tmp_path, mcp_url)
    catalog = load_catalog(
        folder, allow_loopback_http=True
    )  # the fakes are plain http on 127.0.0.1
    assert set(catalog.apps) == {"acme"}
    e.clock, e.engine, e.metrics = FrozenClock(NOW), app_engine, FakeMetrics()
    e.entitlements = FakeEntitlements(PlanLimits(5, 20))
    e.cache = ValkeyToolCache(valkey, keys)
    e.container = make_container(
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
            CONNECTORS_DIR=str(folder), FRONTEND_URL=FRONTEND, OAUTH_CALLBACK_URL=CALLBACK
        ),
        catalog=catalog,
    )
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
        await e.mcp.stop()
        await valkey.aclose()


async def test_a_new_app_works_end_to_end_from_a_folder_alone(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox, tmp_path: Path
) -> None:
    async with acme_env(app_engine, valkey_box, tmp_path) as env:
        user = uuid4()

        # the app is listed, with what its connector.yaml says
        apps = (await env.client.get("/connectors/v1/apps", headers=env.headers(user))).json()
        (acme,) = apps["apps"]
        assert acme["app_id"] == "acme" and acme["name"] == "Acme" and acme["enabled"] is True
        assert apps["catalog_version"] == env.container.catalog.version

        # connect: discovery -> dynamic registration -> PKCE -> token -> label from the token response
        conn = await env.connect(user, "acme")
        rec = await env.record(conn)
        assert rec.status.value == "active" and rec.account_label == "Acme workspace"
        access, _ = await env.tokens(conn)
        env.mcp.tokens.add(
            access
        )  # the fake MCP server accepts the token the fake OAuth server issued

        # tools/list: only the tools the folder lists, with the text from tools.md
        listed = await env.tools_list(user)
        assert listed.status_code == 200, listed.text
        body = listed.json()
        assert body["catalog_version"] == env.container.catalog.version
        tools = {t["name"]: t for t in body["tools"]}
        assert set(tools) == {
            "acme__search",
            "acme__create_page",
        }  # `fetch`, `extra_tool`... are not listed
        assert tools["acme__search"]["description"].startswith("Search the user's Acme pages")

        # tools/call: a read runs at once
        called = await env.tools_call(user, "acme__search", {"query": "roadmap"})
        assert called.status_code == 200, called.text
        assert (
            called.json()["status"] == "ok"
            and called.json()["content"] == "found 3 results for roadmap"
        )
        assert env.mcp.calls == {"search": 1}

        # a tool the folder does not list is never called
        refused = await env.tools_call(user, "acme__fetch", {"id": "1"})
        assert refused.status_code != 200 or refused.json().get("status") != "ok"
        assert "fetch" not in env.mcp.calls

        # a write waits for the user's approval instead of running
        write = await env.tools_call(user, "acme__create_page", {"title": "Plan"})
        assert write.status_code == 200, write.text
        assert (
            write.json()["status"] == "confirmation_required" and "create_page" not in env.mcp.calls
        )

        # disconnect: gone from the list, revoke kind none calls nothing at the app
        r = await env.client.delete(f"/connectors/v1/connections/{conn}", headers=env.headers(user))
        assert r.status_code == 204
        assert (await env.record(conn)).status.value == "revoked"
        assert (await env.tools_list(user)).json()["tools"] == []
        assert env.server.revoke_requests == []
