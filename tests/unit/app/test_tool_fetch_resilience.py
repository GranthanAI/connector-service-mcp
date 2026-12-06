"""A slow or failing app must not leave the user with no tools for minutes. Fakes only: no network."""

import asyncio
from types import SimpleNamespace
from uuid import uuid4

from connector.tools import use_cases as tool_service
from connector.tools.use_cases import ListUserTools, ToolFetcher


class Cache:
    def __init__(self) -> None:
        self.remote: dict = {}

    async def get_remote_tools(self, conn_id, version):
        return self.remote.get((conn_id, version))

    async def set_remote_tools(self, conn_id, version, tools):
        self.remote[(conn_id, version)] = tools


class Guard:
    async def run(self, app_id, fn):
        return await fn()


class Tokens:
    async def get_fresh_token(self, conn, force=False):
        return "tok"


class Adapter:
    def __init__(self, delay: float = 0.0) -> None:
        self.delay = delay
        self.calls = 0
        self.fail = False

    async def list_tools(self, app, token):
        self.calls += 1
        await asyncio.sleep(self.delay)
        if self.fail:
            raise tool_service.ConnectorError("app down")
        return ["t1", "t2"]


def build(adapter: Adapter):
    app = SimpleNamespace(app_id="github", enabled=True, adapter="mcp")
    conn = SimpleNamespace(id=uuid4(), app_id="github", account_label="octocat")
    catalog = SimpleNamespace(version="v1", apps={"github": app})
    cache = Cache()
    fetcher = ToolFetcher(catalog, {"mcp": adapter}, Tokens(), cache, Guard())
    lister = object.__new__(ListUserTools)
    lister._fetcher = fetcher
    lister._catalog = catalog
    lister._expose = lambda app, remote, writes, account: list(remote)  # the shaping is tested elsewhere
    return lister, fetcher, conn, cache


async def test_a_slow_first_ask_still_fills_the_cache_for_the_next_list(monkeypatch) -> None:
    monkeypatch.setattr(tool_service, "PER_APP_LIST_TIMEOUT_S", 0.05)
    adapter = Adapter(delay=0.2)
    lister, _, conn, _ = build(adapter)
    assert await lister._for_connection(conn) == ([], True)        # too slow this time; flagged so the list is kept briefly
    await asyncio.sleep(0.3)                                        # the ask carried on in the background
    assert await lister._for_connection(conn) == (["t1", "t2"], False)
    assert adapter.calls == 1                                       # the second list did not ask the app again


async def test_concurrent_lists_share_one_ask() -> None:
    adapter = Adapter(delay=0.05)
    lister, fetcher, conn, _ = build(adapter)
    a, b = await asyncio.gather(lister._for_connection(conn), lister._for_connection(conn))
    assert a == b == (["t1", "t2"], False) and adapter.calls == 1
    assert fetcher._fetching == {}


async def test_a_failing_app_serves_its_last_good_list_and_is_flagged() -> None:
    adapter = Adapter()
    lister, fetcher, conn, cache = build(adapter)
    assert await lister._for_connection(conn) == (["t1", "t2"], False)
    cache.remote.clear()                                            # the cached copy expired
    adapter.fail = True
    tools, incomplete = await lister._for_connection(conn)
    assert tools == ["t1", "t2"] and incomplete is True


async def test_a_failing_app_with_no_last_good_list_gives_none_and_is_flagged() -> None:
    adapter = Adapter()
    adapter.fail = True
    lister, _, conn, _ = build(adapter)
    assert await lister._for_connection(conn) == ([], True)
