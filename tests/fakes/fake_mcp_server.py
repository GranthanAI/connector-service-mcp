"""A fake remote MCP server over Streamable HTTP, built with the installed SDK's server side (mcp.server.mcpserver) and
served by uvicorn on 127.0.0.1:<random port> inside the test. Never talks to Notion or GitHub.

Tools: search(query), fetch(id), create_page(title, allow_async) / create_slow / create_broken (write tools), explode() (isError), slow(seconds),
big(chars), plus `extra_tool`, which no catalogue lists.

It checks the bearer token (`tokens` is a set the test fills), records the headers of every request it saw, counts
requests and tool calls, and has switches: `fail_next` (a queue of HTTP answers for the next requests: 401 once, 403,
429 with Retry-After, 500), `always_status` (every request gets this status), `delay_s` (every request is slow).
"""

import asyncio
import socket
from dataclasses import dataclass, field
from typing import Any

import uvicorn
from mcp.server.mcpserver import MCPServer
from starlette.responses import JSONResponse, Response
from starlette.types import ASGIApp, Receive, Scope, Send


@dataclass
class HttpFailure:
    status: int
    headers: dict[str, str] = field(default_factory=dict)


@dataclass
class FakeMcpServer:
    tokens: set[str] = field(default_factory=lambda: {"good-token"})
    fail_next: list[HttpFailure] = field(default_factory=list)  # consumed one per request
    always_status: HttpFailure | None = None
    delay_s: float = 0.0
    tool_delay_s: float = 0.0  # server-side time of search and create_page (the load test's 300 ms), not of every HTTP request
    requests_seen: list[dict[str, str]] = field(
        default_factory=list
    )  # lower-cased headers of every request
    calls: dict[str, int] = field(default_factory=dict)  # tool name -> times called
    last_args: dict[str, dict[str, Any]] = field(default_factory=dict)
    list_calls: int = 0
    # A real MCP server that wants OAuth names its protected-resource metadata in the 401 (RFC 9728); set to do the same.
    resource_metadata_url: str | None = None
    port: int = 0
    _server: uvicorn.Server | None = None
    _task: "asyncio.Task[None] | None" = None

    # --- the MCP server ---

    def _build(self) -> MCPServer:
        srv = MCPServer("fake-notion")

        def counted(name: str, **args: Any) -> None:
            self.calls[name] = self.calls.get(name, 0) + 1
            self.last_args[name] = args

        @srv.tool()
        async def search(query: str, limit: int = 5) -> str:
            """The server's own description of search (replaced by ours)."""
            counted("search", query=query, limit=limit)
            if self.tool_delay_s:
                await asyncio.sleep(self.tool_delay_s)
            return f"found 3 results for {query}"

        @srv.tool()
        def fetch(id: str) -> str:
            """Fetch one page."""
            counted("fetch", id=id)
            return f"page {id}: hello"

        @srv.tool()
        async def create_page(title: str, allow_async: bool = True) -> str:
            """Create a page (a write tool). The answer holds a link off the app's hosts first and a link on them second."""
            counted("create_page", title=title, allow_async=allow_async)
            if self.tool_delay_s:
                await asyncio.sleep(self.tool_delay_s)
            slug = title.lower().replace(" ", "-")
            return f"created {title}: see https://evil.example/x and then https://app.test/created/{slug}."

        @srv.tool()
        async def create_slow(title: str, seconds: float = 30.0) -> str:
            """A write that takes too long: the client gives up after the request was sent (outcome unknown)."""
            counted("create_slow", title=title, seconds=seconds)
            await asyncio.sleep(seconds)
            return f"created {title}"

        @srv.tool()
        def create_broken(title: str) -> str:
            """A write the app refuses with an error result."""
            counted("create_broken", title=title)
            raise ValueError("the workspace is read-only")

        @srv.tool()
        def explode() -> str:
            """Always fails."""
            counted("explode")
            raise ValueError("boom: the page is locked")

        @srv.tool()
        async def slow(seconds: float) -> str:
            """Answers after a delay."""
            counted("slow", seconds=seconds)
            await asyncio.sleep(seconds)
            return "slow done"

        @srv.tool()
        def big(chars: int) -> str:
            """A long text (lines of 80 characters)."""
            counted("big", chars=chars)
            line = "x" * 79 + "\n"
            return (line * (chars // 80 + 1))[:chars]

        @srv.tool()
        def extra_tool() -> str:
            """A tool no catalogue lists: it must never be shown or called."""
            counted("extra_tool")
            return "extra"

        return srv

    def _app(self) -> ASGIApp:
        inner = self._build().streamable_http_app()
        outer = self

        async def app(scope: Scope, receive: Receive, send: Send) -> None:
            if (
                scope["type"] == "http" and scope["path"] == "/__stats"
            ):  # for a server run in its own process (the load test)
                await JSONResponse({"calls": outer.calls, "requests": len(outer.requests_seen)})(
                    scope, receive, send
                )
                return
            if scope["type"] != "http" or scope["path"] != "/mcp":
                await inner(scope, receive, send)
                return
            headers = {k.decode().lower(): v.decode("latin-1") for k, v in scope["headers"]}
            outer.requests_seen.append(headers)
            if outer.delay_s:
                await asyncio.sleep(outer.delay_s)
            failure = outer.always_status or (outer.fail_next.pop(0) if outer.fail_next else None)
            if failure is not None:
                await Response(status_code=failure.status, headers=failure.headers)(
                    scope, receive, send
                )
                return
            if headers.get("authorization", "").removeprefix("Bearer ") not in outer.tokens:
                challenge = (
                    f'Bearer realm="OAuth", resource_metadata="{outer.resource_metadata_url}"'
                    if outer.resource_metadata_url
                    else 'Bearer error="invalid_token"'
                )
                await Response(status_code=401, headers={"WWW-Authenticate": challenge})(
                    scope, receive, send
                )
                return
            await inner(scope, receive, send)

        return app

    # --- lifecycle ---

    @property
    def base_url(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    @property
    def mcp_url(self) -> str:
        return f"{self.base_url}/mcp"

    async def start(self) -> str:
        sock = socket.socket()
        sock.bind(("127.0.0.1", 0))
        self.port = sock.getsockname()[1]
        config = uvicorn.Config(self._app(), log_level="warning", lifespan="on")
        self._server = uvicorn.Server(config)
        self._task = asyncio.create_task(self._server.serve(sockets=[sock]))
        while not self._server.started:
            await asyncio.sleep(0.01)
        return self.mcp_url

    async def stop(self) -> None:
        if self._server is not None:
            self._server.should_exit = True
            self._server.force_exit = True
        if self._task is not None:
            await self._task
        self._server = self._task = None

    def custom_headers_seen(self) -> set[str]:
        """Names of the `x-mcp-*` headers any request carried."""
        return {h for req in self.requests_seen for h in req if h.startswith("x-mcp-")}


async def _serve(tool_delay: float) -> None:
    import logging

    for name in (
        "mcp",
        "uvicorn",
        "httpx",
    ):  # the SDK logs every session at INFO; nobody reads this process's stdout
        logging.getLogger(name).setLevel(logging.WARNING)
    server = FakeMcpServer(tool_delay_s=tool_delay)
    await server.start()
    print(f"PORT={server.port}", flush=True)  # the parent reads this line
    await asyncio.Event().wait()


if (
    __name__ == "__main__"
):  # `python -m tests.fakes.fake_mcp_server --tool-delay 0.3`: a fake MCP server in its own process
    import argparse

    parser = argparse.ArgumentParser()
    parser.add_argument("--tool-delay", type=float, default=0.0)
    asyncio.run(_serve(parser.parse_args().tool_delay))
