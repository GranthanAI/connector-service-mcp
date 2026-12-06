"""McpSessionFactory: one MCP session per call (LLD D10); the ONLY module that imports the SDK's transport.

Findings from the installed SDK (mcp 2.3.0, which uses its own `httpx2` client):
- `Client(streamable_http_client(url, http_client=<httpx2 client>), mode="legacy")` runs the initialize handshake
  (the default `auto` probes `server/discover` first, which costs extra requests against servers that only know the
  handshake). `terminate_on_close=False` skips the DELETE that ends the server-side session.
- An HTTP 401, 403, 429 or 5xx is NOT surfaced with its status: it arrives as `MCPError(-32603, "Server returned an
  error response")` inside nested `ExceptionGroup`s. So a response hook on the HTTP client records the status (and
  Retry-After) of the first failed response, and the adapter maps by that.
- The SDK follows redirects only within the endpoint's own origin, and only for the same method; anything else fails.
  Since the endpoint URL is checked against the app's allowed hosts before the session opens, a redirect can never
  leave an allowed host. A request hook re-checks every request URL as defense in depth.
- The client's bearer token is set as a header on the HTTP client; tokens never reach logs (httpx2/mcp loggers are
  kept at WARNING because their INFO lines carry URLs).
"""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field

import httpx2
from mcp import Client
from mcp.client.streamable_http import streamable_http_client

from connector.connectors.domain import AppSpec, mcp_request_headers
from connector.platform.errors import AppMisconfigured
from connector.platform.http.outbound import USER_AGENT, OutboundHttp


@dataclass
class HttpOutcome:
    """What the HTTP layer saw, since the SDK hides it: the first failed status and its Retry-After."""

    status: int | None = None
    retry_after: str | None = None
    requests: int = 0
    call_sent: bool = False  # the tools/call request itself left (so a write may have happened)
    seen_headers: list[dict[str, str]] = field(default_factory=list)


def _is_tool_call(request: httpx2.Request) -> bool:
    try:
        return b"tools/call" in request.content
    except Exception:  # a streamed body that cannot be read twice: assume it is not the call (initialize and list are small)
        return False


class PerCallSessionFactory:
    def __init__(self, outbound: OutboundHttp, *, record_headers: bool = False) -> None:
        self._outbound = outbound
        self._record_headers = record_headers  # tests only: keep what we sent, to assert on it

    @asynccontextmanager
    async def open(
        self,
        app: AppSpec,
        token: str,
        timeout_s: float,
        outcome: HttpOutcome,
        purpose: str = "read",
        tool: str | None = None,
    ) -> AsyncIterator[Client]:
        """A connected client. `outcome` is filled by the HTTP hooks, and is the caller's so it survives a failed open."""
        if not app.mcp_url:
            raise AppMisconfigured("the catalogue has no MCP URL for this app")
        self._outbound.check(app, app.mcp_url)  # before any connection

        async def on_request(request: httpx2.Request) -> None:
            self._outbound.check(
                app, str(request.url)
            )  # defense in depth: every request, not only the first
            outcome.requests += 1
            if request.method == "POST" and _is_tool_call(request):
                outcome.call_sent = True
            if self._record_headers:
                outcome.seen_headers.append({k.lower(): v for k, v in request.headers.items()})

        async def on_response(response: httpx2.Response) -> None:
            if response.status_code >= 400 and outcome.status is None:
                outcome.status = response.status_code
                outcome.retry_after = response.headers.get("retry-after")

        headers = {
            "User-Agent": USER_AGENT,
            **mcp_request_headers(app, purpose, tool),
            "Authorization": f"Bearer {token}",
        }
        http = httpx2.AsyncClient(
            headers=headers,
            timeout=httpx2.Timeout(timeout_s),
            event_hooks={"request": [on_request], "response": [on_response]},
        )
        async with http:
            transport = streamable_http_client(
                app.mcp_url, http_client=http, terminate_on_close=False
            )
            async with Client(transport, mode="legacy", read_timeout_seconds=timeout_s) as client:
                yield client
