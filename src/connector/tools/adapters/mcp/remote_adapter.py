"""RemoteMcpAdapter: ConnectorAdapter over a remote MCP server (LLD 6.5).

One session per call. list_tools follows the server's pagination (at most 5 pages). call_tool runs under a timeout.
Every failure is translated (mapping.translate) into a connector error; the HTTP status the hooks recorded decides
401 / 403 / 429 / 5xx, because the SDK hides it inside an ExceptionGroup.
"""

import asyncio
from collections.abc import Mapping
from typing import Any

from connector.connectors.domain import AppSpec
from connector.oauth.domain.tokens import TokenSet
from connector.platform.errors import AppUnavailable, CallTimeout, ConnectorError, OutcomeUnknown
from connector.platform.http.outbound import OutboundHttp
from connector.platform.records import RemoteResult, RemoteTool
from connector.tools.adapters.mcp.mapping import map_result, map_tool, translate
from connector.tools.adapters.mcp.session_factory import HttpOutcome, PerCallSessionFactory

MAX_PAGES = 5
LIST_TIMEOUT_S = 4.0


class RemoteMcpAdapter:
    def __init__(self, factory: PerCallSessionFactory) -> None:
        self._factory = factory

    @classmethod
    def build(cls, outbound: "OutboundHttp") -> "RemoteMcpAdapter":
        """How the registry (connector/connectors/adapters.py) makes every adapter: from the shared outbound client."""
        return cls(PerCallSessionFactory(outbound))

    async def list_tools(self, app: AppSpec, token: TokenSet) -> list[RemoteTool]:
        outcome = HttpOutcome()
        tools: list[RemoteTool] = []
        try:
            async with asyncio.timeout(LIST_TIMEOUT_S):
                async with self._factory.open(
                    app, token.access_token, LIST_TIMEOUT_S, outcome
                ) as client:
                    cursor: str | None = None
                    for _ in range(MAX_PAGES):
                        page = await client.list_tools(cursor=cursor)
                        tools.extend(map_tool(t) for t in page.tools)
                        cursor = page.next_cursor
                        if not cursor:
                            break
        except ConnectorError:
            raise
        except BaseException as exc:
            if isinstance(exc, asyncio.CancelledError):
                raise
            raise translate(exc, outcome) from None
        return tools

    async def call_tool(
        self,
        app: AppSpec,
        token: TokenSet,
        name: str,
        args: Mapping[str, Any],
        timeout_s: float,
        purpose: str = "read",
    ) -> RemoteResult:
        outcome = HttpOutcome()
        try:
            async with asyncio.timeout(timeout_s):
                async with self._factory.open(
                    app, token.access_token, timeout_s, outcome, purpose, name
                ) as client:
                    result = await client.call_tool(
                        name, dict(args), read_timeout_seconds=timeout_s
                    )
            return map_result(result)
        except ConnectorError:
            raise
        except BaseException as exc:
            if isinstance(exc, asyncio.CancelledError):
                raise
            error = translate(exc, outcome)
            if (
                purpose == "write"
                and outcome.call_sent
                and outcome.status is None
                and isinstance(error, CallTimeout | AppUnavailable)
            ):
                # The write request left and no answer came back: it may have happened at the app. Never retried.
                raise OutcomeUnknown("the app did not confirm the action") from None
            raise error from None
