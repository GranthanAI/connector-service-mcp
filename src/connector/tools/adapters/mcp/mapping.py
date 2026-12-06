"""SDK types -> domain types, and SDK/HTTP failures -> connector errors."""

import json
from typing import Any

import httpx2
from mcp import MCPError

from connector.platform.errors import (
    AppAuthError,
    AppRateLimited,
    AppUnavailable,
    CallTimeout,
    ConnectorError,
    ToolFailed,
    ToolNotAllowed,
)
from connector.platform.records import RemoteResult, RemoteTool
from connector.tools.adapters.mcp.session_factory import HttpOutcome
from connector.tools.domain.results import ContentPart, PartKind

MAX_ERROR_CHARS = 300


def map_tool(tool: Any) -> RemoteTool:
    return RemoteTool(
        name=str(tool.name),
        description=str(tool.description or ""),
        input_schema=dict(tool.input_schema or {}),
    )


def map_content(block: Any) -> ContentPart:
    kind = getattr(block, "type", "")
    if kind == "text":
        return ContentPart(PartKind.TEXT, text=str(block.text))
    if kind == "resource_link":
        return ContentPart(
            PartKind.RESOURCE_LINK, uri=str(block.uri), title=str(block.title or block.name or "")
        )
    if kind == "resource":
        resource = block.resource
        text = getattr(resource, "text", None)
        if isinstance(text, str):  # an embedded text resource is just text
            return ContentPart(PartKind.TEXT, text=text)
        return ContentPart(PartKind.OTHER)
    if kind == "image":
        return ContentPart(PartKind.IMAGE)
    return ContentPart(PartKind.OTHER)


def map_result(result: Any) -> RemoteResult:
    parts = tuple(map_content(b) for b in result.content)
    has_text = any(p.kind is PartKind.TEXT and p.text for p in parts)
    structured = getattr(result, "structured_content", None)
    if not has_text and structured:  # structured content only when there is no text
        parts = (
            *parts,
            ContentPart(
                PartKind.TEXT, text=json.dumps(structured, separators=(",", ":"), default=str)
            ),
        )
    return RemoteResult(parts=parts, is_error=bool(result.is_error))


def leaves(exc: BaseException) -> list[BaseException]:
    """The innermost exceptions of (nested) ExceptionGroups, which is how anyio task groups report failures."""
    if isinstance(exc, BaseExceptionGroup):
        return [leaf for inner in exc.exceptions for leaf in leaves(inner)]
    return [exc]


def _retry_after(raw: str | None) -> int | None:
    return int(raw) if raw and raw.isdigit() else None


def translate(exc: BaseException, outcome: HttpOutcome) -> ConnectorError:
    """The connector error for a failure while talking to an app's MCP server. The HTTP status the hooks saw wins
    over the SDK's generic error; then timeouts and network errors; then a JSON-RPC error from the server."""
    status = outcome.status
    if status == 401:
        return AppAuthError("the app rejected our access token")
    if status == 403:
        return ToolNotAllowed("forbidden by the app")
    if status == 429:
        return AppRateLimited(
            "the app is rate limiting us", retry_after=_retry_after(outcome.retry_after)
        )
    if status is not None and status >= 500:
        return AppUnavailable("the app had an error")
    found = leaves(exc)
    for leaf in found:
        if isinstance(leaf, ConnectorError):
            return leaf
    for leaf in found:
        if isinstance(leaf, TimeoutError):
            return CallTimeout("the app did not answer in time")
        if isinstance(leaf, httpx2.TimeoutException):
            return CallTimeout("the app did not answer in time")
    for leaf in found:
        if isinstance(leaf, httpx2.HTTPError | OSError):
            return AppUnavailable("could not reach the app")
    for leaf in found:
        if isinstance(leaf, MCPError):
            return ToolFailed(
                str(leaf.message if hasattr(leaf, "message") else leaf)[:MAX_ERROR_CHARS]
            )
    return AppUnavailable("the app could not be used")
