"""translate(): how failures talking to an app's MCP server become connector errors (pure, no network)."""

import httpx2
from mcp.shared.exceptions import MCPError

from connector.platform.errors import (
    AppAuthError,
    AppRateLimited,
    AppUnavailable,
    CallTimeout,
    ToolFailed,
    ToolNotAllowed,
)
from connector.tools.adapters.mcp.mapping import leaves, translate
from connector.tools.adapters.mcp.session_factory import HttpOutcome


def test_the_http_status_wins_over_the_generic_sdk_error() -> None:
    boom = ExceptionGroup("x", [ExceptionGroup("y", [RuntimeError("generic")])])
    assert isinstance(translate(boom, HttpOutcome(status=401)), AppAuthError)
    assert isinstance(translate(boom, HttpOutcome(status=403)), ToolNotAllowed)
    assert isinstance(translate(boom, HttpOutcome(status=503)), AppUnavailable)
    limited = translate(boom, HttpOutcome(status=429, retry_after="17"))
    assert isinstance(limited, AppRateLimited) and limited.extra["retry_after"] == 17


def test_a_bad_retry_after_is_ignored() -> None:
    err = translate(RuntimeError(), HttpOutcome(status=429, retry_after="soon"))
    assert isinstance(err, AppRateLimited) and err.extra["retry_after"] is None


def test_timeouts_and_network_errors() -> None:
    assert isinstance(translate(TimeoutError(), HttpOutcome()), CallTimeout)
    assert isinstance(translate(ExceptionGroup("g", [TimeoutError()]), HttpOutcome()), CallTimeout)
    assert isinstance(translate(ConnectionResetError(), HttpOutcome()), AppUnavailable)
    assert isinstance(translate(httpx2.ConnectError("no route"), HttpOutcome()), AppUnavailable)


def test_a_json_rpc_error_becomes_a_short_tool_failure() -> None:
    err = translate(MCPError(-32602, "x" * 1000), HttpOutcome())
    assert isinstance(err, ToolFailed) and len(err.detail or "") <= 300  # type: ignore[attr-defined]


def test_anything_else_is_unavailable_not_a_crash() -> None:
    assert isinstance(translate(ValueError("?"), HttpOutcome()), AppUnavailable)


def test_leaves_flattens_nested_groups() -> None:
    a, b = ValueError("a"), KeyError("b")
    assert leaves(ExceptionGroup("o", [ExceptionGroup("i", [a]), b])) == [a, b]
