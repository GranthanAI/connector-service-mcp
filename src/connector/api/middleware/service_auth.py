"""The trust boundary for internal routes: /internal/* needs `Authorization: Bearer <token>` of a known caller.

INTERNAL_SERVICE_TOKENS is "name:token,name:token". The matched name becomes `ctx.caller`; routes then use the
`require_caller("llm")` dependency. A gateway secret on an /internal request means nothing.
"""

import hmac
from dataclasses import replace

import structlog
from starlette.types import ASGIApp, Receive, Scope, Send

from connector.api.errors import problem_response
from connector.platform.context import RequestContext, current_context, set_context
from connector.platform.errors import Unauthenticated

log = structlog.get_logger("connector.auth")
PREFIX = "/internal/"


def parse_tokens(raw: str) -> tuple[tuple[str, str], ...]:
    """(name, token) pairs from "llm:tok,admin:tok". Entries without a name or token are skipped."""
    pairs = []
    for item in raw.split(","):
        name, _, token = item.strip().partition(":")
        if name and token:
            pairs.append((name, token))
    return tuple(pairs)


def caller_for(presented: str, tokens: tuple[tuple[str, str], ...]) -> str | None:
    """The caller whose token matches, comparing against every token in constant time."""
    found: str | None = None
    for name, token in tokens:
        if hmac.compare_digest(token.encode(), presented.encode()):
            found = name
    return found


class ServiceAuthMiddleware:
    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        path = scope.get("path", "")
        if scope["type"] != "http" or not path.startswith(PREFIX):
            await self.app(scope, receive, send)
            return
        tokens: tuple[tuple[str, str], ...] = getattr(scope["app"].state, "service_tokens", ())
        auth = dict(scope["headers"]).get(b"authorization", b"").decode("latin-1")
        scheme, _, presented = auth.partition(" ")
        caller = (
            caller_for(presented.strip(), tokens)
            if scheme.lower() == "bearer" and presented
            else None
        )
        if caller is None:
            log.warning("service_auth_rejected", path=path)
            err = Unauthenticated("Missing or invalid credentials.")
            await problem_response(err.code, err.http_status, err.detail)(scope, receive, send)
            return
        ctx = current_context() or RequestContext(correlation_id="")
        set_context(replace(ctx, caller=caller))
        await self.app(scope, receive, send)
