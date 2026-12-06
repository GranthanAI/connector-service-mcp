"""The trust boundary for public routes: only api-gateway may call /connectors/v1/*.

X-User-Id is trusted because the gateway set it after verifying the JWT. That is only safe if nothing else can
reach this service with forged headers, so every public route except the OAuth callback needs X-Gateway-Secret to
match a configured secret (several during a rotation). Without a match the request is answered 401 here, and no
handler, idempotency record or database write happens. With no secret configured nobody can authenticate: closed.
"""

import hmac
from dataclasses import replace
from uuid import UUID

import structlog
from starlette.types import ASGIApp, Receive, Scope, Send

from connector.api.errors import problem_response
from connector.platform.context import RequestContext, current_context, set_context
from connector.platform.errors import Unauthenticated

log = structlog.get_logger("connector.auth")
PREFIX = "/connectors/v1/"
CALLBACK = ("GET", "/connectors/v1/oauth/callback")  # public: it trusts only its one-time `state`
HEADER = b"x-gateway-secret"
USER_HEADER = b"x-user-id"


def secret_matches(presented: bytes, secrets: tuple[str, ...]) -> bool:
    """Constant time against every configured secret; which one matched is not revealed."""
    ok = False
    for secret in secrets:
        ok |= hmac.compare_digest(secret.encode(), presented)
    return ok


def parse_secrets(raw: str) -> tuple[str, ...]:
    return tuple(s.strip() for s in raw.split(",") if s.strip())


class GatewayAuthMiddleware:
    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        path = scope.get("path", "")
        if (
            scope["type"] != "http"
            or not path.startswith(PREFIX)
            or (scope["method"], path) == CALLBACK
        ):
            await self.app(scope, receive, send)
            return
        secrets: tuple[str, ...] = getattr(scope["app"].state, "gateway_secrets", ())
        headers = dict(scope["headers"])
        presented = headers.get(HEADER, b"")
        if not secrets or not secret_matches(presented, secrets):
            log.warning("gateway_auth_rejected", path=path, method=scope["method"])
            await self._reject(scope, receive, send)
            return
        try:
            user_id = UUID(headers.get(USER_HEADER, b"").decode("latin-1"))
        except ValueError:
            log.warning("gateway_auth_bad_user_id", path=path)
            await self._reject(scope, receive, send)
            return
        ctx = current_context()
        if ctx is not None:
            set_context(replace(ctx, user_id=user_id))
        else:
            set_context(RequestContext(correlation_id="", user_id=user_id))
        await self.app(scope, receive, send)

    async def _reject(self, scope: Scope, receive: Receive, send: Send) -> None:
        err = Unauthenticated("Missing or invalid credentials.")
        await problem_response(err.code, err.http_status, err.detail)(scope, receive, send)
