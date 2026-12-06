"""Accept X-Correlation-ID or generate one, bind it to the log context and the request context, and echo it back.

Also catches anything the inner layers did not handle and answers 500 INTERNAL with the correlation id only (the
exception is logged, and sent to Sentry when it is configured).
"""

import re
import uuid

import sentry_sdk
import structlog
from starlette.datastructures import MutableHeaders
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from connector.platform.context import RequestContext, set_context

HEADER = "x-correlation-id"
TRACE_HEADER = "x-trace-id"
_SAFE = re.compile(r"^[A-Za-z0-9._\-]{1,128}$")
log = structlog.get_logger("connector.api")


class CorrelationMiddleware:
    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        headers = dict(scope["headers"])
        incoming = headers.get(HEADER.encode(), b"").decode("latin-1")
        correlation_id = incoming if _SAFE.match(incoming) else str(uuid.uuid4())
        trace = headers.get(TRACE_HEADER.encode(), b"").decode("latin-1")
        trace_id = trace if _SAFE.match(trace) else None
        scope.setdefault("state", {})["correlation_id"] = correlation_id
        set_context(RequestContext(correlation_id=correlation_id, trace_id=trace_id))
        structlog.contextvars.clear_contextvars()
        structlog.contextvars.bind_contextvars(correlation_id=correlation_id)
        started = False

        async def send_with_header(message: Message) -> None:
            nonlocal started
            if message["type"] == "http.response.start":
                started = True
                MutableHeaders(scope=message)["X-Correlation-ID"] = correlation_id
            await send(message)

        try:
            await self.app(scope, receive, send_with_header)
        except Exception as exc:
            from connector.api.errors import internal_error_response

            log.exception("unhandled_error", error=type(exc).__name__)
            sentry_sdk.capture_exception(exc)
            if started:
                raise
            await internal_error_response()(scope, receive, send_with_header)
        finally:
            structlog.contextvars.clear_contextvars()
