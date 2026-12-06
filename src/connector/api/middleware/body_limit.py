"""Reject request bodies over 64 KiB with 413 REQUEST_TOO_LARGE, by Content-Length and by streamed size.

The body is read (up to the limit) before the app runs and then replayed to it. 64 KiB is small, and this way a
chunked upload without a Content-Length is refused with the same 413 instead of an error from inside the framework.
"""

from starlette.types import ASGIApp, Message, Receive, Scope, Send

from connector.api.errors import problem_response
from connector.platform.errors import RequestTooLarge

MAX_BYTES = 64 * 1024


class BodyLimitMiddleware:
    def __init__(self, app: ASGIApp, max_bytes: int = MAX_BYTES) -> None:
        self.app = app
        self.max_bytes = max_bytes

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        declared = dict(scope["headers"]).get(b"content-length")
        if declared is not None:
            try:
                too_big = int(declared) > self.max_bytes
            except ValueError:
                too_big = True
            if too_big:
                await self._reject(scope, receive, send)
                return

        chunks: list[bytes] = []
        size = 0
        while True:
            message = await receive()
            if message["type"] != "http.request":  # the client went away
                return
            body = message.get("body", b"")
            size += len(body)
            if size > self.max_bytes:
                await self._reject(scope, receive, send)
                return
            chunks.append(body)
            if not message.get("more_body", False):
                break

        replayed = False
        whole = b"".join(chunks)

        async def replay() -> Message:
            nonlocal replayed
            if not replayed:
                replayed = True
                return {"type": "http.request", "body": whole, "more_body": False}
            return await receive()  # after the body: disconnect events

        await self.app(scope, replay, send)

    async def _reject(self, scope: Scope, receive: Receive, send: Send) -> None:
        err = RequestTooLarge("The request body is too large.")
        await problem_response(err.code, err.http_status, err.detail)(scope, receive, send)
