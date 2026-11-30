"""IdempotentRoute: POST routes that take an `Idempotency-Key` (connect, reconnect, approve, deny).

Key = (X-User-Id, route template, Idempotency-Key). The stored response (status, body, content type) is replayed for
24 h. The same key with a different body -> 422 IDEMPOTENCY_MISMATCH; the same key while the first request still
runs -> 409 IDEMPOTENCY_IN_PROGRESS; a missing key -> 400 IDEMPOTENCY_KEY_REQUIRED. Server errors (5xx) are not
stored: the key is released so the client can retry. Use `APIRouter(route_class=IdempotentRoute)`.
"""

import hashlib
import json
import re
from collections.abc import Callable, Coroutine
from typing import Any

from fastapi import Request, Response
from fastapi.routing import APIRoute
from starlette.responses import Response as StarletteResponse

from connector.api.errors import render
from connector.app.context import current_context
from connector.app.records import IdemInProgress, IdemMismatch, IdemReplay
from connector.domain.errors import (
    ConnectorError,
    IdempotencyInProgress,
    IdempotencyKeyRequired,
    IdempotencyMismatch,
    Unauthenticated,
)

LOCK_SECONDS = 30
KEY = re.compile(r"^[\x21-\x7e]{1,255}$")  # printable ASCII, no spaces
REPLAY_HEADER = "Idempotent-Replay"


class IdempotentRoute(APIRoute):
    def get_route_handler(self) -> Callable[[Request], Coroutine[Any, Any, Response]]:
        original = super().get_route_handler()
        template = self.path_format

        async def handler(request: Request) -> Response:
            if request.method != "POST":
                return await original(request)
            ctx = current_context()
            if ctx is None or ctx.user_id is None:
                raise Unauthenticated("Missing or invalid credentials.")
            key = request.headers.get("idempotency-key", "")
            if not KEY.match(key):
                raise IdempotencyKeyRequired(
                    "Send an Idempotency-Key header (1-255 printable characters)."
                )
            container = request.app.state.container
            body = await request.body()
            digest = hashlib.sha256(f"POST {template}\n".encode() + body).hexdigest()
            scope = f"{ctx.user_id}:{template}"

            async with container.uow_factory() as uow:
                begin = await uow.idempotency.begin(
                    scope, key, digest, container.clock.now(), LOCK_SECONDS
                )
                await uow.commit()
            if isinstance(begin, IdemMismatch):
                raise IdempotencyMismatch("This Idempotency-Key was used with a different request.")
            if isinstance(begin, IdemInProgress):
                raise IdempotencyInProgress(
                    "A request with this Idempotency-Key is still running.", retry_after=1
                )
            if isinstance(begin, IdemReplay):
                return _replay(begin)

            try:
                response = await original(request)
            except ConnectorError as exc:
                response = render(exc)  # 4xx answers are stored too; 5xx are released below
            except BaseException:
                await _release(container, scope, key)
                raise
            if response.status_code >= 500:
                await _release(container, scope, key)
                return response
            async with container.uow_factory() as uow:
                await uow.idempotency.complete(scope, key, response.status_code, _stored(response))
                await uow.commit()
            return response

        return handler


async def _release(container: Any, scope: str, key: str) -> None:
    async with container.uow_factory() as uow:
        await uow.idempotency.release(scope, key)
        await uow.commit()


def _stored(response: Response) -> dict[str, Any]:
    raw = bytes(response.body) if response.body else b""
    try:
        parsed = json.loads(raw) if raw else None
    except ValueError:
        parsed = None
    return {
        "body": parsed,
        "content_type": response.headers.get("content-type"),
        "location": response.headers.get("location"),
    }


def _replay(found: IdemReplay) -> Response:
    stored = found.response
    body = stored.get("body")
    headers = {REPLAY_HEADER: "true"}
    if stored.get("location"):
        headers["Location"] = stored["location"]
    content = b"" if body is None else json.dumps(body).encode()
    return StarletteResponse(
        content=content,
        status_code=found.status_code,
        media_type=stored.get("content_type") or "application/json",
        headers=headers,
    )
