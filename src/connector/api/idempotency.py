"""Idempotent POST routes (connect, reconnect, approve, deny).

Key = (X-User-Id, route template, Idempotency-Key). The stored response (status, body, content type) is replayed
until it is `ttl_seconds` old (24 h by default). The same key with a different body -> 422 IDEMPOTENCY_MISMATCH; the
same key while the first request still runs -> 409 IDEMPOTENCY_IN_PROGRESS; a missing key -> 400
IDEMPOTENCY_KEY_REQUIRED. Server errors (5xx) are not stored: the key is released so the client can retry.

OAuth start routes (connect, reconnect) use `idempotent_route(ttl_seconds=600, seal_response=True)`: their response
holds the one-time OAuth `state`, so it lives only as long as the state does and is stored encrypted, never in
plain text. A stored response that cannot be decrypted is a 500 and the key is released.

    router = APIRouter(route_class=IdempotentRoute)                                        # defaults
    router = APIRouter(route_class=idempotent_route(ttl_seconds=600, seal_response=True))  # OAuth start routes
"""

import base64
import hashlib
import json
import re
from collections.abc import Callable, Coroutine
from typing import Any

from fastapi import Request, Response
from fastapi.routing import APIRoute
from starlette.responses import Response as StarletteResponse

from connector.api.errors import render
from connector.platform.aad import aad_idempotency
from connector.platform.context import current_context
from connector.platform.errors import (
    ConnectorError,
    DecryptError,
    IdempotencyInProgress,
    IdempotencyKeyRequired,
    IdempotencyMismatch,
    Unauthenticated,
)
from connector.platform.records import IdemInProgress, IdemMismatch, IdemReplay, Sealed

LOCK_SECONDS = 30
DAY_SECONDS = 24 * 3600
KEY = re.compile(r"^[\x21-\x7e]{1,255}$")  # printable ASCII, no spaces
REPLAY_HEADER = "Idempotent-Replay"


def idempotent_route(ttl_seconds: int = DAY_SECONDS, seal_response: bool = False) -> type[APIRoute]:
    class _Route(APIRoute):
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
                        scope, key, digest, container.clock.now(), LOCK_SECONDS, ttl_seconds
                    )
                    await uow.commit()
                if isinstance(begin, IdemMismatch):
                    raise IdempotencyMismatch(
                        "This Idempotency-Key was used with a different request."
                    )
                if isinstance(begin, IdemInProgress):
                    raise IdempotencyInProgress(
                        "A request with this Idempotency-Key is still running.", retry_after=1
                    )
                if isinstance(begin, IdemReplay):
                    try:
                        return _replay(
                            begin, container.cipher if seal_response else None, scope, key
                        )
                    except DecryptError:
                        await _release(container, scope, key, force=True)
                        raise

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
                stored = _stored(response)
                if seal_response:
                    stored = _seal(container.cipher, scope, key, stored)
                async with container.uow_factory() as uow:
                    await uow.idempotency.complete(scope, key, response.status_code, stored)
                    await uow.commit()
                return response

            return handler

    return _Route


class IdempotentRoute(idempotent_route()):  # type: ignore[misc]
    """The defaults: 24 h, response stored as is."""


async def _release(container: Any, scope: str, key: str, *, force: bool = False) -> None:
    async with container.uow_factory() as uow:
        await uow.idempotency.release(scope, key, force=force)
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


def _seal(cipher: Any, scope: str, key: str, stored: dict[str, Any]) -> dict[str, Any]:
    sealed = cipher.encrypt(json.dumps(stored).encode(), aad_idempotency(scope, key))
    return {"sealed": base64.b64encode(sealed.blob).decode(), "key_id": sealed.key_id}


def _unseal(cipher: Any, scope: str, key: str, data: dict[str, Any]) -> dict[str, Any]:
    try:
        sealed = Sealed(str(data["key_id"]), base64.b64decode(str(data["sealed"]), validate=True))
        plain = cipher.decrypt(sealed, aad_idempotency(scope, key))
        result = json.loads(plain)
    except DecryptError:
        raise
    except (KeyError, ValueError, TypeError):
        raise DecryptError("cannot read the stored response") from None
    if not isinstance(result, dict):
        raise DecryptError("cannot read the stored response")
    return result


def _replay(found: IdemReplay, cipher: Any | None, scope: str, key: str) -> Response:
    stored = (
        _unseal(cipher, scope, key, dict(found.response)) if cipher is not None else found.response
    )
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
