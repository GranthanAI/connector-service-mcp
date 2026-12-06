"""OAuthStateStore: the state payload under its SHA-256 digest, read once with GETDEL.

Fails CLOSED: with Valkey down, connecting returns AppUnavailable. The PKCE verifier is stored here (it must
survive the redirect) and is never logged.
"""

import json
from datetime import datetime
from uuid import UUID

from redis.asyncio import Redis

from connector.platform.errors import AppUnavailable
from connector.platform.observability import VALKEY_ERRORS
from connector.platform.records import OAuthStatePayload
from connector.platform.valkey.client import VALKEY_DOWN
from connector.platform.valkey.keys import KeyBuilder


class ValkeyOAuthStateStore:
    def __init__(self, client: Redis, keys: KeyBuilder) -> None:
        self._client = client
        self._keys = keys

    async def put(self, digest: str, payload: OAuthStatePayload, ttl_s: int) -> None:
        body = json.dumps(
            {
                "user_id": str(payload.user_id),
                "app_id": payload.app_id,
                "verifier": payload.verifier,
                "return_to": payload.return_to,
                "connection_id": str(payload.connection_id) if payload.connection_id else None,
                "created_at": payload.created_at.isoformat(),
            }
        )
        try:
            await self._client.set(self._keys.oauth_state(digest), body, ex=ttl_s)
        except VALKEY_DOWN:
            VALKEY_ERRORS.labels("oauth_state").inc()
            raise AppUnavailable("sign-in state store unavailable") from None

    async def take(self, digest: str) -> OAuthStatePayload | None:
        try:
            raw = await self._client.getdel(self._keys.oauth_state(digest))
        except VALKEY_DOWN:
            VALKEY_ERRORS.labels("oauth_state").inc()
            raise AppUnavailable("sign-in state store unavailable") from None
        if raw is None:
            return None
        try:
            d = json.loads(raw)
            return OAuthStatePayload(
                user_id=UUID(d["user_id"]),
                app_id=d["app_id"],
                verifier=d["verifier"],
                return_to=d.get("return_to"),
                connection_id=UUID(d["connection_id"]) if d.get("connection_id") else None,
                created_at=datetime.fromisoformat(d["created_at"]),
            )
        except (ValueError, KeyError, TypeError):
            return None  # a corrupt entry is as good as none
