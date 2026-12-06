"""OAuthMetaCache: the discovery result for an app, cached for 1 h under conn:oauth:meta:{app_id}.
Valkey down: reads miss and writes are skipped (discovery just runs again)."""

import json
from dataclasses import asdict

from redis.asyncio import Redis

from connector.platform.observability import VALKEY_ERRORS
from connector.platform.records import AuthServerMeta
from connector.platform.valkey.client import VALKEY_DOWN
from connector.platform.valkey.keys import KeyBuilder

TTL_S = 3600


class ValkeyOAuthMetaCache:
    def __init__(self, client: Redis, keys: KeyBuilder) -> None:
        self._client = client
        self._keys = keys

    async def get(self, app_id: str) -> AuthServerMeta | None:
        try:
            raw = await self._client.get(self._keys.oauth_meta(app_id))
        except VALKEY_DOWN:
            VALKEY_ERRORS.labels("oauth_meta").inc()
            return None
        if raw is None:
            return None
        try:
            data = json.loads(raw)
            data["scopes_supported"] = tuple(data.get("scopes_supported", ()))
            return AuthServerMeta(**data)
        except (ValueError, TypeError):
            return None

    async def put(self, app_id: str, meta: AuthServerMeta) -> None:
        try:
            await self._client.set(
                self._keys.oauth_meta(app_id), json.dumps(asdict(meta)), ex=TTL_S
            )
        except VALKEY_DOWN:
            VALKEY_ERRORS.labels("oauth_meta").inc()
