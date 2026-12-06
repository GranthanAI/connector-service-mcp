"""DeletedUserCache: "is this user deleted?" for 1 h when yes, 60 s when no. Valkey down: reads return None (the
caller reads the table) and writes are skipped."""

from uuid import UUID

from redis.asyncio import Redis

from connector.platform.observability import VALKEY_ERRORS
from connector.platform.valkey.client import VALKEY_DOWN
from connector.platform.valkey.keys import KeyBuilder

DELETED_TTL_S = 3600
NOT_DELETED_TTL_S = 60


class ValkeyDeletedUserCache:
    def __init__(self, client: Redis, keys: KeyBuilder) -> None:
        self._client = client
        self._keys = keys

    async def get(self, user_id: UUID) -> bool | None:
        try:
            raw = await self._client.get(self._keys.deleted_user(user_id))
        except VALKEY_DOWN:
            VALKEY_ERRORS.labels("deleted_users").inc()
            return None
        if raw is None:
            return None
        return raw in ("1", b"1")

    async def put(self, user_id: UUID, deleted: bool) -> None:
        try:
            await self._client.set(
                self._keys.deleted_user(user_id),
                "1" if deleted else "0",
                ex=DELETED_TTL_S if deleted else NOT_DELETED_TTL_S,
            )
        except VALKEY_DOWN:
            VALKEY_ERRORS.labels("deleted_users").inc()
