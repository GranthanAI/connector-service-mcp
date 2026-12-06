"""WriteCountStore: the day's reserved write slots in Valkey (`conn:writes:{user}:{yyyymmdd}`, the IST day).

`reserve` takes a slot with INCR and gives it back when the count went over the cap, so two approvals at once cannot both take
the last one. With Valkey down every call answers "unavailable" (None) and the caller counts in the database instead.
"""

from datetime import date
from uuid import UUID

from redis.asyncio import Redis

from connector.platform.observability import VALKEY_ERRORS
from connector.platform.valkey.client import VALKEY_DOWN
from connector.platform.valkey.keys import KeyBuilder

TTL_S = 2 * 24 * 3600  # long enough to cover the IST day; the key is per day anyway


class ValkeyWriteCounterStore:
    def __init__(self, client: Redis, keys: KeyBuilder) -> None:
        self._client = client
        self._keys = keys

    async def get(self, user_id: UUID, day: date) -> int | None:
        try:
            raw = await self._client.get(self._keys.writes_today(user_id, day))
        except VALKEY_DOWN:
            VALKEY_ERRORS.labels("write_counter").inc()
            return None
        return int(raw) if raw is not None else None

    async def seed(self, user_id: UUID, day: date, value: int) -> None:
        """Start the day's count from the database's, only when the key does not exist yet."""
        try:
            await self._client.set(self._keys.writes_today(user_id, day), value, ex=TTL_S, nx=True)
        except VALKEY_DOWN:
            VALKEY_ERRORS.labels("write_counter").inc()

    async def reserve(self, user_id: UUID, day: date, cap: int) -> bool | None:
        key = self._keys.writes_today(user_id, day)
        try:
            count = int(await self._client.incr(key))
            if count == 1:
                await self._client.expire(key, TTL_S)
            if count > cap:
                await self._client.decr(key)
                return False
        except VALKEY_DOWN:
            VALKEY_ERRORS.labels("write_counter").inc()
            return None
        return True

    async def release(self, user_id: UUID, day: date) -> None:
        try:
            if int(await self._client.decr(self._keys.writes_today(user_id, day))) < 0:
                await self._client.set(self._keys.writes_today(user_id, day), 0, ex=TTL_S)
        except VALKEY_DOWN:
            VALKEY_ERRORS.labels("write_counter").inc()
