"""LimitsCache: plan limits for 60 s (conn:limits) and the last known value for 24 h (conn:limits:last).

Valkey down: reads return None and writes are skipped; PlanGate then asks billing every time.
"""

from uuid import UUID

from redis.asyncio import Redis

from connector.platform.limits import PlanLimits
from connector.platform.observability import VALKEY_ERRORS
from connector.platform.valkey.client import VALKEY_DOWN
from connector.platform.valkey.keys import KeyBuilder

FRESH_TTL_S = 60
LAST_TTL_S = 24 * 3600


class ValkeyLimitsCache:
    def __init__(self, client: Redis, keys: KeyBuilder) -> None:
        self._client = client
        self._keys = keys

    async def get(self, user_id: UUID) -> PlanLimits | None:
        return await self._read(self._keys.limits(user_id))

    async def get_last(self, user_id: UUID) -> PlanLimits | None:
        return await self._read(self._keys.limits_last(user_id))

    async def put(self, user_id: UUID, limits: PlanLimits) -> None:
        fields: dict[str | bytes, str | int] = {
            "connectors": limits.connectors,
            "writes": limits.connector_writes_per_day,
        }
        targets = (
            (self._keys.limits(user_id), FRESH_TTL_S),
            (self._keys.limits_last(user_id), LAST_TTL_S),
        )
        try:
            async with self._client.pipeline(transaction=False) as pipe:
                for key, ttl in targets:
                    pipe.hset(key, mapping=fields)  # type: ignore[arg-type]
                    pipe.expire(key, ttl)
                await pipe.execute()
        except VALKEY_DOWN:
            VALKEY_ERRORS.labels("limits_cache").inc()

    async def _read(self, key: str) -> PlanLimits | None:
        try:
            data = await self._client.hgetall(key)
        except VALKEY_DOWN:
            VALKEY_ERRORS.labels("limits_cache").inc()
            return None
        if not data or "connectors" not in data or "writes" not in data:
            return None
        try:
            return PlanLimits(int(data["connectors"]), int(data["writes"]))
        except ValueError:
            return None
