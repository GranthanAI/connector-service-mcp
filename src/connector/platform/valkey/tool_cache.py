"""ToolCache with a per-user generation counter (LLD D8).

The assembled tool list lives under `conn:tools:user:{user}:{generation}`. Bumping the generation (INCR) makes every
older list unreachable at once; the old keys simply expire. Valkey down: reads return None and writes are skipped.
"""

import json
from dataclasses import asdict
from typing import Any
from uuid import UUID

from redis.asyncio import Redis

from connector.platform.observability import VALKEY_ERRORS
from connector.platform.records import ExposedTool, RemoteTool
from connector.platform.valkey.client import VALKEY_DOWN
from connector.platform.valkey.keys import KeyBuilder

GENERATION_TTL_S = 7 * 24 * 3600
REMOTE_TTL_S = 900


def _exposed(d: dict[str, Any]) -> ExposedTool:
    return ExposedTool(**d)


def _remote(d: dict[str, Any]) -> RemoteTool:
    return RemoteTool(**d)


class ValkeyToolCache:
    def __init__(self, client: Redis, keys: KeyBuilder) -> None:
        self._client = client
        self._keys = keys

    async def generation(self, user_id: UUID) -> int:
        try:
            raw = await self._client.get(self._keys.user_gen(user_id))
        except VALKEY_DOWN:
            VALKEY_ERRORS.labels("tool_cache").inc()
            return 0
        return int(raw) if raw is not None else 0

    async def get_user_tools(self, user_id: UUID) -> list[ExposedTool] | None:
        try:
            gen = await self.generation(user_id)
            raw = await self._client.get(self._keys.user_tools(user_id, gen))
        except VALKEY_DOWN:
            VALKEY_ERRORS.labels("tool_cache").inc()
            return None
        return _load(raw, _exposed)

    async def set_user_tools(
        self, user_id: UUID, tools: list[ExposedTool], ttl_s: int, *, generation: int | None = None
    ) -> None:
        gen = await self.generation(user_id) if generation is None else generation
        await self._set(self._keys.user_tools(user_id, gen), [asdict(t) for t in tools], ttl_s)

    async def get_remote_tools(
        self, conn_id: UUID, catalog_version: str
    ) -> list[RemoteTool] | None:
        try:
            raw = await self._client.get(self._keys.remote_tools(conn_id, catalog_version))
        except VALKEY_DOWN:
            VALKEY_ERRORS.labels("tool_cache").inc()
            return None
        return _load(raw, _remote)

    async def set_remote_tools(
        self, conn_id: UUID, catalog_version: str, tools: list[RemoteTool]
    ) -> None:
        await self._set(
            self._keys.remote_tools(conn_id, catalog_version),
            [asdict(t) for t in tools],
            REMOTE_TTL_S,
        )

    async def bump_user_generation(self, user_id: UUID) -> None:
        key = self._keys.user_gen(user_id)
        try:
            async with self._client.pipeline(transaction=True) as pipe:
                pipe.incr(key)
                pipe.expire(key, GENERATION_TTL_S)
                await pipe.execute()
        except VALKEY_DOWN:
            VALKEY_ERRORS.labels(
                "tool_cache"
            ).inc()  # with Valkey down no cached list can be served either

    async def _set(self, key: str, value: list[dict[str, Any]], ttl_s: int) -> None:
        try:
            await self._client.set(key, json.dumps(value, default=dict), ex=ttl_s)
        except VALKEY_DOWN:
            VALKEY_ERRORS.labels("tool_cache").inc()


def _load[T](raw: Any, build: Any) -> list[T] | None:
    if raw is None:
        return None
    try:
        return [build(item) for item in json.loads(raw)]
    except (ValueError, TypeError):
        return None  # an unreadable entry is a miss
