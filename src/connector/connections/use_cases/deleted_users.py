"""DeletedUsers: has this account been deleted? (LLD 8.1, `deleted_users` tombstones).

auth-service keeps access tokens it already issued valid until they expire, so a deleted user can still reach us
after the purge. Connect, the OAuth callback, tool list and tool call ask here. The answer is cached (1 h for
"deleted", 60 s for "not deleted"); when the cache is down the table is read.
"""

from collections.abc import Callable
from uuid import UUID

from connector.platform.errors import AccountDeleted
from connector.platform.ports import DeletedUserCache, UnitOfWork


class DeletedUsers:
    def __init__(self, uow_factory: Callable[[], UnitOfWork], cache: DeletedUserCache) -> None:
        self._uow_factory = uow_factory
        self._cache = cache

    async def is_deleted(self, user_id: UUID) -> bool:
        cached = await self._cache.get(user_id)
        if cached is not None:
            return cached
        async with self._uow_factory() as uow:
            deleted = await uow.deleted_users.get(user_id) is not None
        await self._cache.put(user_id, deleted)
        return deleted

    async def mark_deleted(self, user_id: UUID) -> None:
        """Called right after the tombstone is written, so a stale "not deleted" answer is replaced at once."""
        await self._cache.put(user_id, True)

    async def ensure_active(self, user_id: UUID) -> None:
        if await self.is_deleted(user_id):
            raise AccountDeleted("this account was deleted")
