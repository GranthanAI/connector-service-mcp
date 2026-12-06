"""PurgeUser (LLD 5.3, HLD flow 6): everything we hold about a deleted account goes.

Order, each step in its own unit of work so a crash resumes cleanly when the message is redelivered:
1. look at `processed_events`: an event already finished does nothing;
2. write the tombstone (`deleted_users`) before touching anything, and refresh the cache, so a stale access token is
   refused from now on;
3. one `Disconnect` per live connection (actor `system`, reason `purge`): tokens move into a `revoke` job for apps
   that have a revoke call, credentials are deleted, the connection's account label is stripped, the event kind is
   `purged`, and `connector.disconnected` (reason `purge`) goes to the outbox;
4. strip labels from the user's remaining connections and connection events; delete their idempotency keys;
5. set `tool_calls.user_id = NULL` in batches of 1,000 (a SECURITY DEFINER function; the table is insert-only);
6. delete the user's `pending_actions` (a SECURITY DEFINER function: the runtime role has no DELETE);
7. final unit of work: `purged_at` on the tombstone and the `processed_events` row, together.
Finally the tool-list generation is bumped. The log line carries counts only.
"""

from collections.abc import Callable
from dataclasses import dataclass
from typing import Protocol
from uuid import UUID

import structlog

from connector.connections.use_cases.deleted_users import DeletedUsers
from connector.platform.context import RequestContext
from connector.platform.errors import NotConnected
from connector.platform.events import DisconnectReason
from connector.platform.ports import Clock, ToolCache, UnitOfWork

log = structlog.get_logger("connector.purge")

CONSUMER = "connector-user"
NULL_BATCH = 1000


class DisconnectPort(Protocol):
    async def __call__(
        self,
        ctx: RequestContext,
        conn_id: UUID,
        *,
        reason: DisconnectReason = "user",
        actor: str = "user",
        event_kind: str = "revoked",
        strip_account: bool = False,
    ) -> bool: ...


@dataclass(frozen=True)
class PurgeResult:
    already_done: bool
    connections: int = 0
    idempotency_keys: int = 0
    audit_rows: int = 0
    actions: int = 0


class PurgeUser:
    def __init__(
        self,
        uow_factory: Callable[[], UnitOfWork],
        disconnect: DisconnectPort,
        deleted_users: DeletedUsers,
        tool_cache: ToolCache,
        clock: Clock,
        *,
        null_batch: int = NULL_BATCH,
    ) -> None:
        self._uow_factory = uow_factory
        self._disconnect = disconnect
        self._deleted = deleted_users
        self._tool_cache = tool_cache
        self._clock = clock
        self._null_batch = null_batch

    async def __call__(self, user_id: UUID, event_id: str) -> PurgeResult:
        async with self._uow_factory() as uow:
            if await uow.inbox.seen(CONSUMER, event_id):
                return PurgeResult(already_done=True)
            await uow.deleted_users.tombstone(user_id, event_id, self._clock.now())
            await uow.commit()
        await self._deleted.mark_deleted(user_id)

        ctx = RequestContext(correlation_id=f"purge:{event_id}", user_id=user_id, caller="system")
        async with self._uow_factory() as uow:
            live = await uow.connections.list_for_user(user_id, live_only=True)
        disconnected = 0
        for rec in live:
            try:
                await self._disconnect(
                    ctx,
                    rec.id,
                    reason="purge",
                    actor="system",
                    event_kind="purged",
                    strip_account=True,
                )
                disconnected += 1
            except NotConnected:
                continue  # gone since we listed it

        async with self._uow_factory() as uow:
            for rec in await uow.connections.list_for_user(user_id, live_only=False):
                if rec.account_label or rec.account_ref or rec.scopes:
                    await uow.connections.update_account(rec.id, None, None, None)
            await uow.conn_events.strip_labels(user_id)
            keys = await uow.idempotency.delete_for_user(user_id)
            await uow.commit()

        audit_rows = 0
        while True:
            async with self._uow_factory() as uow:
                n = await uow.maintenance.null_tool_call_user(user_id, self._null_batch)
                await uow.commit()
            audit_rows += n
            if n == 0:
                break

        async with self._uow_factory() as uow:
            actions = await uow.actions.delete_for_user(user_id)
            await uow.commit()

        async with self._uow_factory() as uow:
            await uow.deleted_users.mark_purged(user_id, self._clock.now())
            await uow.inbox.claim(CONSUMER, event_id)
            await uow.commit()
        await self._tool_cache.bump_user_generation(user_id)
        log.info(
            "user_purged",
            connections=disconnected,
            idempotency_keys=keys,
            audit_rows=audit_rows,
            actions=actions,
            event_id=event_id,
        )
        return PurgeResult(False, disconnected, keys, audit_rows, actions)
