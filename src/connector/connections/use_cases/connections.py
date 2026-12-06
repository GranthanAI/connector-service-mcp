"""ListConnections and Disconnect (LLD 5.3). Nothing here ever returns a credential field."""

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from uuid import UUID

import structlog

from connector.connections.domain import Connection, ConnEvent, ConnStatus
from connector.connections.use_cases.deleted_users import DeletedUsers
from connector.connectors.domain import Catalog, revokes_at_app
from connector.oauth.domain.tokens import TokenSet
from connector.oauth.use_cases.revoke_queue import queue_revoke
from connector.platform import events
from connector.platform.aad import aad_credentials
from connector.platform.context import RequestContext
from connector.platform.errors import DecryptError, NotConnected
from connector.platform.events import DisconnectReason
from connector.platform.ids import ConnectionId, UserId
from connector.platform.ports import Clock, IdGenerator, SecretCipher, ToolCache, UnitOfWork
from connector.platform.records import ConnectionEventRecord, ConnectionRecord, CredentialRecord

log = structlog.get_logger("connector.connections")


@dataclass(frozen=True)
class ConnectionView:
    id: UUID
    app_id: str
    app_name: str
    status: str
    account_label: str | None
    created_at: datetime
    last_used_at: datetime | None
    needs_reauth_since: datetime | None
    revoke_at_app: bool = True


class ListConnections:
    def __init__(
        self,
        catalog: Catalog,
        uow_factory: Callable[[], UnitOfWork],
        deleted_users: DeletedUsers,
    ) -> None:
        self._deleted_users = deleted_users
        self._catalog = catalog
        self._uow_factory = uow_factory

    async def __call__(self, user_id: UUID) -> list[ConnectionView]:
        """The user's live connections, newest first."""
        if await self._deleted_users.is_deleted(user_id):
            return []
        async with self._uow_factory() as uow:
            rows = await uow.connections.list_for_user(user_id, live_only=True)
        rows.sort(key=lambda c: (c.created_at, c.id), reverse=True)
        return [
            ConnectionView(
                id=c.id,
                app_id=c.app_id,
                app_name=self._catalog.apps[c.app_id].name
                if c.app_id in self._catalog.apps
                else c.app_id,
                status=c.status.value,
                account_label=c.account_label,
                created_at=c.created_at,
                last_used_at=c.last_used_at,
                needs_reauth_since=c.needs_reauth_since,
                revoke_at_app=(
                    revokes_at_app(self._catalog.apps[c.app_id])
                    if c.app_id in self._catalog.apps
                    else True
                ),
            )
            for c in rows
        ]


def _domain(rec: ConnectionRecord) -> Connection:
    return Connection(
        id=ConnectionId(rec.id),
        user_id=UserId(rec.user_id),
        app_id=rec.app_id,
        status=rec.status,
        created_at=rec.created_at,
        needs_reauth_since=rec.needs_reauth_since,
        revoked_at=rec.revoked_at,
        last_used_at=rec.last_used_at,
    )


class Disconnect:
    """Revoke one connection. The user's tokens move, still encrypted, into a `revoke` job (the app is told later,
    with retries) and are deleted from `credentials`. Locks: connections row, then credentials row."""

    def __init__(
        self,
        uow_factory: Callable[[], UnitOfWork],
        cipher: SecretCipher,
        ids: IdGenerator,
        clock: Clock,
        tool_cache: ToolCache,
        catalog: Catalog,
    ) -> None:
        self._catalog = catalog
        self._uow_factory = uow_factory
        self._cipher = cipher
        self._ids = ids
        self._clock = clock
        self._tool_cache = tool_cache

    async def __call__(
        self,
        ctx: RequestContext,
        conn_id: UUID,
        *,
        reason: DisconnectReason = "user",
        actor: str = "user",
        event_kind: str = "revoked",
        strip_account: bool = False,
    ) -> bool:
        """True when a connection was revoked now; False when it was already revoked (a repeated DELETE).
        Raises NotConnected for an unknown id or another user's connection."""
        user_id = ctx.user_id
        if user_id is None:
            raise NotConnected("no user")
        now = self._clock.now()
        async with self._uow_factory() as uow:
            rec = await uow.connections.get(conn_id, for_update=True)
            if rec is None or rec.user_id != user_id:
                raise NotConnected(
                    "connection not found"
                )  # the same answer for "missing" and "not yours"
            if rec.status is ConnStatus.REVOKED:
                return False
            _domain(rec).transition(
                ConnEvent.DISCONNECT, now
            )  # raises InvalidTransition if not allowed
            creds = await uow.credentials.get(conn_id, for_update=True)
            app = self._catalog.apps.get(rec.app_id)
            if creds is not None:
                if app is None or revokes_at_app(app):
                    await self._queue_revoke(uow, rec, creds, now)
                # else: no revoke job for an app with no revocation endpoint (revoke_kind: none)
                await uow.credentials.delete(conn_id)
            await uow.connections.update_status(conn_id, ConnStatus.REVOKED, now)
            if strip_account:  # a purge keeps no account name, reference or scopes
                await uow.connections.update_account(conn_id, None, None, None)
            await uow.conn_events.insert(
                ConnectionEventRecord(
                    id=self._ids.new(),
                    connection_id=conn_id,
                    user_id=user_id,
                    kind=event_kind,
                    at=now,
                    details={"reason": reason, "actor": actor},
                    correlation_id=ctx.correlation_id or None,
                )
            )
            await uow.outbox.enqueue(
                events.disconnected(
                    event_id=self._ids.new(),
                    now=now,
                    correlation_id=ctx.correlation_id or None,
                    user_id=user_id,
                    app_id=rec.app_id,
                    connection_id=conn_id,
                    reason=reason,
                )
            )
            await uow.commit()
        await self._tool_cache.bump_user_generation(user_id)
        return True

    async def _queue_revoke(
        self, uow: UnitOfWork, rec: ConnectionRecord, creds: CredentialRecord, now: datetime
    ) -> None:
        try:
            access = self._cipher.decrypt(
                creds.access_token, aad_credentials(rec.id, rec.user_id, "access")
            )
            refresh = (
                self._cipher.decrypt(
                    creds.refresh_token, aad_credentials(rec.id, rec.user_id, "refresh")
                )
                if creds.refresh_token
                else None
            )
        except DecryptError:
            # The user must still be able to disconnect; without readable tokens there is nothing to revoke at the app.
            log.error("disconnect_cannot_read_credentials", connection_id=str(rec.id))
            return
        tokens = TokenSet(
            access.decode(), refresh.decode() if refresh else None, creds.expires_at, None
        )
        await queue_revoke(
            uow,
            self._cipher,
            now,
            ref_id=rec.id,
            user_id=rec.user_id,
            app_id=rec.app_id,
            tokens=tokens,
            connection_id=rec.id,
        )
