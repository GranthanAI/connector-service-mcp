"""ListConnections and Disconnect (LLD 5.3). Nothing here ever returns a credential field."""

import json
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from uuid import UUID

import structlog

from connector.app import events
from connector.app.aad import aad_credentials, aad_job_payload
from connector.app.context import RequestContext
from connector.app.events import DisconnectReason
from connector.app.ports import Clock, IdGenerator, SecretCipher, ToolCache, UnitOfWork
from connector.app.records import ConnectionEventRecord, ConnectionRecord, CredentialRecord
from connector.domain.catalog import Catalog
from connector.domain.connection import Connection, ConnEvent, ConnStatus
from connector.domain.errors import DecryptError, NotConnected
from connector.domain.ids import ConnectionId, UserId

log = structlog.get_logger("connector.connections")
REVOKE_ATTEMPTS = 6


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


class ListConnections:
    def __init__(self, catalog: Catalog, uow_factory: Callable[[], UnitOfWork]) -> None:
        self._catalog = catalog
        self._uow_factory = uow_factory

    async def __call__(self, user_id: UUID) -> list[ConnectionView]:
        """The user's live connections, newest first."""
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
    ) -> None:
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
            if creds is not None:
                await self._queue_revoke(uow, rec, creds, now)
                await uow.credentials.delete(conn_id)
            await uow.connections.update_status(conn_id, ConnStatus.REVOKED, now)
            await uow.conn_events.insert(
                ConnectionEventRecord(
                    id=self._ids.new(),
                    connection_id=conn_id,
                    user_id=user_id,
                    kind="revoked",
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
        dedupe = f"revoke:{rec.id}"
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
        payload = json.dumps(
            {
                "access_token": access.decode(),
                "refresh_token": refresh.decode() if refresh else None,
                "expires_at": creds.expires_at.isoformat() if creds.expires_at else None,
            }
        ).encode()
        sealed = self._cipher.encrypt(payload, aad_job_payload("revoke", dedupe))
        await uow.jobs.enqueue(
            "revoke",
            {"connection_id": str(rec.id), "user_id": str(rec.user_id), "app_id": rec.app_id},
            now,
            dedupe_key=dedupe,
            payload_sealed=sealed,
            max_attempts=REVOKE_ATTEMPTS,
        )
