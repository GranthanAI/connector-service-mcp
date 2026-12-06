"""TokenService.get_fresh_token (LLD 5.3): a usable access token for a connection, refreshing it when needed.

Safety rules (they matter because apps like Notion ROTATE the refresh token on every refresh, and reusing an older
one revokes the whole grant):
- one refresh at a time per connection, under a distributed lock, double-checked after the lock is taken;
- the new tokens (the rotated refresh token included) are committed INSIDE the lock. A failed commit is retried once;
  if it still fails the new refresh token is lost, which is logged at critical level (the app keeps the previous
  token valid for a short grace period, so the next attempt can recover) and the call fails as AppUnavailable;
- the refresh uses the OAuth client the grant was issued to, never "whatever is current";
- `invalid_grant` is final: the connection becomes needs_reauth (reason `expired` after 179 days, else
  `invalid_grant`); `invalid_client` marks the client broken and the connection needs_reauth (`client_gone`);
  temporary failures change nothing and are retryable.
"""

from collections.abc import Callable
from datetime import datetime, timedelta
from uuid import UUID

import structlog

from connector.connections.domain import ConnStatus
from connector.connectors.domain import Catalog
from connector.oauth.domain.tokens import TokenSet, merge_refresh, needs_refresh
from connector.platform import events
from connector.platform.aad import aad_credentials
from connector.platform.errors import (
    AppRateLimited,
    AppUnavailable,
    CallTimeout,
    ClientRejected,
    DecryptError,
    NeedsReauth,
    RefreshRejected,
)
from connector.platform.ports import (
    Clock,
    DistributedLock,
    IdGenerator,
    Metrics,
    OAuthClientResolver,
    OAuthDiscovery,
    SecretCipher,
    TokenEndpoint,
    ToolCache,
    UnitOfWork,
)
from connector.platform.records import ConnectionEventRecord, ConnectionRecord, CredentialRecord

log = structlog.get_logger("connector.token_service")
LOCK_TTL_MS = 15_000
LOCK_WAIT_MS = 5_000
GRANT_LIFETIME = timedelta(
    days=179
)  # an app's refresh token lives about 180 days from first authorization


class TokenService:
    def __init__(
        self,
        uow_factory: Callable[[], UnitOfWork],
        cipher: SecretCipher,
        lock: DistributedLock,
        lock_key: Callable[[UUID], str],
        clients: OAuthClientResolver,
        discovery: OAuthDiscovery,
        token_endpoint: TokenEndpoint,
        clock: Clock,
        ids: IdGenerator,
        metrics: Metrics,
        tool_cache: ToolCache,
        catalog: Catalog,
    ) -> None:
        self._uow_factory = uow_factory
        self._cipher = cipher
        self._lock = lock
        self._lock_key = lock_key
        self._clients = clients
        self._discovery = discovery
        self._token_endpoint = token_endpoint
        self._clock = clock
        self._ids = ids
        self._metrics = metrics
        self._tool_cache = tool_cache
        self._catalog = catalog

    async def get_fresh_token(self, conn: ConnectionRecord, *, force: bool = False) -> TokenSet:
        if conn.status is not ConnStatus.ACTIVE:
            raise NeedsReauth("this connection needs to be reconnected")
        rec = await self._read(conn.id)
        tokens = self._open(conn, rec)
        if not force and not needs_refresh(tokens, self._clock.now()):
            return tokens
        seen = (
            rec.access_token.blob
        )  # a new refresh seals a new blob (fresh nonce), so this tells us someone else refreshed
        async with self._lock.hold(self._lock_key(conn.id), LOCK_TTL_MS, LOCK_WAIT_MS) as got:
            if (
                not got
            ):  # another instance holds it: use what it stored if it finished, else try again later
                rec2 = await self._read(conn.id)
                tokens2 = self._open(conn, rec2)
                if rec2.access_token.blob != seen or not needs_refresh(tokens2, self._clock.now()):
                    return tokens2
                raise AppUnavailable("another refresh is in progress")
            return await self._refresh_locked(conn, seen, force)

    # --- inside the lock ---

    async def _refresh_locked(self, conn: ConnectionRecord, seen: bytes, force: bool) -> TokenSet:
        async with self._uow_factory() as uow:
            current = await uow.connections.get(conn.id)
            rec = await uow.credentials.get(conn.id)
        if current is None or current.status is not ConnStatus.ACTIVE:
            raise NeedsReauth("this connection needs to be reconnected")
        if rec is None:
            raise NeedsReauth("no stored credentials")
        old = self._open(current, rec)
        # Double-check: someone refreshed while we waited for the lock.
        if rec.access_token.blob != seen or (
            not force and not needs_refresh(old, self._clock.now())
        ):
            return old
        app = self._catalog.app(current.app_id)
        if old.refresh_token is None:
            raise NeedsReauth("the app issued no refresh token")
        client = await self._clients.client_by_id(app, current.oauth_client_id)
        if client is None:
            await self._to_reauth(current, "client_gone")
            raise NeedsReauth("the OAuth client of this connection is no longer usable")
        meta = await self._discovery.discover(app)
        try:
            response = await self._token_endpoint.refresh(app, client, meta, old.refresh_token)
        except RefreshRejected:
            first = current.first_authorized_at or current.created_at
            expired = self._clock.now() - first > GRANT_LIFETIME
            await self._to_reauth(current, "expired" if expired else "invalid_grant")
            self._metrics.refresh(app.app_id, "rejected")
            raise NeedsReauth("the app no longer accepts this sign-in") from None
        except ClientRejected:
            async with self._uow_factory() as uow:
                await uow.oauth_clients.mark_broken(app.app_id, client.client_id, self._clock.now())
                await uow.commit()
            self._metrics.client_broken(app.app_id)
            log.critical("oauth_client_broken", app_id=app.app_id, client_id=client.client_id)
            await self._to_reauth(current, "client_gone")
            raise NeedsReauth("the OAuth client of this connection was rejected") from None
        except (AppUnavailable, AppRateLimited, CallTimeout):
            self._metrics.refresh(app.app_id, "unavailable")
            raise
        new = merge_refresh(old, response)
        await self._commit(current, new)
        self._metrics.refresh(app.app_id, "ok")
        return new

    async def _commit(self, conn: ConnectionRecord, tokens: TokenSet) -> None:
        for attempt in (1, 2):
            try:
                async with self._uow_factory() as uow:
                    now = self._clock.now()
                    await uow.credentials.upsert(self._seal(conn, tokens, now))
                    await uow.conn_events.insert(
                        ConnectionEventRecord(
                            id=self._ids.new(),
                            connection_id=conn.id,
                            user_id=conn.user_id,
                            kind="refreshed",
                            at=now,
                            details={"app_id": conn.app_id},
                        )
                    )
                    await uow.commit()
                return
            except Exception as exc:
                log.warning("refresh_commit_retry", attempt=attempt, error=type(exc).__name__)
        # The rotated refresh token could not be stored. The app still honours the previous one for a short grace
        # period, so the next call can recover, but this must be looked at.
        log.critical("refresh_commit_failed", app_id=conn.app_id, connection_id=str(conn.id))
        raise AppUnavailable("could not store the refreshed tokens")

    async def mark_needs_reauth(self, conn: ConnectionRecord, reason: str) -> None:
        """The app keeps rejecting this connection's token (a second 401 after a forced refresh)."""
        await self._to_reauth(conn, reason)

    async def _to_reauth(self, conn: ConnectionRecord, reason: str) -> None:
        now = self._clock.now()
        async with self._uow_factory() as uow:
            current = await uow.connections.get(conn.id, for_update=True)
            if current is None or current.status is not ConnStatus.ACTIVE:
                return
            await uow.connections.update_status(conn.id, ConnStatus.NEEDS_REAUTH, now)
            await uow.conn_events.insert(
                ConnectionEventRecord(
                    id=self._ids.new(),
                    connection_id=conn.id,
                    user_id=conn.user_id,
                    kind="refresh_failed",
                    at=now,
                    details={"reason": reason},
                )
            )
            await uow.outbox.enqueue(
                events.needs_reauth(
                    event_id=self._ids.new(),
                    now=now,
                    correlation_id=None,
                    user_id=conn.user_id,
                    app_id=conn.app_id,
                    connection_id=conn.id,
                    reason=reason,
                )
            )
            await uow.commit()
        await self._tool_cache.bump_user_generation(conn.user_id)
        log.warning(
            "connection_needs_reauth", app_id=conn.app_id, connection_id=str(conn.id), reason=reason
        )

    # --- storage ---

    async def _read(self, conn_id: UUID) -> CredentialRecord:
        async with self._uow_factory() as uow:
            rec = await uow.credentials.get(conn_id)
        if rec is None:
            raise NeedsReauth("no stored credentials")
        return rec

    def _open(self, conn: ConnectionRecord, rec: CredentialRecord) -> TokenSet:
        try:
            access = self._cipher.decrypt(
                rec.access_token, aad_credentials(conn.id, conn.user_id, "access")
            )
            refresh = (
                self._cipher.decrypt(
                    rec.refresh_token, aad_credentials(conn.id, conn.user_id, "refresh")
                )
                if rec.refresh_token
                else None
            )
        except DecryptError:
            raise  # logged and counted by the cipher; renders as a hidden 500
        return TokenSet(
            access.decode(), refresh.decode() if refresh else None, rec.expires_at, None
        )

    def _seal(self, conn: ConnectionRecord, tokens: TokenSet, now: datetime) -> CredentialRecord:
        return CredentialRecord(
            connection_id=conn.id,
            access_token=self._cipher.encrypt(
                tokens.access_token.encode(), aad_credentials(conn.id, conn.user_id, "access")
            ),
            refresh_token=(
                self._cipher.encrypt(
                    tokens.refresh_token.encode(), aad_credentials(conn.id, conn.user_id, "refresh")
                )
                if tokens.refresh_token
                else None
            ),
            expires_at=tokens.expires_at,
            updated_at=now,
        )
