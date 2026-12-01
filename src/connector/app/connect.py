"""StartConnect and CompleteConnect (LLD 5.3): connecting a user's account to an app with OAuth.

StartConnect builds the authorize URL (PKCE S256, a one-time state). CompleteConnect takes the state first (single
use), exchanges the code, reads the account label, then stores the encrypted tokens, the event and the outbox row in
one transaction. Reconnect (a state that carries a connection id) is Phase 5.
"""

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime, timedelta
from urllib.parse import urlencode
from uuid import UUID

import structlog

from connector.app import events
from connector.app.aad import aad_credentials
from connector.app.context import RequestContext
from connector.app.deleted_users import DeletedUsers
from connector.app.plan_gate import PlanGate
from connector.app.ports import (
    AccountInfo,
    Clock,
    IdGenerator,
    Metrics,
    OAuthClientResolver,
    OAuthDiscovery,
    OAuthStateStore,
    RateLimiter,
    SecretCipher,
    TokenEndpoint,
    ToolCache,
    UnitOfWork,
)
from connector.app.records import (
    AccountLabel,
    AuthServerMeta,
    ConnectionEventRecord,
    ConnectionRecord,
    CredentialRecord,
    OAuthClient,
    OAuthStatePayload,
)
from connector.app.revoke_queue import queue_revoke
from connector.domain.catalog import AppSpec, AuthKind, Catalog
from connector.domain.connection import Connection, ConnEvent, ConnStatus
from connector.domain.errors import (
    AlreadyConnected,
    AppNotSupported,
    ConnectorError,
    ConnectorLimit,
    NotConnected,
    OAuthDenied,
    OAuthExchangeFailed,
    OAuthStateInvalid,
    RateLimited,
)
from connector.domain.ids import ConnectionId, UserId
from connector.domain.limits import can_connect
from connector.domain.oauth import DEFAULT_RETURN_TO, OAuthState, PkcePair, safe_return_to
from connector.domain.tokens import TokenSet

log = structlog.get_logger("connector.connect")
_BACKGROUND: set[asyncio.Task[None]] = set()  # keeps fire-and-forget tasks alive until they finish
STATE_TTL_S = 600


@dataclass(frozen=True)
class AuthorizeUrl:
    url: str


@dataclass(frozen=True)
class ConnectResult:
    app_id: str
    return_to: str
    connection_id: UUID


@dataclass(frozen=True)
class ConnectDeps:
    catalog: Catalog
    uow_factory: Callable[[], UnitOfWork]
    plan_gate: PlanGate
    clients: OAuthClientResolver
    discovery: OAuthDiscovery
    state_store: OAuthStateStore
    clock: Clock
    ids: IdGenerator
    metrics: Metrics
    deleted_users: DeletedUsers

    def usable_app(self, app_id: str) -> AppSpec:
        app = self.catalog.app(app_id)  # AppNotSupported for an unknown app
        if not app.enabled or not self.clients.is_configured(app):
            raise AppNotSupported("this app is not available")
        return app


class StartConnect:
    def __init__(self, deps: ConnectDeps, *, rate_limiter: RateLimiter, callback_url: str) -> None:
        self._d = deps
        self._rate_limiter = rate_limiter
        self._callback_url = callback_url

    async def __call__(
        self, ctx: RequestContext, app_id: str, return_to: str | None = None
    ) -> AuthorizeUrl:
        user_id = ctx.user_id
        if user_id is None:
            raise AppNotSupported("no user")
        await self._d.deleted_users.ensure_active(user_id)
        app = self._d.usable_app(app_id)

        decision = await self._rate_limiter.take("connect_user", str(user_id))
        if not decision.allowed:
            raise RateLimited("too many connect attempts", retry_after=decision.retry_after_s)

        limits = await self._d.plan_gate.for_connect(
            user_id
        )  # AppUnavailable when billing is down and unknown
        async with self._d.uow_factory() as uow:
            live = await uow.connections.list_for_user(user_id, live_only=True)
        if any(c.app_id == app_id for c in live):
            raise AlreadyConnected("this app is already connected")
        if not can_connect(limits, len(live)):
            raise ConnectorLimit("your plan's connection limit is reached")

        meta = await self._d.discovery.discover(app)
        client = await self._d.clients.client_for(app)

        url = await _authorize_url(
            self._d, app, meta, client, user_id, return_to, None, self._callback_url
        )
        return AuthorizeUrl(url)


class StartReconnect:
    """Sign in again for a connection in `needs_reauth`: the state carries the connection id, so the callback updates
    the same row. Someone else's connection is NotConnected; one that is already active is AlreadyConnected."""

    def __init__(self, deps: ConnectDeps, *, rate_limiter: RateLimiter, callback_url: str) -> None:
        self._d = deps
        self._rate_limiter = rate_limiter
        self._callback_url = callback_url

    async def __call__(
        self, ctx: RequestContext, conn_id: UUID, return_to: str | None = None
    ) -> AuthorizeUrl:
        user_id = ctx.user_id
        if user_id is None:
            raise NotConnected("no user")
        await self._d.deleted_users.ensure_active(user_id)
        async with self._d.uow_factory() as uow:
            conn = await uow.connections.get(conn_id)
        if conn is None or conn.user_id != user_id or conn.status is ConnStatus.REVOKED:
            raise NotConnected("connection not found")
        if conn.status is ConnStatus.ACTIVE:
            raise AlreadyConnected("this connection is active; it does not need to be reconnected")
        app = self._d.usable_app(conn.app_id)
        decision = await self._rate_limiter.take("connect_user", str(user_id))
        if not decision.allowed:
            raise RateLimited("too many connect attempts", retry_after=decision.retry_after_s)
        meta = await self._d.discovery.discover(app)
        client = await self._d.clients.client_for(app)
        url = await _authorize_url(
            self._d, app, meta, client, user_id, return_to, conn_id, self._callback_url
        )
        return AuthorizeUrl(url)


async def _authorize_url(
    d: ConnectDeps,
    app: AppSpec,
    meta: AuthServerMeta,
    client: OAuthClient,
    user_id: UUID,
    return_to: str | None,
    connection_id: UUID | None,
    callback_url: str,
) -> str:
    """Store the one-time state and build the app's authorize URL (PKCE S256)."""
    pkce, state = PkcePair.new(), OAuthState.new()
    payload = OAuthStatePayload(
        user_id=user_id,
        app_id=app.app_id,
        verifier=pkce.verifier,
        return_to=safe_return_to(return_to) if return_to else None,
        connection_id=connection_id,
        created_at=d.clock.now(),
    )
    await d.state_store.put(state.digest, payload, STATE_TTL_S)
    params = {
        "response_type": "code",
        "client_id": client.client_id,
        "redirect_uri": callback_url,
        "state": state.raw,
        "code_challenge": pkce.challenge,
        "code_challenge_method": "S256",
    }
    if app.auth is AuthKind.OAUTH_DISCOVERY:
        if meta.scopes_supported:  # a scope only when the server lists some
            params["scope"] = " ".join(meta.scopes_supported)
        if app.send_resource and app.mcp_url:
            params["resource"] = app.mcp_url
    elif app.scopes:
        params["scope"] = " ".join(app.scopes)
    params.update(app.authorize_extra_params)
    d.metrics.oauth(app.app_id, "reconnect_started" if connection_id else "started")
    return f"{meta.authorization_endpoint}?{urlencode(params)}"


class CompleteConnect:
    def __init__(
        self,
        deps: ConnectDeps,
        *,
        token_endpoint: TokenEndpoint,
        account_info: AccountInfo,
        cipher: SecretCipher,
        tool_cache: ToolCache,
        warm_up: Callable[[UUID], Awaitable[object]] | None = None,
    ) -> None:
        self._warm_up = warm_up
        self._d = deps
        self._token_endpoint = token_endpoint
        self._account_info = account_info
        self._cipher = cipher
        self._tool_cache = tool_cache

    async def __call__(
        self,
        ctx: RequestContext,
        raw_state: str | None,
        code: str | None,
        error: str | None,
    ) -> ConnectResult:
        # 1. The state is taken (and so spent) before anything else, so a replayed callback can do nothing.
        payload = (
            await self._d.state_store.take(OAuthState.digest_of(raw_state)) if raw_state else None
        )
        if payload is None:
            self._d.metrics.oauth("unknown", "state_invalid")
            raise OAuthStateInvalid("unknown, used or expired state")
        app_id = payload.app_id
        try:
            return await self._complete(ctx, payload, code, error)
        except ConnectorError as exc:
            self._d.metrics.oauth(app_id, exc.code.lower())
            raise

    async def _complete(
        self, ctx: RequestContext, payload: OAuthStatePayload, code: str | None, error: str | None
    ) -> ConnectResult:
        now = self._d.clock.now()
        if now - payload.created_at > timedelta(seconds=STATE_TTL_S):
            raise OAuthStateInvalid("the sign-in took too long")
        await self._d.deleted_users.ensure_active(payload.user_id)
        if error:
            if error == "access_denied":
                raise OAuthDenied("the user declined")
            raise OAuthExchangeFailed("the app reported an error")
        if not code:
            raise OAuthExchangeFailed("no authorization code")

        app = self._d.usable_app(payload.app_id)
        user_id = payload.user_id
        limits = await self._d.plan_gate.for_connect(
            user_id
        )  # network call, so before the transaction
        meta = await self._d.discovery.discover(app)
        client = await self._d.clients.client_for(app)
        tokens = await self._token_endpoint.exchange(app, client, meta, code, payload.verifier)
        label = await self._account_info.label(app, tokens)

        correlation = ctx.correlation_id or None
        if payload.connection_id is not None:
            return await self._reconnect(payload, app, client, tokens, label, now, correlation)
        conn_id = self._d.ids.new()
        refusal: ConnectorError | None = None
        async with self._d.uow_factory() as uow:
            live = await uow.connections.list_for_user(user_id, live_only=True)
            if any(c.app_id == app.app_id for c in live):
                refusal = AlreadyConnected("this app is already connected")
            elif not can_connect(limits, len(live)):
                refusal = ConnectorLimit("your plan's connection limit is reached")
            else:
                rec = ConnectionRecord(
                    id=conn_id,
                    user_id=user_id,
                    app_id=app.app_id,
                    status=ConnStatus.ACTIVE,
                    catalog_version=self._d.catalog.version,
                    created_at=now,
                    account_label=label.label,
                    account_ref=label.ref,
                    scopes=tokens.scope or " ".join(app.scopes) or None,
                    oauth_client_id=client.client_id,
                    first_authorized_at=now,
                )
                try:
                    await uow.connections.insert(rec)  # the partial unique index is the last guard
                except AlreadyConnected as exc:  # a second callback won the race
                    refusal = exc
            if refusal is not None:
                # These tokens were issued to us but will not be kept: queue their revocation at the app.
                await queue_revoke(
                    uow,
                    self._cipher,
                    now,
                    ref_id=conn_id,
                    user_id=user_id,
                    app_id=app.app_id,
                    tokens=tokens,
                )
                await uow.commit()
            else:
                await self._store(uow, conn_id, user_id, app, tokens, now, correlation)
                await uow.commit()
        if refusal is not None:
            raise refusal

        await self._tool_cache.bump_user_generation(user_id)
        self._warm(user_id)
        self._d.metrics.oauth(app.app_id, "connected")
        return ConnectResult(app.app_id, payload.return_to or DEFAULT_RETURN_TO, conn_id)

    def _warm(self, user_id: UUID) -> None:
        """Warm the user's tool list in the background: never delays the redirect, errors are only logged."""
        if self._warm_up is None:
            return
        warm_up = self._warm_up

        async def run() -> None:
            try:
                await warm_up(user_id)
            except Exception as exc:
                log.info("tool_warm_up_failed", error=type(exc).__name__)

        task = asyncio.create_task(run())
        _BACKGROUND.add(task)
        task.add_done_callback(_BACKGROUND.discard)

    async def _reconnect(
        self,
        payload: OAuthStatePayload,
        app: AppSpec,
        client: OAuthClient,
        tokens: TokenSet,
        label: AccountLabel,
        now: datetime,
        correlation: str | None,
    ) -> ConnectResult:
        """The same connection row comes back to active with new credentials and the current client."""
        assert payload.connection_id is not None
        user_id, conn_id = payload.user_id, payload.connection_id
        refusal: ConnectorError | None = None
        async with self._d.uow_factory() as uow:
            rec = await uow.connections.get(conn_id, for_update=True)
            if rec is None or rec.user_id != user_id or rec.status is ConnStatus.REVOKED:
                refusal = NotConnected("connection not found")
            elif rec.status is ConnStatus.ACTIVE:
                refusal = AlreadyConnected("this connection is already active")
            if refusal is not None:  # the tokens we were issued will not be kept
                await queue_revoke(
                    uow,
                    self._cipher,
                    now,
                    ref_id=self._d.ids.new(),
                    user_id=user_id,
                    app_id=app.app_id,
                    tokens=tokens,
                )
                await uow.commit()
            else:
                assert rec is not None
                _domain(rec).transition(ConnEvent.REAUTH_OK, now)  # NEEDS_REAUTH -> ACTIVE
                await uow.credentials.upsert(self._seal(conn_id, user_id, tokens, now))
                await uow.connections.update_status(conn_id, ConnStatus.ACTIVE, now)
                await uow.connections.update_account(
                    conn_id, label.label or rec.account_label, label.ref or rec.account_ref,
                    tokens.scope or " ".join(app.scopes) or rec.scopes,
                )  # fmt: skip
                await uow.connections.update_grant(conn_id, client.client_id, now)
                await uow.conn_events.insert(
                    ConnectionEventRecord(
                        id=self._d.ids.new(), connection_id=conn_id, user_id=user_id, kind="reconnected",
                        at=now, details={"app_id": app.app_id}, correlation_id=correlation,
                    )
                )  # fmt: skip
                await uow.outbox.enqueue(
                    events.connected(
                        event_id=self._d.ids.new(), now=now, correlation_id=correlation, user_id=user_id,
                        app_id=app.app_id, connection_id=conn_id, reconnect=True,
                    )
                )  # fmt: skip
                await uow.commit()
        if refusal is not None:
            raise refusal
        await self._tool_cache.bump_user_generation(user_id)
        self._warm(user_id)
        self._d.metrics.oauth(app.app_id, "reconnected")
        return ConnectResult(app.app_id, payload.return_to or DEFAULT_RETURN_TO, conn_id)

    def _seal(
        self, conn_id: UUID, user_id: UUID, tokens: TokenSet, now: datetime
    ) -> CredentialRecord:
        return CredentialRecord(
            connection_id=conn_id,
            access_token=self._cipher.encrypt(
                tokens.access_token.encode(), aad_credentials(conn_id, user_id, "access")
            ),
            refresh_token=(
                self._cipher.encrypt(
                    tokens.refresh_token.encode(), aad_credentials(conn_id, user_id, "refresh")
                )
                if tokens.refresh_token
                else None
            ),
            expires_at=tokens.expires_at,
            updated_at=now,
        )

    async def _store(
        self,
        uow: UnitOfWork,
        conn_id: UUID,
        user_id: UUID,
        app: AppSpec,
        tokens: TokenSet,
        now: datetime,
        correlation: str | None,
    ) -> None:
        await uow.credentials.upsert(
            CredentialRecord(
                connection_id=conn_id,
                access_token=self._cipher.encrypt(
                    tokens.access_token.encode(), aad_credentials(conn_id, user_id, "access")
                ),
                refresh_token=(
                    self._cipher.encrypt(
                        tokens.refresh_token.encode(), aad_credentials(conn_id, user_id, "refresh")
                    )
                    if tokens.refresh_token
                    else None
                ),
                expires_at=tokens.expires_at,
                updated_at=now,
            )
        )
        await uow.conn_events.insert(
            ConnectionEventRecord(
                id=self._d.ids.new(),
                connection_id=conn_id,
                user_id=user_id,
                kind="connected",
                at=now,
                details={"app_id": app.app_id},
                correlation_id=correlation,
            )
        )
        await uow.outbox.enqueue(
            events.connected(
                event_id=self._d.ids.new(),
                now=now,
                correlation_id=correlation,
                user_id=user_id,
                app_id=app.app_id,
                connection_id=conn_id,
                reconnect=False,
            )
        )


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
