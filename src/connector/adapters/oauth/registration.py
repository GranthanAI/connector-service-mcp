"""OAuth clients for every app: `ClientResolver` (static clients from settings, dynamically registered ones from the
database) and the dynamic registration itself (RFC 7591).

Rules that come from how apps treat grants (the MCP client guides of apps with dynamic registration):
- A dynamically registered client is registered ONCE and stored per (app, client id), with one marked current. A
  re-registration orphans the grants made under the old client, and a refresh with a client id that differs from the
  original grant is `invalid_grant`. So registration never happens automatically after the first time:
  if the current client's redirect URIs no longer include OAUTH_CALLBACK_URL, connecting is refused (APP_MISCONFIGURED)
  and the owner runs `scripts/oauth_client.py register` on purpose.
- Registration is serialised by the `dcr` lock, so two first connects at once register one client.
- It sends every redirect URI we will use (OAUTH_CALLBACK_URL plus OAUTH_EXTRA_REDIRECT_URIS).
- No registration endpoint in the metadata: manual credentials from settings (the two env vars connector.yaml names) are stored as
  a `manual` client; with neither, the app is APP_MISCONFIGURED.
"""

from collections.abc import Callable, Mapping
from datetime import datetime
from typing import Any

import structlog

from connector.adapters.oauth.client_store import EnvClientResolver
from connector.connectors.domain import AppSpec
from connector.platform.aad import aad_oauth_client
from connector.platform.errors import AppMisconfigured, AppUnavailable
from connector.platform.http.outbound import OutboundHttp
from connector.platform.ports import (
    AuthStrategy,
    Clock,
    DistributedLock,
    OAuthDiscovery,
    SecretCipher,
    UnitOfWork,
)
from connector.platform.records import AuthServerMeta, OAuthClient, OAuthClientRecord
from connector.platform.settings import Settings

log = structlog.get_logger("connector.registration")


class ClientResolver:
    def __init__(
        self,
        settings: Settings,
        static: EnvClientResolver,
        auth_kinds: Mapping[str, AuthStrategy],
        discovery: OAuthDiscovery,
        outbound: OutboundHttp,
        uow_factory: Callable[[], UnitOfWork],
        cipher: SecretCipher,
        lock: DistributedLock,
        lock_key: Callable[[str], str],
        clock: Clock,
    ) -> None:
        self._settings = settings
        self._static = static
        self._kinds = auth_kinds
        self._discovery = discovery
        self._outbound = outbound
        self._uow_factory = uow_factory
        self._cipher = cipher
        self._lock = lock
        self._lock_key = lock_key
        self._clock = clock

    # --- OAuthClientResolver ---

    def _from_env(self, app: AppSpec) -> bool:
        kind = self._kinds.get(app.auth)
        if kind is None:
            raise AppMisconfigured(f"unknown sign-in kind {app.auth!r}")
        return kind.client_from_env

    def is_configured(self, app: AppSpec) -> bool:
        if not self._from_env(app):
            return True  # discovery and registration need no configuration
        return self._static.is_configured(app)

    async def client_for(self, app: AppSpec) -> OAuthClient:
        if self._from_env(app):
            client = await self._static.client_for(app)
            return client
        async with self._uow_factory() as uow:
            rec = await uow.oauth_clients.get(app.app_id)
        if rec is None:
            rec = await self._register_once(app)
        self._check_usable(rec)
        return self._to_client(rec)

    async def client_by_id(self, app: AppSpec, client_id: str | None) -> OAuthClient | None:
        if self._from_env(app):
            current = (
                await self._static.client_for(app) if self._static.is_configured(app) else None
            )
            if current is None or (client_id is not None and client_id != current.client_id):
                return None  # the static client this grant was made under is no longer configured
            return current
        async with self._uow_factory() as uow:
            rec = (
                await uow.oauth_clients.get(app.app_id)
                if client_id is None
                else await uow.oauth_clients.get_by_id(app.app_id, client_id)
            )
        if rec is None or rec.broken_at is not None:
            return None
        return self._to_client(rec)

    # --- registration ---

    def _check_usable(self, rec: OAuthClientRecord) -> None:
        if rec.broken_at is not None:
            raise AppMisconfigured(
                "the OAuth client was rejected by the app; register a new one on purpose"
            )
        callback = self._settings.oauth_callback_url
        if callback not in rec.redirect_uris:
            log.error(
                "oauth_callback_not_registered",
                app_id=rec.app_id,
                hint=f"run `uv run python -m scripts.oauth_client register --app {rec.app_id}` to register a new client",
            )
            raise AppMisconfigured(
                "OAUTH_CALLBACK_URL is not one of the registered redirect URIs of the OAuth client"
            )

    def _to_client(self, rec: OAuthClientRecord) -> OAuthClient:
        secret = (
            self._cipher.decrypt(
                rec.client_secret, aad_oauth_client(rec.app_id, rec.client_id)
            ).decode()
            if rec.client_secret
            else None
        )
        return OAuthClient(rec.app_id, rec.client_id, secret, rec.source)

    async def _register_once(self, app: AppSpec) -> OAuthClientRecord:
        """The first connect for an app: register under the lock unless someone else just did."""
        meta = await self._discovery.discover(app)
        async with self._lock.hold(
            self._lock_key(app.app_id), ttl_ms=30_000, wait_ms=10_000
        ) as got:
            async with self._uow_factory() as uow:
                existing = await uow.oauth_clients.get(app.app_id)
            if existing is not None:
                return existing
            if not got:
                raise AppUnavailable("another instance is registering the OAuth client")
            return await self.register(app, meta=meta)

    async def register(
        self, app: AppSpec, *, meta: AuthServerMeta | None = None
    ) -> OAuthClientRecord:
        """Register a client with the app and make it the app's current client. Called on the first connect, and on
        purpose by scripts/oauth_client.py; never automatically afterwards."""
        meta = meta or await self._discovery.discover(app)
        now = self._clock.now()
        uris = list(self._settings.registration_redirect_uris)
        if meta.registration_endpoint:
            rec = await self._dynamic(app, meta, uris, now)
        else:
            rec = self._manual(app, meta, uris, now)
        async with self._uow_factory() as uow:
            await uow.oauth_clients.upsert(rec)
            await uow.commit()
        log.info(
            "oauth_client_registered", app_id=app.app_id, source=rec.source, redirect_uris=len(uris)
        )
        return rec

    async def _dynamic(
        self, app: AppSpec, meta: AuthServerMeta, uris: list[str], now: datetime
    ) -> OAuthClientRecord:
        body: dict[str, Any] = {
            "client_name": "GranthanAI",
            "redirect_uris": uris,
            "grant_types": ["authorization_code", "refresh_token"],
            "response_types": ["code"],
            "token_endpoint_auth_method": "none",
        }
        response = await self._outbound.request(
            app,
            "POST",
            meta.registration_endpoint or "",
            headers={"Accept": "application/json"},
            json=body,
        )
        if response.status_code not in (200, 201):
            log.warning("registration_refused", app_id=app.app_id, status=response.status_code)
            raise AppMisconfigured("the app refused our OAuth client registration")
        try:
            data = response.json()
            client_id = data["client_id"]
        except (ValueError, KeyError, TypeError):
            raise AppMisconfigured(
                "the app answered the registration without a client id"
            ) from None
        if not isinstance(client_id, str) or not client_id:
            raise AppMisconfigured("the app answered the registration without a client id")
        secret = data.get("client_secret")
        registered = data.get("redirect_uris")
        return OAuthClientRecord(
            app_id=app.app_id,
            client_id=client_id,
            client_secret=(
                self._cipher.encrypt(secret.encode(), aad_oauth_client(app.app_id, client_id))
                if isinstance(secret, str) and secret
                else None
            ),
            source="dcr",
            auth_server_meta={"issuer": meta.issuer, "token_endpoint": meta.token_endpoint},
            registered_at=now,
            redirect_uris=tuple(registered)
            if isinstance(registered, list) and registered
            else tuple(uris),
            issuer=meta.issuer,
        )

    def _manual(
        self, app: AppSpec, meta: AuthServerMeta, uris: list[str], now: datetime
    ) -> OAuthClientRecord:
        client_id, secret = self._settings.client_credentials(app)
        if not client_id:
            raise AppMisconfigured(
                "the app has no registration endpoint and no manual client is configured"
            )
        return OAuthClientRecord(
            app_id=app.app_id,
            client_id=client_id,
            client_secret=self._cipher.encrypt(
                secret.encode(), aad_oauth_client(app.app_id, client_id)
            )
            if secret
            else None,
            source="manual",
            auth_server_meta={"issuer": meta.issuer, "token_endpoint": meta.token_endpoint},
            registered_at=now,
            redirect_uris=tuple(uris),  # what we told the owner to register; the app is not asked
            issuer=meta.issuer,
        )
