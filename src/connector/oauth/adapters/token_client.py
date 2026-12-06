"""TokenEndpoint: code exchange, refresh and revoke for the apps in connectors/.

Static sign-in (`auth.kind: oauth_static`, e.g. a GitHub-style OAuth app):
- the token endpoint is form-encoded, answered with `Accept: application/json`; a failure can come back as HTTP 200
  with {"error": ...}, so any "error" key is a failed exchange;
- OAuth-app tokens normally have no expires_in and no refresh token: expires_at stays None.

Discovery sign-in (`auth.kind: oauth_discovery`, a public client with PKCE):
- authorization_code and refresh_token grants (form POST) with `resource=<mcp url>` (RFC 8707) unless connector.yaml
  says `auth.send_resource: false`; no client secret unless registration returned one;
- every refresh rotates the refresh token (the caller stores the new one inside its refresh lock);
- the first token response may carry workspace_id / workspace_name, returned as `TokenSet.identity`;
- errors: `invalid_grant` is final (RefreshRejected), `invalid_client` means our registration is unusable
  (ClientRejected), `temporarily_unavailable`, 5xx and timeouts are retryable (AppUnavailable), 429 is AppRateLimited.

Revoke goes to the connector's revoke strategy (connector/connectors/revoke_kinds.py).
Errors never carry the code, the verifier, a token or the app's error description.
"""

from collections.abc import Mapping
from datetime import timedelta
from typing import Any

import structlog

from connector.connectors.domain import AppSpec
from connector.oauth.adapters.responses import json_dict, raise_unavailable_or_limited
from connector.oauth.domain.tokens import TokenSet
from connector.platform.errors import (
    AppMisconfigured,
    AppUnavailable,
    ClientRejected,
    OAuthExchangeFailed,
    RefreshRejected,
)
from connector.platform.http.outbound import OutboundHttp
from connector.platform.ports import AuthStrategy, Clock, RevokeStrategy
from connector.platform.records import AuthServerMeta, OAuthClient

log = structlog.get_logger("connector.oauth")
IDENTITY_FIELDS = ("workspace_id", "workspace_name", "bot_id", "owner")
RETRYABLE_ERRORS = {"temporarily_unavailable", "server_error"}


class TokenClient:
    def __init__(
        self,
        outbound: OutboundHttp,
        clock: Clock,
        callback_url: str,
        auth_kinds: Mapping[str, AuthStrategy],
        revokers: Mapping[str, RevokeStrategy],
    ) -> None:
        self._outbound = outbound
        self._clock = clock
        self._callback = callback_url
        self._auth_kinds = auth_kinds
        self._revokers = revokers

    def _public(self, app: AppSpec) -> bool:
        kind = self._auth_kinds.get(app.auth)
        if kind is None:
            raise AppMisconfigured(f"unknown sign-in kind {app.auth!r}")
        return kind.public_client

    # --- exchange ---

    async def exchange(
        self, app: AppSpec, client: OAuthClient, meta: AuthServerMeta, code: str, verifier: str
    ) -> TokenSet:
        public = self._public(app)
        form = {
            "client_id": client.client_id,
            "code": code,
            "redirect_uri": self._callback,
            "code_verifier": verifier,
        }
        if public:
            form["grant_type"] = "authorization_code"
        if client.client_secret or not public:
            form["client_secret"] = client.client_secret or ""
        self._add_resource(app, form)
        response = await self._outbound.request(
            app, "POST", meta.token_endpoint, headers={"Accept": "application/json"}, data=form
        )
        data = json_dict(response)
        raise_unavailable_or_limited(response)
        if response.status_code >= 400 or "error" in data or not _token(data):
            log.warning(
                "oauth_exchange_failed",
                app_id=app.app_id,
                error=str(data.get("error", "no_token"))[:40],
            )
            if str(data.get("error")) in RETRYABLE_ERRORS:
                raise AppUnavailable("the app is temporarily unavailable")
            raise OAuthExchangeFailed("the app did not issue a token")
        return self._tokens(data)

    # --- refresh ---

    async def refresh(
        self, app: AppSpec, client: OAuthClient, meta: AuthServerMeta, refresh_token: str
    ) -> TokenSet:
        form = {
            "grant_type": "refresh_token",
            "refresh_token": refresh_token,
            "client_id": client.client_id,
        }
        if client.client_secret:
            form["client_secret"] = client.client_secret
        self._add_resource(app, form)
        response = await self._outbound.request(
            app, "POST", meta.token_endpoint, headers={"Accept": "application/json"}, data=form
        )
        data = json_dict(response)
        raise_unavailable_or_limited(response)
        error = str(data.get("error", "")) if "error" in data else ""
        if error == "invalid_client" or (response.status_code == 401 and not error):
            log.critical("oauth_client_rejected", app_id=app.app_id, client_id=client.client_id)
            raise ClientRejected("the app does not accept our OAuth client")
        if error in RETRYABLE_ERRORS:
            raise AppUnavailable("the app is temporarily unavailable")
        if error or response.status_code >= 400 or not _token(data):
            log.warning("oauth_refresh_rejected", app_id=app.app_id, error=error[:40] or "no_token")
            raise RefreshRejected("the app refused the refresh token")
        return self._tokens(data)

    # --- revoke ---

    async def revoke(
        self, app: AppSpec, client: OAuthClient, meta: AuthServerMeta, token: TokenSet
    ) -> None:
        if app.revoke_kind in (None, "none"):
            return  # nothing to call: the user removes the app in its own settings
        revoker = self._revokers.get(app.revoke_kind)
        if revoker is None:
            raise AppMisconfigured(f"unknown revoke kind {app.revoke_kind!r}")
        await revoker.revoke(app, client, meta, token)

    # --- helpers ---

    def _add_resource(self, app: AppSpec, form: dict[str, str]) -> None:
        if app.send_resource and app.mcp_url:
            form["resource"] = app.mcp_url

    def _tokens(self, data: dict[str, Any]) -> TokenSet:
        expires_in = data.get("expires_in")
        expires_at = (
            self._clock.now() + timedelta(seconds=int(expires_in))
            if isinstance(expires_in, int | float) and expires_in > 0
            else None
        )
        refresh = data.get("refresh_token")
        scope = data.get("scope")
        identity = {
            k: str(data[k])
            for k in IDENTITY_FIELDS
            if isinstance(data.get(k), str | int) and data[k] != ""
        }
        return TokenSet(
            access_token=data["access_token"],
            refresh_token=refresh if isinstance(refresh, str) and refresh else None,
            expires_at=expires_at,
            scope=scope if isinstance(scope, str) else None,
            identity=identity,
        )


def _token(data: dict[str, Any]) -> bool:
    return isinstance(data.get("access_token"), str) and bool(data["access_token"])
