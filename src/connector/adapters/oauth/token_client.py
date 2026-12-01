"""TokenEndpoint: code exchange, refresh and revoke for the apps in the catalogue.

GitHub (oauth_static; https://docs.github.com/en/apps/oauth-apps):
- the token endpoint is form-encoded, answered with `Accept: application/json`; a failure can come back as HTTP 200
  with {"error": ...}, so any "error" key is a failed exchange;
- OAuth-app tokens normally have no expires_in and no refresh token: expires_at stays None;
- revoke is DELETE {api}/applications/{client_id}/grant with HTTP basic auth and the token in the JSON body. 204 is
  done; 404 or 422 mean it is already gone, which is also done.

Notion (oauth_discovery, a public client with PKCE; developers.notion.com/guides/mcp/build-mcp-client):
- authorization_code and refresh_token grants (form POST) with `resource=<mcp url>` (RFC 8707) unless the catalogue
  says `send_resource: false`; no client secret unless registration returned one;
- every refresh rotates the refresh token (the caller stores the new one inside its refresh lock);
- the first token response carries workspace_id / workspace_name, returned as `TokenSet.identity`;
- errors: `invalid_grant` is final (RefreshRejected), `invalid_client` means our registration is unusable
  (ClientRejected), `temporarily_unavailable`, 5xx and timeouts are retryable (AppUnavailable), 429 is AppRateLimited.

Errors never carry the code, the verifier, a token or the app's error description.
"""

from datetime import timedelta
from typing import Any

import httpx
import structlog

from connector.adapters.http.outbound import OutboundHttp
from connector.app.ports import Clock
from connector.app.records import AuthServerMeta, OAuthClient
from connector.domain.catalog import AppSpec, AuthKind
from connector.domain.errors import (
    AppMisconfigured,
    AppRateLimited,
    AppUnavailable,
    ClientRejected,
    OAuthExchangeFailed,
    RefreshRejected,
)
from connector.domain.tokens import TokenSet

log = structlog.get_logger("connector.oauth")
GITHUB_HEADERS = {"Accept": "application/vnd.github+json", "X-GitHub-Api-Version": "2022-11-28"}
IDENTITY_FIELDS = ("workspace_id", "workspace_name", "bot_id", "owner")
RETRYABLE_ERRORS = {"temporarily_unavailable", "server_error"}


class TokenClient:
    def __init__(self, outbound: OutboundHttp, clock: Clock, callback_url: str) -> None:
        self._outbound = outbound
        self._clock = clock
        self._callback = callback_url

    # --- exchange ---

    async def exchange(
        self, app: AppSpec, client: OAuthClient, meta: AuthServerMeta, code: str, verifier: str
    ) -> TokenSet:
        discovery = app.auth is AuthKind.OAUTH_DISCOVERY
        form = {
            "client_id": client.client_id,
            "code": code,
            "redirect_uri": self._callback,
            "code_verifier": verifier,
        }
        if discovery:
            form["grant_type"] = "authorization_code"
        if client.client_secret or not discovery:
            form["client_secret"] = client.client_secret or ""
        self._add_resource(app, form)
        response = await self._outbound.request(
            app, "POST", meta.token_endpoint, headers={"Accept": "application/json"}, data=form
        )
        data = _json(response)
        _raise_unavailable_or_limited(response)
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
        data = _json(response)
        _raise_unavailable_or_limited(response)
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
        if app.revoke_kind == "github_grant":
            await self._revoke_github(app, client, token)
        elif app.revoke_kind == "rfc7009":
            await self._revoke_rfc7009(app, client, meta, token)
        elif app.revoke_kind in (None, "none"):
            return  # nothing to call: the user removes the app in its own settings
        else:
            raise AppMisconfigured(f"unknown revoke kind {app.revoke_kind!r}")

    async def _revoke_github(self, app: AppSpec, client: OAuthClient, token: TokenSet) -> None:
        if not app.api_base_url:
            raise AppMisconfigured("the catalogue has no api_base_url for this app")
        url = f"{app.api_base_url.rstrip('/')}/applications/{client.client_id}/grant"
        response = await self._outbound.request(
            app,
            "DELETE",
            url,
            headers=GITHUB_HEADERS,
            json={"access_token": token.access_token},
            auth=httpx.BasicAuth(client.client_id, client.client_secret or ""),
        )
        if response.status_code in (204, 404, 422):  # revoked, or already gone
            return
        _raise_unavailable_or_limited(response)
        raise AppUnavailable("the app refused the revoke")

    async def _revoke_rfc7009(
        self, app: AppSpec, client: OAuthClient, meta: AuthServerMeta, token: TokenSet
    ) -> None:
        if not meta.revocation_endpoint:
            return  # the app publishes no revocation endpoint
        subject, hint = (
            (token.refresh_token, "refresh_token")
            if token.refresh_token
            else (token.access_token, "access_token")
        )
        form = {"token": subject, "token_type_hint": hint, "client_id": client.client_id}
        if client.client_secret:
            form["client_secret"] = client.client_secret
        response = await self._outbound.request(app, "POST", meta.revocation_endpoint, data=form)
        if response.status_code == 200:
            return
        _raise_unavailable_or_limited(response)
        raise AppUnavailable("the app refused the revoke")

    # --- helpers ---

    def _add_resource(self, app: AppSpec, form: dict[str, str]) -> None:
        if app.auth is AuthKind.OAUTH_DISCOVERY and app.send_resource and app.mcp_url:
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


StaticTokenClient = TokenClient  # the name Phase 4 used


def _token(data: dict[str, Any]) -> bool:
    return isinstance(data.get("access_token"), str) and bool(data["access_token"])


def _json(response: httpx.Response) -> dict[str, Any]:
    try:
        data = response.json()
    except ValueError:
        return {}
    return data if isinstance(data, dict) else {}


def _raise_unavailable_or_limited(response: httpx.Response) -> None:
    if response.status_code == 429:
        retry = response.headers.get("retry-after")
        raise AppRateLimited(
            "the app is rate limiting us",
            retry_after=int(retry) if retry and retry.isdigit() else None,
        )
    if response.status_code >= 500:
        raise AppUnavailable("the app had an error")
