"""TokenEndpoint: code exchange and revoke for static OAuth apps (GitHub). RFC 7009 revoke and refresh: Phase 5.

GitHub specifics (https://docs.github.com/en/apps/oauth-apps):
- the token endpoint is form-encoded and answered with `Accept: application/json`; a failure can come back as
  HTTP 200 with {"error": ...}, so any "error" key is a failed exchange;
- OAuth-app tokens normally have no expires_in and no refresh token: expires_at stays None;
- revoke is DELETE {api}/applications/{client_id}/grant with HTTP basic auth (client id and secret) and the token in
  the JSON body. 204 is done; 404 or 422 mean it is already gone, which is also done.
Errors never carry the code, the verifier, a token or the app's error description.
"""

from datetime import timedelta
from typing import Any

import httpx
import structlog

from connector.adapters.http.outbound import OutboundHttp
from connector.app.ports import Clock
from connector.app.records import AuthServerMeta, OAuthClient
from connector.domain.catalog import AppSpec
from connector.domain.errors import (
    AppMisconfigured,
    AppRateLimited,
    AppUnavailable,
    OAuthExchangeFailed,
)
from connector.domain.tokens import TokenSet

log = structlog.get_logger("connector.oauth")
GITHUB_HEADERS = {"Accept": "application/vnd.github+json", "X-GitHub-Api-Version": "2022-11-28"}


class StaticTokenClient:
    def __init__(self, outbound: OutboundHttp, clock: Clock, callback_url: str) -> None:
        self._outbound = outbound
        self._clock = clock
        self._callback = callback_url

    async def exchange(
        self, app: AppSpec, client: OAuthClient, meta: AuthServerMeta, code: str, verifier: str
    ) -> TokenSet:
        form = {
            "client_id": client.client_id,
            "client_secret": client.client_secret or "",
            "code": code,
            "redirect_uri": self._callback,
            "code_verifier": verifier,
        }
        response = await self._outbound.request(
            app, "POST", meta.token_endpoint, headers={"Accept": "application/json"}, data=form
        )
        data = _json(response)
        _raise_for_status(response)
        if (
            "error" in data
            or not isinstance(data.get("access_token"), str)
            or not data["access_token"]
        ):
            log.warning(
                "oauth_exchange_failed",
                app_id=app.app_id,
                error=str(data.get("error", "no_token"))[:40],
            )
            raise OAuthExchangeFailed("the app did not issue a token")
        expires_in = data.get("expires_in")
        expires_at = (
            self._clock.now() + timedelta(seconds=int(expires_in))
            if isinstance(expires_in, int | float) and expires_in > 0
            else None
        )
        refresh = data.get("refresh_token")
        return TokenSet(
            access_token=data["access_token"],
            refresh_token=refresh if isinstance(refresh, str) and refresh else None,
            expires_at=expires_at,
            scope=data.get("scope") if isinstance(data.get("scope"), str) else None,
        )

    async def refresh(
        self, app: AppSpec, client: OAuthClient, meta: AuthServerMeta, refresh_token: str
    ) -> TokenSet:
        raise NotImplementedError("token refresh arrives in Phase 5")

    async def revoke(
        self, app: AppSpec, client: OAuthClient, meta: AuthServerMeta, token: TokenSet
    ) -> None:
        if app.revoke_kind != "github_grant":
            raise NotImplementedError(f"revoke kind {app.revoke_kind!r} arrives in Phase 5")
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
        _raise_for_status(response)
        raise AppUnavailable("the app refused the revoke")


def _json(response: httpx.Response) -> dict[str, Any]:
    try:
        data = response.json()
    except ValueError:
        return {}
    return data if isinstance(data, dict) else {}


def _raise_for_status(response: httpx.Response) -> None:
    if response.status_code == 429:
        retry = response.headers.get("retry-after")
        raise AppRateLimited(
            "the app is rate limiting us",
            retry_after=int(retry) if retry and retry.isdigit() else None,
        )
    if response.status_code >= 500:
        raise AppUnavailable("the app had an error")
    if response.status_code >= 400:
        raise OAuthExchangeFailed("the app refused the request")
