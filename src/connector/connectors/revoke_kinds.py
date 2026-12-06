"""Ways to revoke a grant at the app: `revoke.kind` in connector.yaml. A new way is one class here plus one line in DICT.

none          the app documents no revocation endpoint; disconnecting only forgets the tokens here and the user
              removes the app in the app's own settings (the Settings page says so). Not a class: nothing is called.
github_grant  DELETE <revoke.url with {client_id}> with HTTP basic auth (client id and secret) and the token in the
              JSON body, plus `revoke.headers`. 204 is done; 404 or 422 mean it is already gone, which is done too.
rfc7009       POST the token to the revocation endpoint the app's metadata published (RFC 7009); no endpoint means done.
"""

from typing import TYPE_CHECKING, Any

import httpx

from connector.connectors.domain import AppSpec
from connector.oauth.adapters.responses import raise_unavailable_or_limited
from connector.oauth.domain.tokens import TokenSet
from connector.platform.errors import AppMisconfigured, AppUnavailable
from connector.platform.records import AuthServerMeta, OAuthClient

if TYPE_CHECKING:
    from connector.platform.http.outbound import OutboundHttp


class GrantDelete:
    requires_url = True

    def __init__(self, outbound: "OutboundHttp") -> None:
        self._outbound = outbound

    async def revoke(
        self, app: AppSpec, client: OAuthClient, meta: AuthServerMeta, token: TokenSet
    ) -> None:
        if not app.revoke_url:
            raise AppMisconfigured("the connector has no revoke.url")
        response = await self._outbound.request(
            app,
            "DELETE",
            app.revoke_url.replace("{client_id}", client.client_id),
            headers=dict(app.revoke_headers),
            json={"access_token": token.access_token},
            auth=httpx.BasicAuth(client.client_id, client.client_secret or ""),
        )
        if response.status_code in (204, 404, 422):  # revoked, or already gone
            return
        raise_unavailable_or_limited(response)
        raise AppUnavailable("the app refused the revoke")


class Rfc7009:
    requires_url = False

    def __init__(self, outbound: "OutboundHttp") -> None:
        self._outbound = outbound

    async def revoke(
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
        raise_unavailable_or_limited(response)
        raise AppUnavailable("the app refused the revoke")


# "none" is handled by TokenClient.revoke (nothing to call); it is listed in KNOWN for the loader.
DICT: dict[str, Any] = {"github_grant": GrantDelete, "rfc7009": Rfc7009}
KNOWN: tuple[str, ...] = ("none", *DICT)
