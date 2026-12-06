"""Where the label shown for a connection comes from: `account.from` in connector.yaml. A new source is one class
here plus one line in DICT.

http_get        GET `account.url` with `Authorization: Bearer <access token>` (plus `account.headers`); the answer is
                JSON and `account.label` / `account.ref` name its fields (a dotted path such as `owner.login` works).
token_response  no extra call: `account.label` / `account.ref` name fields of the token response (the identity the
                token endpoint returned); with no value the label is "<app name> workspace".

A failure never fails the connect: the connection works without a label, so the label is simply empty.
"""

from typing import TYPE_CHECKING, Any

import structlog

from connector.connectors.domain import AppSpec
from connector.oauth.domain.tokens import TokenSet
from connector.platform.errors import ConnectorError
from connector.platform.records import AccountLabel

if TYPE_CHECKING:
    from connector.platform.http.outbound import OutboundHttp

log = structlog.get_logger("connector.oauth")


def _dig(data: Any, path: str) -> Any:
    for part in path.split("."):
        if not isinstance(data, dict):
            return None
        data = data.get(part)
    return data


class HttpGetAccount:
    requires_url = True

    def __init__(self, outbound: "OutboundHttp") -> None:
        self._outbound = outbound

    async def label(self, app: AppSpec, token: TokenSet) -> AccountLabel:
        if not app.account.url:
            return AccountLabel(None, None)
        try:
            response = await self._outbound.request(
                app,
                "GET",
                app.account.url,
                headers={**app.account.headers, "Authorization": f"Bearer {token.access_token}"},
            )
            if response.status_code != 200:
                log.warning(
                    "account_label_unavailable", app_id=app.app_id, status=response.status_code
                )
                return AccountLabel(None, None)
            data = response.json()
        except (ConnectorError, ValueError) as exc:
            log.warning("account_label_unavailable", app_id=app.app_id, error=type(exc).__name__)
            return AccountLabel(None, None)
        label = _dig(data, app.account.label)
        ref = _dig(data, app.account.ref)
        return AccountLabel(
            label if isinstance(label, str) else None, str(ref) if ref is not None else None
        )


class TokenResponseAccount:
    requires_url = False

    def __init__(self, outbound: "OutboundHttp") -> None:
        pass

    async def label(self, app: AppSpec, token: TokenSet) -> AccountLabel:
        label = token.identity.get(app.account.label) or f"{app.name} workspace"
        return AccountLabel(label, token.identity.get(app.account.ref))


DICT: dict[str, Any] = {"http_get": HttpGetAccount, "token_response": TokenResponseAccount}
