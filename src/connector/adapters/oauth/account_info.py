"""AccountInfo: the label shown for a connection ("octocat"). GitHub: GET {api}/user -> login, id.

A failure here never fails the connect: the connection works without a label, so the label is simply empty.
"""

import structlog

from connector.adapters.http.outbound import OutboundHttp
from connector.adapters.oauth.token_client import GITHUB_HEADERS
from connector.app.records import AccountLabel
from connector.domain.catalog import AppSpec
from connector.domain.errors import ConnectorError
from connector.domain.tokens import TokenSet

log = structlog.get_logger("connector.oauth")


class GitHubAccountInfo:
    def __init__(self, outbound: OutboundHttp) -> None:
        self._outbound = outbound

    async def label(self, app: AppSpec, token: TokenSet) -> AccountLabel:
        if not app.api_base_url:
            return AccountLabel(None, None)
        try:
            response = await self._outbound.request(
                app,
                "GET",
                f"{app.api_base_url.rstrip('/')}/user",
                headers={**GITHUB_HEADERS, "Authorization": f"Bearer {token.access_token}"},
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
        login = data.get("login") if isinstance(data, dict) else None
        ref = data.get("id") if isinstance(data, dict) else None
        return AccountLabel(
            login if isinstance(login, str) else None, str(ref) if ref is not None else None
        )
