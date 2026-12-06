"""AccountInfo: the label shown for a connection.

The way it is looked up is the connector's `account.from` (connector/connectors/account_sources.py); this router
only picks the source by that name.
"""

from collections.abc import Mapping

from connector.connectors.domain import AppSpec
from connector.oauth.domain.tokens import TokenSet
from connector.platform.errors import AppMisconfigured
from connector.platform.ports import AccountInfo
from connector.platform.records import AccountLabel


class AccountInfoRouter:
    def __init__(self, sources: Mapping[str, AccountInfo]) -> None:
        self._sources = sources

    async def label(self, app: AppSpec, token: TokenSet) -> AccountLabel:
        source = self._sources.get(app.account.source)
        if source is None:
            raise AppMisconfigured(f"unknown account source {app.account.source!r}")
        return await source.label(app, token)
