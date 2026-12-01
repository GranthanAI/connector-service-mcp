"""OAuthClientResolver: the OAuth client for an app.

Static apps (GitHub) use `{APP}_CLIENT_ID` / `{APP}_CLIENT_SECRET` from settings. An app with no client configured
is reported `enabled: false` and connecting is refused with AppNotSupported. Dynamic client registration (Notion)
arrives in Phase 5; until then a discovery app counts as configured only when manual credentials are set.
"""

from connector.app.records import OAuthClient
from connector.domain.catalog import AppSpec
from connector.domain.errors import AppNotSupported
from connector.settings import Settings


class StaticClientResolver:
    def __init__(self, settings: Settings) -> None:
        self._settings = settings

    def _credentials(self, app: AppSpec) -> tuple[str, str]:
        prefix = app.app_id.upper()
        client_id = str(getattr(self._settings, f"{prefix}_CLIENT_ID", "") or "").strip()
        secret = str(getattr(self._settings, f"{prefix}_CLIENT_SECRET", "") or "").strip()
        return client_id, secret

    def is_configured(self, app: AppSpec) -> bool:
        client_id, secret = self._credentials(app)
        return bool(client_id and secret)

    async def client_for(self, app: AppSpec) -> OAuthClient:
        client_id, secret = self._credentials(app)
        if not (client_id and secret):
            raise AppNotSupported("this app is not configured")
        return OAuthClient(app.app_id, client_id, secret, "static")
