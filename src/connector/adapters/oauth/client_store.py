"""OAuthClientResolver for the sign-in kinds whose client is in the environment (`oauth_static`).

The two env var names come from connector.yaml (`auth.client_id_env`, `auth.client_secret_env`). A connector with no
client configured is reported `enabled: false` and connecting is refused with AppNotSupported.
"""

from connector.connectors.domain import AppSpec
from connector.platform.errors import AppNotSupported
from connector.platform.records import OAuthClient
from connector.platform.settings import Settings


class EnvClientResolver:
    def __init__(self, settings: Settings) -> None:
        self._settings = settings

    def is_configured(self, app: AppSpec) -> bool:
        client_id, secret = self._settings.client_credentials(app)
        return bool(client_id and secret)

    async def client_for(self, app: AppSpec) -> OAuthClient:
        client_id, secret = self._settings.client_credentials(app)
        if not (client_id and secret):
            raise AppNotSupported("this app is not configured")
        return OAuthClient(app.app_id, client_id, secret, "static")
