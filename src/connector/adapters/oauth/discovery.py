"""OAuthDiscovery. For `oauth_static` apps it just returns the catalogue's URLs, after checking that they are
inside the app's allowed hosts (before any request is made). Discovery apps (Notion) arrive in Phase 5."""

from connector.adapters.http.outbound import OutboundHttp
from connector.app.records import AuthServerMeta
from connector.domain.catalog import AppSpec, AuthKind
from connector.domain.errors import AppMisconfigured


class CatalogDiscovery:
    def __init__(self, outbound: OutboundHttp) -> None:
        self._outbound = outbound

    async def discover(self, app: AppSpec) -> AuthServerMeta:
        if app.auth is not AuthKind.OAUTH_STATIC:
            raise NotImplementedError("discovery for oauth_discovery apps arrives in Phase 5")
        if not app.authorize_url or not app.token_url:
            raise AppMisconfigured("the catalogue has no authorize or token URL for this app")
        self._outbound.check(app, app.authorize_url)
        self._outbound.check(app, app.token_url)
        return AuthServerMeta(
            issuer=app.authorize_url,
            authorization_endpoint=app.authorize_url,
            token_endpoint=app.token_url,
        )
