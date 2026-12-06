"""OAuthDiscovery: the authorization server's endpoints for an app.

What "discovery" means depends on the app's sign-in kind (`auth.kind` in connector.yaml): the kinds live in
connector/connectors/auth_kinds.py (static URLs from the yaml, or RFC 9728 / RFC 8414 metadata). This class picks the
kind, caches a fetched result for 1 h, and hands the kind's authorize-URL parameters to the connect use case.
"""

from collections.abc import Mapping

from connector.connectors.domain import AppSpec
from connector.platform.errors import AppMisconfigured
from connector.platform.ports import AuthStrategy, OAuthMetaCache
from connector.platform.records import AuthServerMeta


class OAuthMetadataDiscovery:
    def __init__(
        self, auth_kinds: Mapping[str, AuthStrategy], cache: OAuthMetaCache | None = None
    ) -> None:
        self._kinds = auth_kinds
        self._cache = cache

    def _kind(self, app: AppSpec) -> AuthStrategy:
        kind = self._kinds.get(app.auth)
        if kind is None:
            raise AppMisconfigured(f"unknown sign-in kind {app.auth!r}")
        return kind

    async def discover(self, app: AppSpec) -> AuthServerMeta:
        kind = self._kind(app)
        if not kind.cacheable or self._cache is None:
            return await kind.discover(app)
        if (cached := await self._cache.get(app.app_id)) is not None:
            return cached
        meta = await kind.discover(app)
        await self._cache.put(app.app_id, meta)
        return meta

    def authorize_params(self, app: AppSpec, meta: AuthServerMeta) -> dict[str, str]:
        return self._kind(app).authorize_params(app, meta)
