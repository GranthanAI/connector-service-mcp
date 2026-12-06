"""Sign-in kinds: `auth.kind` in connector.yaml. A new kind of sign-in is one class here plus one line in DICT below.

oauth_static     the app publishes no metadata: authorize_url and token_url come from connector.yaml, the OAuth client
                 from the two env vars the yaml names. A connector without both is shown as not configured.
oauth_discovery  the app is an MCP server with OAuth metadata (RFC 9728 and RFC 8414), found in this order (LLD 6.4):
                 1. call the MCP URL without a token; a 401 whose WWW-Authenticate names `resource_metadata` gives the URL;
                 2. else the path-inserted well-known URL: https://host/.well-known/oauth-protected-resource/<mcp path>;
                 3. else the same document at the host root: https://host/.well-known/oauth-protected-resource.
                 The first `authorization_servers` entry is the issuer; its metadata is read from
                 <issuer origin>/.well-known/oauth-authorization-server, falling back to /.well-known/openid-configuration.
                 The client is registered dynamically (RFC 7591) once and stored; manual env credentials are the fallback.
Every URL (including the ones a server hands back) must pass the allowed-hosts check BEFORE a request is made to it,
so a hostile metadata document can never make us call a host outside the connector's `mcp.allowed_hosts`.
"""

from typing import TYPE_CHECKING, Any
from urllib.parse import urlsplit

import structlog

from connector.connectors.domain import AppSpec
from connector.oauth.domain.oauth import parse_www_authenticate
from connector.platform.errors import AppMisconfigured, AppUnavailable, CallTimeout
from connector.platform.records import AuthServerMeta

if TYPE_CHECKING:
    from connector.platform.http.outbound import OutboundHttp

log = structlog.get_logger("connector.discovery")
WELL_KNOWN_RESOURCE = "/.well-known/oauth-protected-resource"
WELL_KNOWN_AS = ("/.well-known/oauth-authorization-server", "/.well-known/openid-configuration")


class StaticOAuth:
    name = "oauth_static"
    client_from_env = True  # the client is the two env vars; both are needed
    public_client = False  # the exchange always sends a client secret and no grant_type
    default_send_resource = False
    cacheable = False  # nothing is fetched, so nothing to cache
    required_fields = ("authorize_url", "token_url", "scopes")

    def __init__(self, outbound: "OutboundHttp") -> None:
        self._outbound = outbound

    async def discover(self, app: AppSpec) -> AuthServerMeta:
        if not app.authorize_url or not app.token_url:
            raise AppMisconfigured("the connector has no authorize or token URL")
        self._outbound.check(app, app.authorize_url)
        self._outbound.check(app, app.token_url)
        return AuthServerMeta(
            issuer=app.authorize_url,
            authorization_endpoint=app.authorize_url,
            token_endpoint=app.token_url,
        )

    def authorize_params(self, app: AppSpec, meta: AuthServerMeta) -> dict[str, str]:
        return {"scope": " ".join(app.scopes)} if app.scopes else {}


class DiscoveryOAuth:
    name = "oauth_discovery"
    client_from_env = (
        False  # registered once (or a manual client from the env), stored in oauth_clients
    )
    public_client = (
        True  # standard exchange with grant_type; a secret only if registration returned one
    )
    default_send_resource = True
    cacheable = True
    required_fields: tuple[str, ...] = ()

    def __init__(self, outbound: "OutboundHttp") -> None:
        self._outbound = outbound

    def authorize_params(self, app: AppSpec, meta: AuthServerMeta) -> dict[str, str]:
        params: dict[str, str] = {}
        if meta.scopes_supported:  # a scope only when the server lists some
            params["scope"] = " ".join(meta.scopes_supported)
        if app.send_resource and app.mcp_url:
            params["resource"] = app.mcp_url
        return params

    async def _json(self, app: AppSpec, url: str) -> dict[str, Any] | None:
        self._outbound.check(app, url)
        try:
            response = await self._outbound.request(
                app, "GET", url, headers={"Accept": "application/json"}
            )
        except (AppUnavailable, CallTimeout):
            return None
        if response.status_code != 200:
            return None
        try:
            data = response.json()
        except ValueError:
            return None
        return data if isinstance(data, dict) else None

    async def discover(self, app: AppSpec) -> AuthServerMeta:
        if not app.mcp_url:
            raise AppMisconfigured("the connector has no MCP URL")
        candidates: list[str] = []
        try:  # 1. a 401 names the metadata document
            probe = await self._outbound.request(
                app, "GET", app.mcp_url, headers={"Accept": "application/json, text/event-stream"}
            )
            if probe.status_code == 401:
                named = parse_www_authenticate(probe.headers.get("www-authenticate", "")).get(
                    "resource_metadata"
                )
                if named:
                    candidates.append(named)
        except (AppUnavailable, CallTimeout):
            log.info("discovery_probe_failed", app_id=app.app_id)
        parts = urlsplit(app.mcp_url)
        origin, path = f"{parts.scheme}://{parts.netloc}", parts.path.rstrip("/")
        if path:  # 2. path-inserted
            candidates.append(f"{origin}{WELL_KNOWN_RESOURCE}{path}")
        candidates.append(f"{origin}{WELL_KNOWN_RESOURCE}")  # 3. host root
        resource: dict[str, Any] | None = None
        for url in dict.fromkeys(candidates):
            resource = await self._json(app, url)
            if (
                resource
                and isinstance(resource.get("authorization_servers"), list)
                and resource["authorization_servers"]
            ):
                break
            resource = None
        if resource is None:
            raise AppMisconfigured("no OAuth protected-resource metadata found for this app")
        issuer = str(resource["authorization_servers"][0])
        self._outbound.check(app, issuer)
        iss = urlsplit(issuer)
        iss_origin = f"{iss.scheme}://{iss.netloc}"
        meta: dict[str, Any] | None = None
        for suffix in WELL_KNOWN_AS:
            meta = await self._json(app, f"{iss_origin}{suffix}")
            if meta:
                break
        if meta is None:
            raise AppMisconfigured("no OAuth authorization-server metadata found for this app")
        return self._parse(app, issuer, meta)

    def _parse(self, app: AppSpec, issuer: str, meta: dict[str, Any]) -> AuthServerMeta:
        authorize, token = meta.get("authorization_endpoint"), meta.get("token_endpoint")
        if not isinstance(authorize, str) or not isinstance(token, str):
            raise AppMisconfigured(
                "the authorization server did not publish authorize and token endpoints"
            )
        methods = meta.get("code_challenge_methods_supported")
        if methods is not None and "S256" not in methods:
            raise AppMisconfigured("the authorization server does not support PKCE S256")
        optional: dict[str, str | None] = {}
        for name in ("registration_endpoint", "revocation_endpoint"):
            value = meta.get(name)
            optional[name] = value if isinstance(value, str) and value else None
        for url in (authorize, token, *[u for u in optional.values() if u]):
            self._outbound.check(app, url)
        scopes = meta.get("scopes_supported")
        return AuthServerMeta(
            issuer=str(meta.get("issuer") or issuer),
            authorization_endpoint=authorize,
            token_endpoint=token,
            registration_endpoint=optional["registration_endpoint"],
            revocation_endpoint=optional["revocation_endpoint"],
            scopes_supported=tuple(str(s) for s in scopes) if isinstance(scopes, list) else (),
        )


DICT: dict[str, Any] = {StaticOAuth.name: StaticOAuth, DiscoveryOAuth.name: DiscoveryOAuth}
