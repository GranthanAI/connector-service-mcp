"""OutboundHttp (LLD 6.3): the one way this service talks to a third-party app over HTTP.

- One httpx client per app per process (closed with the container).
- The URL must pass `host_allowed(url, app.allowed_hosts)` BEFORE any connection is made (SSRF guard): https only,
  an allowed host or a subdomain, no IP literals, no userinfo, default port. A failure is AppMisconfigured.
- Redirects are never followed; a 3xx answer is an error.
- Timeouts, a User-Agent, and one log line per request: method, host, path without the query, status, milliseconds.
  Never headers, query strings, request or response bodies.

`allow_loopback_http` exists only so tests can talk to a fake server on http://127.0.0.1:<port>. It is a constructor
argument, not a setting, and only ever permits the host 127.0.0.1 when the app lists it in allowed_hosts.
"""

import time
from collections.abc import Mapping
from typing import Any
from urllib.parse import urlsplit

import httpx
import structlog

from connector.connectors.domain import AppSpec
from connector.oauth.domain.oauth import host_allowed
from connector.platform.errors import AppMisconfigured, AppUnavailable, CallTimeout

log = structlog.get_logger("connector.outbound")
USER_AGENT = "GranthanAI-Connector/0.1"


class OutboundHttp:
    def __init__(self, timeout_s: float = 10.0, *, allow_loopback_http: bool = False) -> None:
        self._timeout = timeout_s
        self._loopback = allow_loopback_http
        self._clients: dict[str, httpx.AsyncClient] = {}

    def permitted(self, app: AppSpec, url: str) -> bool:
        if host_allowed(url, app.allowed_hosts):
            return True
        if self._loopback:
            parts = urlsplit(url)
            return (
                parts.scheme == "http"
                and parts.hostname == "127.0.0.1"
                and parts.username is None
                and "127.0.0.1" in app.allowed_hosts
            )
        return False

    def check(self, app: AppSpec, url: str) -> None:
        if not self.permitted(app, url):
            log.warning("outbound_blocked", app_id=app.app_id, host=urlsplit(url).hostname)
            raise AppMisconfigured("a configured URL is outside the app's allowed hosts")

    def _client(self, app: AppSpec) -> httpx.AsyncClient:
        client = self._clients.get(app.app_id)
        if client is None:
            client = httpx.AsyncClient(
                follow_redirects=False,
                timeout=httpx.Timeout(self._timeout, connect=min(5.0, self._timeout)),
                headers={"User-Agent": USER_AGENT},
            )
            self._clients[app.app_id] = client
        return client

    async def request(
        self,
        app: AppSpec,
        method: str,
        url: str,
        *,
        headers: Mapping[str, str] | None = None,
        data: Mapping[str, str] | None = None,
        json: Any = None,
        auth: httpx.Auth | None = None,
    ) -> httpx.Response:
        """One request. Raises AppMisconfigured (blocked URL), CallTimeout, or AppUnavailable (network error or a
        redirect). Non-2xx answers are returned for the caller to interpret."""
        self.check(app, url)
        started = time.monotonic()
        parts = urlsplit(url)
        status: int | str = "error"
        try:
            response = await self._client(app).request(
                method, url, headers=headers, data=data, json=json, auth=auth
            )
            status = response.status_code
        except httpx.TimeoutException:
            raise CallTimeout("the app did not answer in time") from None
        except httpx.HTTPError:
            raise AppUnavailable("could not reach the app") from None
        finally:
            log.info(
                "outbound_request",
                app_id=app.app_id,
                method=method,
                host=parts.hostname,
                path=parts.path,
                status=status,
                duration_ms=int((time.monotonic() - started) * 1000),
            )
        if 300 <= response.status_code < 400:
            raise AppUnavailable("the app answered with a redirect")
        return response

    async def close(self) -> None:
        for client in self._clients.values():
            await client.aclose()
        self._clients.clear()
