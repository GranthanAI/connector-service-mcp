"""OutboundHttp: the host check happens before any connection, redirects are never followed, logs carry no bodies."""

import json
from collections.abc import AsyncIterator
from dataclasses import replace

import pytest
import structlog
from starlette.applications import Starlette
from starlette.responses import JSONResponse, RedirectResponse
from starlette.routing import Route

from connector.adapters.http.outbound import OutboundHttp
from connector.domain.catalog import Catalog
from connector.domain.errors import AppMisconfigured, AppUnavailable, CallTimeout
from tests.fakes.fake_oauth_server import FakeOAuthServer
from tests.support.containers import ROOT

GITHUB = Catalog  # noqa: N816 (placeholder to keep the import used)


def github_app(hosts: set[str]):  # type: ignore[no-untyped-def]
    from connector.adapters.catalog.yaml_loader import load_catalog

    app = load_catalog(ROOT / "config" / "catalog.yaml").app("github")
    return replace(app, allowed_hosts=frozenset(hosts))


@pytest.fixture
async def server() -> AsyncIterator[FakeOAuthServer]:
    s = FakeOAuthServer()
    await s.start()
    yield s
    await s.stop()


@pytest.mark.parametrize(
    "url",
    [
        "http://api.github.com/user",  # not https
        "https://evil.example.com/user",  # not an allowed host
        "https://github.com.evil.io/user",  # look-alike
        "https://api.github.com@evil.io/user",  # userinfo
        "https://127.0.0.1/user",  # IP literal
        "https://169.254.169.254/latest/meta-data",  # cloud metadata
        "https://api.github.com:8443/user",  # other port
        "file:///etc/passwd",
    ],
)
async def test_a_url_that_fails_the_host_check_is_refused_before_any_connection(url: str) -> None:
    out = OutboundHttp()
    with pytest.raises(AppMisconfigured):
        await out.request(github_app({"github.com", "api.github.com"}), "GET", url)
    assert out._clients == {}  # no client, so no socket was ever opened
    await out.close()


async def test_http_to_loopback_is_only_for_tests_and_only_for_listed_hosts(
    server: FakeOAuthServer,
) -> None:
    url = f"{server.base_url}/user"
    app = github_app({"127.0.0.1"})
    prod = OutboundHttp()  # the default: no loopback http
    with pytest.raises(AppMisconfigured):
        await prod.request(app, "GET", url)
    testing = OutboundHttp(allow_loopback_http=True)
    assert (await testing.request(app, "GET", url)).status_code == 401  # reached the fake: no token
    with pytest.raises(AppMisconfigured):  # the host must be in the app's allowed_hosts too
        await testing.request(github_app({"github.com"}), "GET", url)
    with pytest.raises(AppMisconfigured):  # and only 127.0.0.1, not another host over http
        await testing.request(github_app({"example.com"}), "GET", "http://example.com/x")
    await prod.close()
    await testing.close()


async def test_redirects_are_not_followed() -> None:
    async def hop(request):  # type: ignore[no-untyped-def]
        return RedirectResponse("http://127.0.0.1:1/never", status_code=302)

    import socket

    import uvicorn

    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    import asyncio

    srv = uvicorn.Server(
        uvicorn.Config(Starlette(routes=[Route("/go", hop)]), log_level="warning", lifespan="off")
    )
    task = asyncio.create_task(srv.serve(sockets=[sock]))
    while not srv.started:
        await asyncio.sleep(0.01)
    out = OutboundHttp(allow_loopback_http=True)
    try:
        with pytest.raises(AppUnavailable, match="redirect"):
            await out.request(github_app({"127.0.0.1"}), "GET", f"http://127.0.0.1:{port}/go")
    finally:
        await out.close()
        srv.should_exit = True
        await task


async def test_a_slow_app_times_out_and_a_dead_one_is_unavailable() -> None:
    out = OutboundHttp(timeout_s=0.3, allow_loopback_http=True)
    app = github_app({"127.0.0.1"})
    import asyncio
    import socket

    import uvicorn

    async def slow(request):  # type: ignore[no-untyped-def]
        await asyncio.sleep(2)
        return JSONResponse({})

    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    srv = uvicorn.Server(
        uvicorn.Config(
            Starlette(routes=[Route("/slow", slow)]), log_level="warning", lifespan="off"
        )
    )
    task = asyncio.create_task(srv.serve(sockets=[sock]))
    while not srv.started:
        await asyncio.sleep(0.01)
    try:
        with pytest.raises(CallTimeout):
            await out.request(app, "GET", f"http://127.0.0.1:{port}/slow")
    finally:
        srv.should_exit = True
        srv.force_exit = True
        await task
    with pytest.raises(
        (AppUnavailable, CallTimeout)
    ):  # nothing listens on port 1 (Windows may time out the connect)
        await out.request(app, "GET", "http://127.0.0.1:1/x")
    await out.close()


async def test_logs_have_method_host_path_status_and_never_bodies_headers_or_queries(
    server: FakeOAuthServer,
) -> None:
    out = OutboundHttp(allow_loopback_http=True)
    app = github_app({"127.0.0.1"})
    with structlog.testing.capture_logs() as logs:
        await out.request(
            app,
            "POST",
            f"{server.base_url}/login/oauth/access_token?code=SECRETCODE",
            headers={"Authorization": "Bearer SECRETTOKEN"},
            data={"client_secret": "SECRETVALUE", "code": "SECRETCODE"},
        )
    await out.close()
    (line,) = [e for e in logs if e["event"] == "outbound_request"]
    assert (
        line["method"] == "POST"
        and line["host"] == "127.0.0.1"
        and line["path"] == "/login/oauth/access_token"
    )
    assert (
        line["status"] == 200
        and isinstance(line["duration_ms"], int)
        and line["app_id"] == "github"
    )
    text = json.dumps(logs, default=str)
    for secret in ("SECRETCODE", "SECRETTOKEN", "SECRETVALUE", "client_secret", "?code"):
        assert secret not in text


async def test_requests_carry_the_user_agent_and_one_client_is_reused_per_app(
    server: FakeOAuthServer,
) -> None:
    out = OutboundHttp(allow_loopback_http=True)
    app = github_app({"127.0.0.1"})
    await out.request(app, "GET", f"{server.base_url}/user")
    await out.request(app, "GET", f"{server.base_url}/user")
    assert list(out._clients) == ["github"]
    assert out._clients["github"].headers["user-agent"].startswith("GranthanAI-Connector/")
    assert out._clients["github"].follow_redirects is False
    await out.close()
    assert out._clients == {}
