"""What api-gateway relies on: the exact paths it rewrites to exist, and each has the expected authentication.

The gateway turns /api/v1/connectors/<rest> into /connectors/v1/<rest> and adds X-Gateway-Secret and X-User-Id. Only the
OAuth callback is public. /internal/* is never routed by the gateway and must never accept the gateway secret alone.
"""

from collections.abc import AsyncIterator
from uuid import uuid4

import httpx
import pytest

from connector.api.app_factory import create_app
from tests.fakes.ports import FakeState
from tests.support.containers import GATEWAY_SECRET, LLM_TOKEN, fake_container

# Contracts section 2 of PHASES.md (method, path as the gateway rewrites it)
GATEWAY_ROUTES = {
    ("GET", "/connectors/v1/apps"),
    ("GET", "/connectors/v1/connections"),
    ("POST", "/connectors/v1/apps/{app_id}/connect"),
    ("POST", "/connectors/v1/connections/{connection_id}/reconnect"),
    ("DELETE", "/connectors/v1/connections/{connection_id}"),
    ("GET", "/connectors/v1/oauth/callback"),
    ("GET", "/connectors/v1/actions/{action_id}"),
    ("POST", "/connectors/v1/actions/{action_id}/approve"),
    ("POST", "/connectors/v1/actions/{action_id}/deny"),
}
PUBLIC = {("GET", "/connectors/v1/oauth/callback")}
USER = str(uuid4())
WITH_SECRET = {"X-Gateway-Secret": GATEWAY_SECRET, "X-User-Id": USER}


@pytest.fixture
async def env() -> AsyncIterator[tuple[httpx.AsyncClient, object]]:
    app = create_app(fake_container(FakeState()))
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        yield client, app


def routes_of(app: object) -> set[tuple[str, str]]:
    """The documented gateway routes from the OpenAPI document (the callback is hidden from it on purpose)."""
    paths = app.openapi()["paths"]  # type: ignore[attr-defined]
    return {
        (method.upper(), path)
        for path, item in paths.items()
        if path.startswith("/connectors/v1")
        for method in item
    }


async def test_the_paths_the_gateway_rewrites_to_exist(
    env: tuple[httpx.AsyncClient, object],
) -> None:
    _, app = env
    assert (
        routes_of(app) == GATEWAY_ROUTES - PUBLIC
    )  # nothing missing, nothing the gateway does not know about
    client, _ = env  # the callback is not in OpenAPI by design: prove it exists by asking for it
    assert (await client.get("/connectors/v1/oauth/callback")).status_code == 302


def concrete(path: str) -> str:
    return (
        path.replace("{app_id}", "github")
        .replace("{connection_id}", str(uuid4()))
        .replace("{action_id}", str(uuid4()))
    )


async def test_every_gateway_route_but_the_callback_refuses_a_missing_or_wrong_secret(
    env: tuple[httpx.AsyncClient, object],
) -> None:
    client, _ = env
    for method, path in sorted(GATEWAY_ROUTES - PUBLIC):
        url = concrete(path)
        none = await client.request(method, url, headers={"X-User-Id": USER})
        wrong = await client.request(
            method, url, headers={"X-Gateway-Secret": "wrong", "X-User-Id": USER}
        )
        assert none.status_code == 401 and wrong.status_code == 401, (method, path)
        # the secret without a user id is a gateway bug: refused too
        assert (
            await client.request(method, url, headers={"X-Gateway-Secret": GATEWAY_SECRET})
        ).status_code in (
            400,
            401,
        ), (method, path)


async def test_the_secret_opens_the_gateway_routes(env: tuple[httpx.AsyncClient, object]) -> None:
    client, _ = env
    assert (await client.get("/connectors/v1/apps", headers=WITH_SECRET)).status_code == 200
    assert (await client.get("/connectors/v1/connections", headers=WITH_SECRET)).status_code == 200


async def test_the_callback_is_public_and_always_redirects_to_the_frontend(
    env: tuple[httpx.AsyncClient, object],
) -> None:
    client, _ = env
    r = await client.get("/connectors/v1/oauth/callback", params={"state": "unknown", "code": "x"})
    assert r.status_code == 302 and "error=" in r.headers["location"]
    assert "unknown" not in r.headers["location"] and "code=x" not in r.headers["location"]


async def test_internal_routes_never_accept_the_gateway_secret_alone(
    env: tuple[httpx.AsyncClient, object],
) -> None:
    client, _ = env
    for method, path in (
        ("GET", "/internal/ping"),
        ("POST", "/internal/v1/tools/list"),
        ("POST", "/internal/v1/tools/call"),
        ("GET", f"/internal/v1/users/{USER}/summary"),
    ):
        r = await client.request(
            method, path, headers=WITH_SECRET, json={"user_id": USER} if method == "POST" else None
        )
        assert r.status_code == 401, (method, path)
    ok = await client.post(
        "/internal/v1/tools/list",
        headers={"Authorization": f"Bearer {LLM_TOKEN}"},
        json={"user_id": USER},
    )
    assert ok.status_code == 200


async def test_the_gateway_never_routes_internal_paths_so_the_public_surface_has_none(
    env: tuple[httpx.AsyncClient, object],
) -> None:
    client, _ = env
    # the gateway only forwards /api/v1/connectors/...: a request that smuggles the internal prefix under it is a 404
    assert (
        await client.get("/connectors/v1/internal/ping", headers=WITH_SECRET)
    ).status_code == 404
