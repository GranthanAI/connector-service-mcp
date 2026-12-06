"""The trust boundaries: the gateway secret on /connectors/v1/*, the bearer token on /internal/*."""

import copy
from collections.abc import AsyncIterator
from typing import Annotated
from uuid import uuid4

import httpx
import pytest
from fastapi import APIRouter, Depends

from connector.api.app_factory import create_app
from connector.api.deps import require_caller
from connector.api.idempotency import IdempotentRoute
from connector.platform.context import RequestContext
from tests.fakes.ports import FakeState
from tests.support.containers import (
    ADMIN_TOKEN,
    GATEWAY_SECRET,
    GATEWAY_SECRET_NEW,
    LLM_TOKEN,
    fake_container,
)

USER = str(uuid4())
OK_GATEWAY = {"X-Gateway-Secret": GATEWAY_SECRET, "X-User-Id": USER}


@pytest.fixture
async def env() -> AsyncIterator[tuple[httpx.AsyncClient, FakeState]]:
    state = FakeState()
    app = create_app(fake_container(state))

    llm_only = APIRouter(prefix="/internal")
    post = APIRouter(prefix="/connectors/v1", route_class=IdempotentRoute)

    @llm_only.get("/llm-only")
    async def llm_route(
        ctx: Annotated[RequestContext, Depends(require_caller("llm"))],
    ) -> dict[str, str]:
        return {"caller": str(ctx.caller)}

    @post.post("/echo")
    async def echo() -> dict[str, bool]:
        return {"ok": True}

    app.include_router(llm_only)
    app.include_router(post)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        yield client, state


def snapshot(state: FakeState) -> FakeState:
    return copy.deepcopy(state)


async def test_no_secret_or_a_wrong_one_is_401_and_nothing_is_written(env) -> None:  # type: ignore[no-untyped-def]
    client, state = env
    before = snapshot(state)
    for headers in (
        {"X-User-Id": USER},
        {"X-Gateway-Secret": "wrong", "X-User-Id": USER},
        {"X-Gateway-Secret": "", "X-User-Id": USER},
        {"X-Gateway-Secret": GATEWAY_SECRET[:-1], "X-User-Id": USER},
        {"X-Gateway-Secret": GATEWAY_SECRET + "x", "X-User-Id": USER},
    ):
        for method, path in (("GET", "/connectors/v1/apps"), ("GET", "/connectors/v1/connections"),
                             ("DELETE", f"/connectors/v1/connections/{uuid4()}"), ("POST", "/connectors/v1/echo")):  # fmt: skip
            r = await client.request(method, path, headers={**headers, "Idempotency-Key": "k1"})
            assert r.status_code == 401, (method, path, headers)
            assert r.json()["code"] == "UNAUTHENTICATED"
    assert state == before  # no connection, idempotency, outbox or job row was touched


async def test_both_secrets_are_accepted_during_a_rotation(env) -> None:  # type: ignore[no-untyped-def]
    client, _ = env
    for secret in (GATEWAY_SECRET, GATEWAY_SECRET_NEW):
        r = await client.get(
            "/connectors/v1/apps", headers={"X-Gateway-Secret": secret, "X-User-Id": USER}
        )
        assert r.status_code == 200


async def test_a_bad_user_id_is_401(env) -> None:  # type: ignore[no-untyped-def]
    client, state = env
    before = snapshot(state)
    for bad in ("", "not-a-uuid", "123", "00000000-0000-0000-0000-00000000000g", "' OR 1=1 --"):
        r = await client.get(
            "/connectors/v1/apps", headers={"X-Gateway-Secret": GATEWAY_SECRET, "X-User-Id": bad}
        )
        assert r.status_code == 401, bad
    r = await client.get("/connectors/v1/apps", headers={"X-Gateway-Secret": GATEWAY_SECRET})
    assert r.status_code == 401
    assert state == before


async def test_the_user_id_comes_from_the_header(env) -> None:  # type: ignore[no-untyped-def]
    client, _ = env
    r = await client.get("/connectors/v1/apps", headers=OK_GATEWAY)
    assert r.status_code == 200 and r.headers["cache-control"] == "no-store"


async def test_the_oauth_callback_path_needs_no_secret(env) -> None:  # type: ignore[no-untyped-def]
    client, state = env
    before = snapshot(state)
    # Public: reaches the route without a secret. An unknown state redirects to the frontend with only an error code.
    r = await client.get("/connectors/v1/oauth/callback?code=abc&state=nope")
    assert r.status_code == 302
    assert r.headers["location"].endswith("/settings/connectors?error=OAUTH_STATE_INVALID")
    assert "abc" not in r.headers["location"] and "nope" not in r.headers["location"]
    assert state == before
    # Any other method or path under /connectors/v1 still needs the secret.
    assert (await client.post("/connectors/v1/oauth/callback")).status_code == 401
    assert (await client.get("/connectors/v1/oauth/callback/extra")).status_code == 401


async def test_health_routes_and_metrics_need_nothing(env) -> None:  # type: ignore[no-untyped-def]
    client, _ = env
    assert (await client.get("/healthz")).status_code == 200
    assert (await client.get("/metrics")).status_code == 200
    assert (await client.get("/readyz")).status_code in (200, 503)


async def test_internal_needs_a_valid_bearer(env) -> None:  # type: ignore[no-untyped-def]
    client, _ = env
    for headers in (
        {},
        {"Authorization": "Bearer wrong"},
        {"Authorization": LLM_TOKEN},  # no scheme
        {"Authorization": f"Basic {LLM_TOKEN}"},
        {"Authorization": "Bearer "},
        {"Authorization": f"Bearer {LLM_TOKEN}x"},
        {"Authorization": f"Bearer {LLM_TOKEN[:-1]}"},
    ):
        r = await client.get("/internal/ping", headers=headers)
        assert r.status_code == 401, headers
        assert r.json()["code"] == "UNAUTHENTICATED"


async def test_a_gateway_secret_does_not_open_internal_routes(env) -> None:  # type: ignore[no-untyped-def]
    client, _ = env
    r = await client.get("/internal/ping", headers=OK_GATEWAY)
    assert r.status_code == 401


async def test_the_right_caller_passes_and_a_wrong_caller_is_forbidden(env) -> None:  # type: ignore[no-untyped-def]
    client, _ = env
    llm = {"Authorization": f"Bearer {LLM_TOKEN}"}
    admin = {"Authorization": f"Bearer {ADMIN_TOKEN}"}
    assert (await client.get("/internal/ping", headers=llm)).json() == {"caller": "llm"}
    assert (await client.get("/internal/ping", headers=admin)).json() == {"caller": "admin"}
    assert (await client.get("/internal/llm-only", headers=llm)).json() == {"caller": "llm"}
    r = await client.get("/internal/llm-only", headers=admin)
    assert r.status_code == 403 and r.json()["code"] == "FORBIDDEN_CALLER"


async def test_an_unconfigured_secret_or_token_list_closes_the_routes() -> None:
    from tests.support.containers import make_settings

    app = create_app(
        fake_container(settings=make_settings(GATEWAY_SHARED_SECRET="", INTERNAL_SERVICE_TOKENS=""))
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        assert (
            await client.get(
                "/connectors/v1/apps", headers={"X-Gateway-Secret": "", "X-User-Id": USER}
            )
        ).status_code == 401
        assert (await client.get("/connectors/v1/apps", headers=OK_GATEWAY)).status_code == 401
        assert (
            await client.get("/internal/ping", headers={"Authorization": "Bearer "})
        ).status_code == 401
