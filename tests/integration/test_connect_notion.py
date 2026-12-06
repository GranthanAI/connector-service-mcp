"""Notion sign-in: discovery, dynamic client registration (once), PKCE, prompt and resource, the label from the token."""

import asyncio
from uuid import uuid4

import pytest
import structlog
from sqlalchemy.ext.asyncio import AsyncEngine

from connector.adapters.db import tables
from tests.support import infra
from tests.support.notion_env import CALLBACK, FRONTEND, GATEWAY_CALLBACK, notion_env


@pytest.mark.parametrize("route", ["root", "path", "header"])
async def test_the_full_flow_through_each_metadata_route(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox, route: str
) -> None:
    async with notion_env(app_engine, valkey_box) as env:
        env.server.metadata_route = route
        user = uuid4()
        start = await env.start(user)
        assert start.status_code == 200, start.text
        # discovery reached the document through the route under test (and stopped there)
        c = env.server.counters
        assert c["probe"] == 1 and c["wk_as"] == 1
        expected = {"header": "wk_header", "path": "wk_path", "root": "wk_root"}[route]
        assert c[expected] == 1
        back = await env.approve(start.json()["authorize_url"])
        cb = await env.callback(back)
        assert cb.headers["location"] == f"{FRONTEND}/settings/connectors?connected=notion"
        conn = await env.connection_id(user)
        rec = await env.record(conn)
        assert (
            rec.status.value == "active"
            and rec.account_label == "Acme workspace"
            and rec.account_ref == "ws-1"
        )
        assert (
            rec.oauth_client_id == next(iter(env.server.registered))
            and rec.first_authorized_at == env.clock.now()
        )
        access, refresh = await env.tokens(conn)
        assert access.startswith("ntn_ACC_") and refresh and refresh.startswith("ntn_REF_")
        (cred,) = await env.rows(tables.credentials, connection_id=conn)
        assert (
            cred.expires_at - env.clock.now()
        ).total_seconds() == 28800  # expires_in from the app
        events = await env.outbox(user, "connector.connected")
        assert len(events) == 1 and events[0]["reconnect"] is False


async def test_authorize_sends_pkce_prompt_resource_and_the_client(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with notion_env(app_engine, valkey_box) as env:
        user = uuid4()
        start = await env.start(user)
        await env.approve(start.json()["authorize_url"])
        q = env.server.authorize_requests[0]
        (client_id,) = env.server.registered
        assert q["client_id"] == client_id and q["redirect_uri"] == CALLBACK
        assert q["prompt"] == "consent" and q["resource"] == f"{env.server.base_url}/mcp"
        assert (
            q["code_challenge_method"] == "S256"
            and len(q["code_challenge"]) == 43
            and "scope" not in q
        )


async def test_the_token_exchange_carries_resource_verifier_and_no_secret(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with notion_env(app_engine, valkey_box) as env:
        user = uuid4()
        conn = await env.connect(user)
        (form,) = env.server.token_requests
        assert form["grant_type"] == "authorization_code" and form["redirect_uri"] == CALLBACK
        assert form["resource"] == f"{env.server.base_url}/mcp" and len(form["code_verifier"]) >= 43
        assert "client_secret" not in form  # a public client
        assert (await env.record(conn)).oauth_client_id == form["client_id"]


async def test_the_client_is_registered_once_with_every_redirect_uri_and_reused(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with notion_env(app_engine, valkey_box) as env:
        await env.connect(uuid4())
        await env.connect(uuid4())
        await env.connect(uuid4())
        assert env.server.counters["register"] == 1
        (body,) = env.server.registrations
        assert body["redirect_uris"] == [CALLBACK, GATEWAY_CALLBACK]
        assert (
            body["token_endpoint_auth_method"] == "none" and "refresh_token" in body["grant_types"]
        )
        rows = await env.rows(tables.oauth_clients, app_id="notion")
        (row,) = rows
        assert (
            row.is_current
            and row.source == "dcr"
            and list(row.redirect_uris) == [CALLBACK, GATEWAY_CALLBACK]
        )
        assert row.client_secret is None and row.issuer == env.server.base_url


async def test_two_first_connects_at_once_register_one_client(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with notion_env(app_engine, valkey_box) as env:
        results = await asyncio.gather(*(env.start(uuid4()) for _ in range(6)))
        assert [r.status_code for r in results] == [200] * 6
        assert env.server.counters["register"] == 1
        assert len(await env.rows(tables.oauth_clients, app_id="notion")) == 1


async def test_metadata_pointing_outside_the_allowed_hosts_is_refused_without_calling_that_host(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    for other in ("metadata_other_host", "endpoints_other_host"):
        async with notion_env(app_engine, valkey_box) as env:
            setattr(env.server, other, "https://evil.example.com")
            r = await env.start(uuid4())
            assert r.status_code == 500 and r.json()["code"] == "APP_MISCONFIGURED", other
            assert "evil.example.com" not in r.text
            assert (
                env.server.counters.get("register", 0) == 0
                and env.server.counters.get("dcr_authorize", 0) == 0
            )


async def test_no_registration_endpoint_and_no_manual_client_is_app_misconfigured(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with notion_env(app_engine, valkey_box) as env:
        env.server.registration_enabled = False
        r = await env.start(uuid4())
        assert r.status_code == 500 and r.json()["code"] == "APP_MISCONFIGURED"
        assert await env.rows(tables.oauth_clients, app_id="notion") == []


async def test_no_registration_endpoint_falls_back_to_the_manual_client(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with notion_env(
        app_engine, valkey_box, CONNECTOR_NOTION_CLIENT_ID="manual-id", CONNECTOR_NOTION_CLIENT_SECRET="manual-secret"
    ) as env:
        env.server.registration_enabled = False
        env.server.registered["manual-id"] = {
            "redirect_uris": [CALLBACK]
        }  # the owner registered it by hand
        start = await env.start(uuid4())
        assert start.status_code == 200 and "client_id=manual-id" in start.json()["authorize_url"]
        (row,) = await env.rows(tables.oauth_clients, app_id="notion")
        assert (
            row.source == "manual"
            and row.client_id == "manual-id"
            and row.client_secret is not None
        )
        assert b"manual-secret" not in bytes(row.client_secret)  # sealed
        assert env.server.counters.get("register", 0) == 0
        cb = await env.callback(await env.approve(start.json()["authorize_url"]))
        assert "connected=notion" in cb.headers["location"]
        assert env.server.token_requests[0]["client_secret"] == "manual-secret"


async def test_a_callback_url_missing_from_the_current_client_refuses_to_connect_and_never_re_registers(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with notion_env(app_engine, valkey_box) as env:
        await env.start(uuid4())  # registers a client with CALLBACK and the gateway callback
        assert env.server.counters["register"] == 1
    async with notion_env(
        app_engine, valkey_box, reset_clients=False
    ) as other:  # a deployment whose callback is somewhere else
        other.container.settings.OAUTH_CALLBACK_URL = (
            "https://new.example.com/api/v1/connectors/oauth/callback"
        )
        # the stored client (from the first environment) does not list that URL
        with structlog.testing.capture_logs() as logs:
            r = await other.start(uuid4())
        assert r.status_code == 500 and r.json()["code"] == "APP_MISCONFIGURED", r.text
        assert other.server.counters.get("register", 0) == 0  # no registration call
        hint = [e for e in logs if e["event"] == "oauth_callback_not_registered"]
        assert hint and "scripts.oauth_client register" in hint[0]["hint"]


async def test_exchange_errors_redirect_with_a_code(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with notion_env(app_engine, valkey_box) as env:
        env.server.dcr_token_error = "invalid_grant"
        start = await env.start(uuid4())
        cb = await env.callback(await env.approve(start.json()["authorize_url"]))
        assert (
            cb.headers["location"] == f"{FRONTEND}/settings/connectors?error=OAUTH_EXCHANGE_FAILED"
        )
        env.server.dcr_token_error = "temporarily_unavailable"
        start = await env.start(uuid4())
        cb = await env.callback(await env.approve(start.json()["authorize_url"]))
        assert cb.headers["location"].endswith("error=APP_UNAVAILABLE")


async def test_denial_and_missing_label_fallback(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with notion_env(app_engine, valkey_box) as env:
        env.server.deny = True
        start = await env.start(uuid4())
        cb = await env.callback(await env.approve(start.json()["authorize_url"]))
        assert cb.headers["location"].endswith("error=OAUTH_DENIED")
        env.server.deny = False
        env.server.identity = {}  # a token response without workspace fields
        user = uuid4()
        conn = await env.connect(user)
        rec = await env.record(conn)
        assert rec.account_label == "Notion workspace" and rec.account_ref is None
