"""A grant keeps the OAuth client it was issued to, even after a new client is registered on purpose."""

from uuid import uuid4

import pytest
from sqlalchemy.ext.asyncio import AsyncEngine

from connector.oauth.adapters.registration import ClientResolver
from connector.platform.db import tables
from connector.platform.errors import NeedsReauth
from tests.support import infra
from tests.support.notion_env import CALLBACK, GATEWAY_CALLBACK, notion_env


def resolver(env) -> ClientResolver:  # type: ignore[no-untyped-def]
    assert isinstance(env.container.clients, ClientResolver)
    return env.container.clients


async def test_grants_keep_their_own_client_after_a_new_one_is_registered(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with notion_env(app_engine, valkey_box) as env:
        first_user, second_user = uuid4(), uuid4()
        old_conn = await env.connect(first_user)
        old_client = (await env.record(old_conn)).oauth_client_id

        # the owner registers a new client on purpose (what scripts/oauth_client.py register does)
        new_rec = await resolver(env).register(env.container.catalog.app("notion"))
        assert (
            new_rec.client_id != old_client
            and new_rec.is_current
            and env.server.counters["register"] == 2
        )
        rows = {r.client_id: r for r in await env.rows(tables.oauth_clients, app_id="notion")}
        assert rows[new_rec.client_id].is_current and not rows[old_client].is_current  # type: ignore[index]

        new_conn = await env.connect(second_user)
        assert (
            await env.record(new_conn)
        ).oauth_client_id == new_rec.client_id  # new sign-ins use the current client
        assert (
            await env.record(old_conn)
        ).oauth_client_id == old_client  # the old grant is untouched

        env.clock.advance(hours=9)
        env.server.refresh_requests.clear()
        await env.container.token_service.get_fresh_token(await env.record(old_conn))
        await env.container.token_service.get_fresh_token(await env.record(new_conn))
        used = {r["client_id"] for r in env.server.refresh_requests}
        assert used == {old_client, new_rec.client_id}  # each grant refreshed with its own client
        assert env.server.refresh_requests[0]["client_id"] == old_client
        assert (await env.record(old_conn)).status.value == "active"
        assert not any(g["revoked"] for g in env.server.grants.values())


async def test_the_app_refuses_a_refresh_made_with_another_client_which_is_why_we_never_do_it(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with notion_env(app_engine, valkey_box) as env:
        conn = await env.connect(uuid4())
        _, refresh = await env.tokens(conn)
        other = await resolver(env).register(env.container.catalog.app("notion"))
        r = await env.browser.post(
            f"{env.server.base_url}/token",
            data={
                "grant_type": "refresh_token",
                "refresh_token": refresh,
                "client_id": other.client_id,
            },
        )
        assert r.status_code == 400 and r.json() == {"error": "invalid_grant"}
        (grant,) = env.server.grants.values()
        assert (
            grant["current"] == refresh
        )  # the grant itself is intact: our own refresh (own client) still works
        env.clock.advance(hours=9)
        await env.container.token_service.get_fresh_token(await env.record(conn))
        assert (await env.record(conn)).status.value == "active"


async def test_a_connection_whose_client_is_gone_needs_reauth_without_calling_the_app(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with notion_env(app_engine, valkey_box) as env:
        user = uuid4()
        conn = await env.connect(user)
        client_id = (await env.record(conn)).oauth_client_id
        async with env.container.uow_factory() as uow:
            await uow.oauth_clients.mark_broken("notion", client_id or "", env.clock.now())
            await uow.commit()
        env.clock.advance(hours=9)
        with pytest.raises(NeedsReauth):
            await env.container.token_service.get_fresh_token(await env.record(conn))
        assert env.server.refresh_requests == []
        (event,) = [
            e
            for e in await env.rows(tables.connection_events, connection_id=conn)
            if e.kind == "refresh_failed"
        ]
        assert event.details == {"reason": "client_gone"}


async def test_a_github_connection_records_the_static_client_id(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with notion_env(app_engine, valkey_box) as env:
        user = uuid4()
        conn = await env.connect(user, "github")
        rec = await env.record(conn)
        assert (
            rec.oauth_client_id == "test-client-id" and rec.first_authorized_at == env.clock.now()
        )
        # the static client is not in oauth_clients; a changed GITHUB_CLIENT_ID is detectable from the connection
        static = await env.container.clients.client_by_id(
            env.container.catalog.app("github"), rec.oauth_client_id
        )
        assert static is not None and static.client_id == "test-client-id"
        assert (
            await env.container.clients.client_by_id(
                env.container.catalog.app("github"), "an-older-client-id"
            )
            is None
        )


async def test_registration_sends_the_callback_first_and_deduplicates_the_extras(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with notion_env(
        app_engine,
        valkey_box,
        extra_redirect_uris=f"{CALLBACK}, {GATEWAY_CALLBACK},{GATEWAY_CALLBACK}",
    ) as env:
        await env.start(uuid4())
        (body,) = env.server.registrations
        assert body["redirect_uris"] == [CALLBACK, GATEWAY_CALLBACK]


async def test_the_current_client_can_be_switched_back(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with notion_env(app_engine, valkey_box) as env:
        await env.start(uuid4())
        first = (await env.rows(tables.oauth_clients, app_id="notion"))[0].client_id
        second = (await resolver(env).register(env.container.catalog.app("notion"))).client_id
        async with env.container.uow_factory() as uow:
            await uow.oauth_clients.set_current("notion", first)
            await uow.commit()
        current = await resolver(env).client_for(env.container.catalog.app("notion"))
        assert current.client_id == first and second != first
