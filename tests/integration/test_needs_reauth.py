"""Refresh failures: what becomes needs_reauth, what stays active, and how reconnect brings a connection back."""

from uuid import uuid4

import pytest
from sqlalchemy.ext.asyncio import AsyncEngine

from connector.platform.db import tables
from connector.platform.errors import AppRateLimited, AppUnavailable, NeedsReauth
from tests.support import infra
from tests.support.notion_env import FRONTEND, notion_env


async def expired(env, user):  # type: ignore[no-untyped-def]
    conn = await env.connect(user)
    env.clock.advance(hours=9)
    return conn


async def test_invalid_grant_is_final_and_everything_is_recorded(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with notion_env(app_engine, valkey_box) as env:
        user = uuid4()
        conn = await expired(env, user)
        gen = await env.cache.generation(user)
        env.server.refresh_error = "invalid_grant"
        with pytest.raises(NeedsReauth):
            await env.container.token_service.get_fresh_token(await env.record(conn))

        rec = await env.record(conn)
        assert rec.status.value == "needs_reauth" and rec.needs_reauth_since == env.clock.now()
        (event,) = [
            e
            for e in await env.rows(tables.connection_events, connection_id=conn)
            if e.kind == "refresh_failed"
        ]
        assert event.details == {"reason": "invalid_grant"}
        (out,) = await env.outbox(user, "connector.needs_reauth")
        assert (
            out["reason"] == "invalid_grant"
            and out["connection_id"] == str(conn)
            and out["app_id"] == "notion"
        )
        assert await env.cache.generation(user) == gen + 1
        assert ("notion", "rejected") in env.metrics.refresh_events

        calls = len(env.server.refresh_requests)  # it is never retried
        with pytest.raises(NeedsReauth):
            await env.container.token_service.get_fresh_token(await env.record(conn))
        assert len(env.server.refresh_requests) == calls
        apps = {
            a["app_id"]: a
            for a in (
                await env.client.get("/connectors/v1/apps", headers=env.headers(user))
            ).json()["apps"]
        }
        assert apps["notion"]["status"] == "needs_reauth"


async def test_a_grant_older_than_179_days_is_reported_as_expired(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with notion_env(app_engine, valkey_box) as env:
        user = uuid4()
        conn = await env.connect(user)
        env.clock.advance(days=180)
        env.server.refresh_error = "invalid_grant"
        with pytest.raises(NeedsReauth):
            await env.container.token_service.get_fresh_token(await env.record(conn))
        (event,) = [
            e
            for e in await env.rows(tables.connection_events, connection_id=conn)
            if e.kind == "refresh_failed"
        ]
        assert event.details == {"reason": "expired"}


async def test_invalid_client_breaks_the_client_and_needs_reauth_with_client_gone(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with notion_env(app_engine, valkey_box) as env:
        user = uuid4()
        conn = await expired(env, user)
        client_id = (await env.record(conn)).oauth_client_id
        env.server.refresh_error = "invalid_client"
        with pytest.raises(NeedsReauth):
            await env.container.token_service.get_fresh_token(await env.record(conn))
        (row,) = await env.rows(tables.oauth_clients, app_id="notion", client_id=client_id)
        assert row.broken_at == env.clock.now()
        assert env.metrics.broken == ["notion"]
        (event,) = [
            e
            for e in await env.rows(tables.connection_events, connection_id=conn)
            if e.kind == "refresh_failed"
        ]
        assert event.details == {"reason": "client_gone"}
        assert (await env.record(conn)).status.value == "needs_reauth"
        # a broken client is never used for a new sign-in (and never silently re-registered)
        r = await env.start(uuid4())
        assert r.status_code == 500 and r.json()["code"] == "APP_MISCONFIGURED"
        assert env.server.counters["register"] == 1


@pytest.mark.parametrize(
    ("error", "expected"),
    [("temporarily_unavailable", AppUnavailable), ("500", AppUnavailable), ("429", AppRateLimited)],
)
async def test_temporary_failures_change_nothing(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox, error: str, expected: type[Exception]
) -> None:
    async with notion_env(app_engine, valkey_box) as env:
        user = uuid4()
        conn = await expired(env, user)
        env.server.refresh_error = error
        before = await env.tokens(conn)
        with pytest.raises(expected):
            await env.container.token_service.get_fresh_token(await env.record(conn))
        assert (await env.record(conn)).status.value == "active" and await env.tokens(
            conn
        ) == before
        assert [
            e
            for e in await env.rows(tables.connection_events, connection_id=conn)
            if e.kind == "refresh_failed"
        ] == []
        assert await env.outbox(user, "connector.needs_reauth") == []
        env.server.refresh_error = None  # the app is back
        assert (
            await env.container.token_service.get_fresh_token(await env.record(conn))
        ).access_token != before[0]


async def test_a_connection_without_a_refresh_token_needs_reauth_when_it_expires(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with notion_env(app_engine, valkey_box) as env:
        conn = await expired(env, uuid4())
        async with env.container.uow_factory() as uow:
            from dataclasses import replace

            creds = await uow.credentials.get(conn)
            assert creds is not None
            await uow.credentials.upsert(replace(creds, refresh_token=None))
            await uow.commit()
        with pytest.raises(NeedsReauth):
            await env.container.token_service.get_fresh_token(await env.record(conn))
        assert env.server.refresh_requests == []


async def test_reconnect_brings_the_same_row_back_to_active_with_the_current_client(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with notion_env(app_engine, valkey_box) as env:
        user = uuid4()
        conn = await expired(env, user)
        old_access, _ = await env.tokens(conn)
        env.server.refresh_error = "invalid_grant"
        with pytest.raises(NeedsReauth):
            await env.container.token_service.get_fresh_token(await env.record(conn))
        env.server.refresh_error = None
        env.clock.advance(days=2)
        gen = await env.cache.generation(user)

        back = await env.reconnect(user, conn)
        assert back.headers["location"] == f"{FRONTEND}/settings/connectors?connected=notion"
        rec = await env.record(conn)
        assert rec.status.value == "active" and rec.needs_reauth_since is None and rec.id == conn
        assert rec.first_authorized_at == env.clock.now()  # the 180 days start again
        assert (
            rec.oauth_client_id
            == (await env.rows(tables.oauth_clients, app_id="notion", is_current=True))[0].client_id
        )
        new_access, new_refresh = await env.tokens(conn)
        assert new_access != old_access and new_refresh is not None
        assert (
            len(await env.rows(tables.connections, user_id=user, app_id="notion")) == 1
        )  # no second row
        kinds = [e.kind for e in await env.rows(tables.connection_events, connection_id=conn)]
        assert kinds.count("reconnected") == 1 and kinds.count("connected") == 1
        connected = await env.outbox(user, "connector.connected")
        assert [e["reconnect"] for e in connected] == [False, True]
        assert await env.cache.generation(user) == gen + 1
        # and it refreshes again
        env.clock.advance(hours=9)
        assert (await env.container.token_service.get_fresh_token(rec)).access_token != new_access


async def test_reconnect_rules(app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox) -> None:
    async with notion_env(app_engine, valkey_box) as env:
        owner, other = uuid4(), uuid4()
        conn = await env.connect(owner)
        active = await env.reconnect(owner, conn)  # an active connection does not need it
        assert active.status_code == 409 and active.json()["code"] == "ALREADY_CONNECTED"
        stranger = await env.reconnect(other, conn)
        assert stranger.status_code == 404 and stranger.json()["code"] == "NOT_CONNECTED"
        unknown = await env.reconnect(owner, uuid4())
        assert unknown.status_code == 404
        await env.client.delete(f"/connectors/v1/connections/{conn}", headers=env.headers(owner))
        revoked = await env.reconnect(owner, conn)
        assert revoked.status_code == 404 and revoked.json()["code"] == "NOT_CONNECTED"
        r = await env.client.post(
            f"/connectors/v1/connections/{conn}/reconnect", headers=env.headers(owner), json={}
        )
        assert r.status_code == 400 and r.json()["code"] == "IDEMPOTENCY_KEY_REQUIRED"


async def test_a_reconnect_callback_for_a_connection_that_changed_meanwhile_keeps_nothing(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with notion_env(app_engine, valkey_box) as env:
        user = uuid4()
        conn = await expired(env, user)
        env.server.refresh_error = "invalid_grant"
        with pytest.raises(NeedsReauth):
            await env.container.token_service.get_fresh_token(await env.record(conn))
        r = await env.client.post(
            f"/connectors/v1/connections/{conn}/reconnect", headers=env.headers(user, "k1"), json={}
        )
        back = await env.approve(r.json()["authorize_url"])
        await env.client.delete(
            f"/connectors/v1/connections/{conn}", headers=env.headers(user)
        )  # disconnected meanwhile
        cb = await env.callback(back)
        assert cb.headers["location"].endswith("error=NOT_CONNECTED")
        assert (await env.record(conn)).status.value == "revoked"
        jobs = [
            j
            for j in await env.rows(tables.jobs, kind="revoke")
            if j.payload.get("user_id") == str(user)
        ]
        assert jobs and all(
            j.payload_sealed is not None for j in jobs if j.payload.get("connection_id") is None
        )
