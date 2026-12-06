"""After a purge the user is refused everywhere (their access token may still be valid at auth-service), the
tombstone is cached with a table fallback, and purge_sweep cleans up anything that appears afterwards."""

from datetime import timedelta
from urllib.parse import parse_qs, urlsplit
from uuid import uuid4

import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncEngine

from connector.connections.domain import ConnStatus
from connector.connections.use_cases.deleted_users import DeletedUsers
from connector.jobs.handlers import load_all
from connector.jobs.runner import JobRunner
from connector.platform.context import RequestContext
from connector.platform.db import tables
from connector.platform.db.repos import housekeeping
from connector.platform.db.uow import SqlUnitOfWork
from connector.platform.records import ToolCallRecord
from connector.platform.valkey.client import make_client
from connector.platform.valkey.deleted_user_cache import ValkeyDeletedUserCache
from connector.platform.valkey.keys import KeyBuilder
from tests.support import infra
from tests.support.containers import GATEWAY_SECRET
from tests.support.mcp_env import McpEnv, mcp_env
from tests.support.notion_env import NOW


def gw(user, key: str | None = None) -> dict[str, str]:  # type: ignore[no-untyped-def]
    headers = {"X-Gateway-Secret": GATEWAY_SECRET, "X-User-Id": str(user)}
    if key:
        headers["Idempotency-Key"] = key
    return headers


async def count(env: McpEnv, sql: str, **params: object) -> int:
    async with env.engine.connect() as c:
        return int((await c.execute(sa.text(sql), params)).scalar_one())


async def run_sweep(env: McpEnv) -> None:
    runner = JobRunner(
        env.container.uow_factory, env.clock, env.container.cipher, load_all(),
        deps=env.container.job_deps,
    )  # fmt: skip
    async with SqlUnitOfWork(env.engine) as uow:
        await uow.jobs.enqueue(
            "purge_sweep", {}, env.clock.now(), dedupe_key=f"sweep-test:{uuid4()}"
        )
        await uow.commit()
    while await runner.run_once():
        pass


async def test_a_deleted_user_is_refused_at_every_door(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        user = uuid4()
        await env.add_connection(user, "notion")
        # a sign-in the user started before the deletion
        url = (await env.container.start_connect(RequestContext("c", user), "github")).url
        state = parse_qs(urlsplit(url).query)["state"][0]
        await env.container.purge_user(user, "event-t1")

        # connect start
        r = await env.client.post(
            "/connectors/v1/apps/github/connect", headers=gw(user, "k-connect"), json={}
        )
        assert r.status_code == 403 and r.json()["code"] == "USER_DELETED"
        # the callback, with the state created before the purge: redirected with the error, nothing connected
        cb = await env.client.get(
            "/connectors/v1/oauth/callback", params={"state": state, "code": "abc"}
        )
        assert cb.status_code == 302 and "error=USER_DELETED" in cb.headers["location"]
        assert (
            await count(
                env,
                "SELECT count(*) FROM connections WHERE user_id = :u AND status <> 'revoked'",
                u=user,
            )
            == 0
        )
        # tools
        listed = await env.list_tools(user)
        assert listed.status_code == 200 and listed.json()["tools"] == []
        called = await env.call(user, "notion__search", {"query": "x"})
        assert called.status_code == 403 and called.json()["code"] == "USER_DELETED"
        # a connection that appears after the purge (a stale-token race): reconnect, apps and connections ignore it
        late = await env.add_connection(user, "notion", status=ConnStatus.NEEDS_REAUTH)
        re = await env.client.post(
            f"/connectors/v1/connections/{late}/reconnect", headers=gw(user, "k-re"), json={}
        )
        assert re.status_code == 403 and re.json()["code"] == "USER_DELETED"
        apps = (await env.client.get("/connectors/v1/apps", headers=gw(user))).json()
        assert {a["status"] for a in apps["apps"]} == {"not_connected"}
        conns = await env.client.get("/connectors/v1/connections", headers=gw(user))
        assert conns.status_code == 200 and conns.json() in ([], {"connections": []})
        # another user is not affected
        other = uuid4()
        assert (await env.client.post(
            "/connectors/v1/apps/github/connect", headers=gw(other, "k-other"), json={}
        )).status_code == 200  # fmt: skip


async def test_the_answer_is_cached_and_a_dead_cache_falls_back_to_the_table(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox, monkeypatch
) -> None:  # type: ignore[no-untyped-def]
    async with mcp_env(app_engine, valkey_box) as env:
        user, stranger = uuid4(), uuid4()
        await env.container.purge_user(user, "event-t2")
        reads = 0
        real_get = housekeeping.SqlDeletedUsers.get

        async def counting_get(self, user_id):  # type: ignore[no-untyped-def]
            nonlocal reads
            reads += 1
            return await real_get(self, user_id)

        monkeypatch.setattr(housekeeping.SqlDeletedUsers, "get", counting_get)
        gate = env.container.deleted_users
        assert await gate.is_deleted(user) is True  # cached by the purge itself
        assert await gate.is_deleted(user) is True
        assert reads == 0
        assert await gate.is_deleted(stranger) is False  # first look reads the table
        assert await gate.is_deleted(stranger) is False  # then the cache ("not deleted", 60 s)
        assert reads == 1

        dead = make_client("redis://127.0.0.1:1/15")  # nothing listens here: every call fails
        try:
            nocache = DeletedUsers(
                env.container.uow_factory, ValkeyDeletedUserCache(dead, KeyBuilder())
            )
            assert await nocache.is_deleted(user) is True  # the table answers
            assert await nocache.is_deleted(stranger) is False
        finally:
            await dead.aclose()


async def test_purge_sweep_cleans_what_appears_after_a_purge_and_leaves_clean_users_alone(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        gone, clean, never_purged = uuid4(), uuid4(), uuid4()
        await env.container.purge_user(gone, "event-t3")
        clean_conn = await env.add_connection(clean, "github")
        # the stale-token race: a connection, credentials and an audit row for the deleted user, made after the purge
        late = await env.add_connection(gone, "github")
        async with SqlUnitOfWork(env.engine) as uow:
            await uow.tool_calls.insert_many(
                [ToolCallRecord(uuid4(), NOW + timedelta(seconds=1), gone, late, "github", "github__search", "read", "ok", 1, 1, False, None, None)]
            )  # fmt: skip
            await uow.commit()
        # a tombstone whose purge never finished (the worker died)
        async with SqlUnitOfWork(env.engine) as uow:
            await uow.deleted_users.tombstone(never_purged, "event-t4", NOW)
            await uow.commit()
        await run_sweep(env)

        assert (
            await count(
                env,
                "SELECT count(*) FROM connections WHERE user_id = :u AND status <> 'revoked'",
                u=gone,
            )
            == 0
        )
        assert (
            await count(env, "SELECT count(*) FROM credentials WHERE connection_id = :c", c=late)
            == 0
        )
        assert await count(env, "SELECT count(*) FROM tool_calls WHERE user_id = :u", u=gone) == 0
        assert await count(env, "SELECT count(*) FROM deleted_users WHERE purged_at IS NULL") == 0
        swept_ids = "SELECT count(*) FROM processed_events WHERE event_id LIKE :p"
        assert (
            await count(env, swept_ids, p=f"sweep:%:{gone}") == 1
        )  # one inbox row per user, so none is skipped
        assert await count(env, swept_ids, p=f"sweep:%:{never_purged}") == 1
        assert await count(env, swept_ids, p=f"sweep:%:{clean}") == 0
        # the clean user is untouched
        async with SqlUnitOfWork(env.engine) as uow:
            rec = await uow.connections.get(clean_conn)
            assert rec is not None and rec.status is ConnStatus.ACTIVE
            assert await uow.credentials.get(clean_conn) is not None

        # a second sweep finds nothing to do
        swept_total = await count(
            env, "SELECT count(*) FROM processed_events WHERE event_id LIKE 'sweep:%'"
        )
        await run_sweep(env)
        assert (
            await count(env, "SELECT count(*) FROM processed_events WHERE event_id LIKE 'sweep:%'")
            == swept_total
        )


async def test_tombstones_are_kept_and_the_first_event_wins(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        user = uuid4()
        async with SqlUnitOfWork(env.engine) as uow:
            assert await uow.deleted_users.tombstone(user, "first", NOW) is True
            assert (
                await uow.deleted_users.tombstone(user, "second", NOW + timedelta(days=1)) is False
            )
            await uow.commit()
        async with env.engine.connect() as c:
            row = (
                await c.execute(
                    sa.select(tables.deleted_users).where(tables.deleted_users.c.user_id == user)
                )
            ).one()
        assert row.event_id == "first" and row.deleted_at == NOW and row.purged_at is None
