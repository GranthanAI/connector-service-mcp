"""PurgeUser (user.deleted) on real Postgres and Valkey, with the fake MCP server as the apps and a fake token endpoint."""

import json
from datetime import timedelta
from uuid import UUID, uuid4

import pytest
import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncEngine

from connector.connections.domain import ConnStatus
from connector.connections.use_cases.purge import CONSUMER, PurgeUser
from connector.jobs.handlers import load_all
from connector.jobs.runner import JobRunner
from connector.platform.context import RequestContext
from connector.platform.db import tables
from connector.platform.db.uow import SqlUnitOfWork
from connector.platform.records import ConnectionEventRecord, ToolCallRecord
from tests.support import infra
from tests.support.mcp_env import McpEnv, mcp_env
from tests.support.notion_env import NOW


async def scalar(env: McpEnv, query: sa.Select | sa.TextClause, **params: object) -> object:
    async with env.engine.connect() as c:
        return (await c.execute(query, params)).scalar_one()


async def rows(env: McpEnv, table: sa.Table, *where: sa.ColumnElement[bool]) -> list[sa.Row]:  # type: ignore[type-arg]
    async with env.engine.connect() as c:
        return list((await c.execute(sa.select(table).where(*where))).all())


async def add_audit(env: McpEnv, user: UUID, conn: UUID, n: int) -> None:
    async with SqlUnitOfWork(env.engine) as uow:
        await uow.tool_calls.insert_many(
            [
                ToolCallRecord(
                    uuid4(),
                    NOW + timedelta(seconds=i),
                    user,
                    conn,
                    "notion",
                    "notion__search",
                    "read",
                    "ok",
                    5,
                    10,
                    False,
                    "m-1",
                    "t-1",
                )  # fmt: skip
                for i in range(n)
            ]
        )
        await uow.commit()


async def add_label_event(env: McpEnv, user: UUID, conn: UUID) -> None:
    async with SqlUnitOfWork(env.engine) as uow:
        await uow.conn_events.insert(
            ConnectionEventRecord(
                uuid4(),
                conn,
                user,
                "connected",
                NOW,
                {"account_label": "someone@example.com", "reconnect": False},
                None,
            )  # fmt: skip
        )
        await uow.commit()


async def add_idempotency_key(env: McpEnv, user: UUID, key: str) -> None:
    async with SqlUnitOfWork(env.engine) as uow:
        await uow.idempotency.begin(
            f"{user}:/connectors/v1/apps/{{app_id}}/connect", key, "h", NOW, 30
        )
        await uow.commit()


async def run_jobs(env: McpEnv) -> None:
    runner = JobRunner(
        env.container.uow_factory, env.clock, env.container.cipher, load_all(),
        deps=env.container.job_deps,
    )  # fmt: skip
    while await runner.run_once():
        pass


async def test_a_purge_removes_everything_we_hold_about_the_user(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        user, other = uuid4(), uuid4()
        gh = await env.add_connection(user, "github")  # revoked at the app through a job
        nt = await env.add_connection(user, "notion")  # Notion has no revoke call
        keep = await env.add_connection(other, "github")
        for conn, owner in ((gh, user), (nt, user), (keep, other)):
            await add_audit(env, owner, conn, 3)
            await add_label_event(env, owner, conn)
        await add_idempotency_key(env, user, "k1")
        await add_idempotency_key(env, other, "k2")
        generation = await env.cache.generation(user)

        result = await env.container.purge_user(user, "event-1")

        assert not result.already_done and result.connections == 2
        assert result.audit_rows == 6 and result.idempotency_keys == 1
        # connections revoked, no credentials, no account name or reference
        mine = await rows(env, tables.connections, tables.connections.c.user_id == user)
        assert {r.status for r in mine} == {"revoked"}
        assert all(
            r.account_label is None and r.account_ref is None and r.scopes is None for r in mine
        )
        assert (
            await rows(env, tables.credentials, tables.credentials.c.connection_id.in_([gh, nt]))
            == []
        )
        # events: a purged event per connection, no label left anywhere in the user's events
        events = await rows(
            env, tables.connection_events, tables.connection_events.c.user_id == user
        )
        assert sorted(e.kind for e in events if e.kind != "connected") == ["purged", "purged"]
        assert all("account_label" not in e.details for e in events)
        assert all(e.details.get("reason") == "purge" for e in events if e.kind == "purged")
        # outbox: connector.disconnected with reason purge, for each connection
        outbox = await rows(
            env, tables.outbox, tables.outbox.c.event_type == "connector.disconnected"
        )
        mine_out = [
            json.loads(bytes(r.payload))
            for r in outbox
            if json.loads(bytes(r.payload))["user_id"] == str(user)
        ]
        assert sorted(p["app_id"] for p in mine_out) == ["github", "notion"]
        assert {p["reason"] for p in mine_out} == {"purge"}
        # a revoke job only for GitHub-style apps; the worker then tells the app
        jobs = await rows(env, tables.jobs, tables.jobs.c.kind == "revoke")
        assert [j.payload["connection_id"] for j in jobs if j.payload["user_id"] == str(user)] == [
            str(gh)
        ]
        await run_jobs(env)
        assert env.tokens.revoked == ["good-token"]  # GitHub only; Notion has no revoke call
        # audit rows stay, anonymised; the other user is untouched
        assert (
            await scalar(env, sa.text("SELECT count(*) FROM tool_calls WHERE user_id = :u"), u=user)
            == 0
        )
        assert (
            await scalar(
                env,
                sa.text(
                    "SELECT count(*) FROM tool_calls WHERE connection_id = :c AND user_id IS NULL"
                ),
                c=gh,
            )
            == 3
        )
        assert (
            await scalar(
                env, sa.text("SELECT count(*) FROM tool_calls WHERE user_id = :u"), u=other
            )
            == 3
        )
        assert (
            await scalar(
                env,
                sa.text("SELECT count(*) FROM idempotency_keys WHERE scope LIKE :p"),
                p=f"{user}:%",
            )
            == 0
        )
        assert (
            await scalar(
                env,
                sa.text("SELECT count(*) FROM idempotency_keys WHERE scope LIKE :p"),
                p=f"{other}:%",
            )
            == 1
        )
        other_conn = await rows(env, tables.connections, tables.connections.c.id == keep)
        assert other_conn[0].status == "active" and other_conn[0].account_label == "acct"
        # tombstone, inbox, generation
        (tomb,) = await rows(env, tables.deleted_users, tables.deleted_users.c.user_id == user)
        assert tomb.event_id == "event-1" and tomb.purged_at is not None
        assert (
            await scalar(
                env,
                sa.text(
                    "SELECT count(*) FROM processed_events WHERE consumer = :c AND event_id = 'event-1'"
                ),
                c=CONSUMER,
            )
            == 1
        )
        assert await env.cache.generation(user) > generation


async def test_the_same_event_twice_changes_nothing(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        user = uuid4()
        await env.add_connection(user, "github")
        await env.container.purge_user(user, "event-2")
        before = (
            await scalar(env, sa.text("SELECT count(*) FROM outbox")),
            await scalar(env, sa.text("SELECT count(*) FROM connection_events")),
            await scalar(env, sa.text("SELECT count(*) FROM jobs")),
        )
        again = await env.container.purge_user(user, "event-2")
        assert again.already_done and again.connections == 0
        after = (
            await scalar(env, sa.text("SELECT count(*) FROM outbox")),
            await scalar(env, sa.text("SELECT count(*) FROM connection_events")),
            await scalar(env, sa.text("SELECT count(*) FROM jobs")),
        )
        assert after == before
        # a second event for the same user (auth-service emitting twice) finds nothing left to do
        second = await env.container.purge_user(user, "event-3")
        assert second.connections == 0 and second.audit_rows == 0
        (tomb,) = await rows(env, tables.deleted_users, tables.deleted_users.c.user_id == user)
        assert tomb.event_id == "event-2"  # the first event stays on the tombstone


async def test_a_user_with_no_connections_is_a_no_op_that_still_leaves_a_tombstone(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        user = uuid4()
        outbox_before = await scalar(env, sa.text("SELECT count(*) FROM outbox"))
        result = await env.container.purge_user(user, "event-4")
        assert (result.connections, result.audit_rows, result.idempotency_keys) == (0, 0, 0)
        assert await scalar(env, sa.text("SELECT count(*) FROM outbox")) == outbox_before
        (tomb,) = await rows(env, tables.deleted_users, tables.deleted_users.c.user_id == user)
        assert tomb.purged_at is not None


async def test_a_user_who_disconnected_earlier_still_loses_the_account_label(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        user = uuid4()
        conn = await env.add_connection(user, "notion", status=ConnStatus.NEEDS_REAUTH)
        await env.container.disconnect(
            RequestContext("c", user), conn
        )  # a plain user disconnect first
        assert (await rows(env, tables.connections, tables.connections.c.id == conn))[
            0
        ].account_label == "acct"
        await env.container.purge_user(user, "event-5")
        assert (await rows(env, tables.connections, tables.connections.c.id == conn))[
            0
        ].account_label is None


class FailingOnNth:
    """Wraps the real Disconnect and raises on its Nth call, as if the process died in the middle."""

    def __init__(self, real, n: int) -> None:  # type: ignore[no-untyped-def]
        self._real, self._n, self.calls = real, n, 0

    async def __call__(self, *args, **kwargs):  # type: ignore[no-untyped-def]
        self.calls += 1
        if self.calls == self._n:
            raise RuntimeError("process died")
        return await self._real(*args, **kwargs)


async def test_a_crash_midway_is_finished_by_the_redelivery_without_repeating_work(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        user = uuid4()
        for app, age in (
            ("github", 0),
            ("notion", 1),
            ("slack", 2),
        ):  # the third app is unknown to the catalogue
            await env.add_connection(user, app, age_days=age)
        c = env.container
        crashing = PurgeUser(
            c.uow_factory, FailingOnNth(c.disconnect, 3), c.deleted_users, c.tool_cache, c.clock
        )
        with pytest.raises(RuntimeError):
            await crashing(user, "event-6")
        statuses = {
            r.app_id: r.status
            for r in await rows(env, tables.connections, tables.connections.c.user_id == user)
        }
        assert sorted(statuses.values()) == ["active", "revoked", "revoked"]
        (tomb,) = await rows(env, tables.deleted_users, tables.deleted_users.c.user_id == user)
        assert tomb.purged_at is None  # not finished
        assert (
            await scalar(
                env, sa.text("SELECT count(*) FROM processed_events WHERE event_id = 'event-6'")
            )
            == 0
        )
        events_before = await scalar(
            env,
            sa.text(
                "SELECT count(*) FROM connection_events WHERE kind = 'purged' AND user_id = :u"
            ),
            u=user,
        )
        assert events_before == 2

        finished = await c.purge_user(user, "event-6")  # the redelivery
        assert not finished.already_done and finished.connections == 1  # only the one that was left
        assert {
            r.status
            for r in await rows(env, tables.connections, tables.connections.c.user_id == user)
        } == {"revoked"}
        assert (
            await scalar(
                env,
                sa.text(
                    "SELECT count(*) FROM connection_events WHERE kind = 'purged' AND user_id = :u"
                ),
                u=user,
            )
            == 3
        )
        assert (
            await scalar(
                env,
                sa.text(
                    "SELECT count(*) FROM processed_events WHERE consumer = :c AND event_id = 'event-6'"
                ),
                c=CONSUMER,
            )
            == 1
        )
        (tomb,) = await rows(env, tables.deleted_users, tables.deleted_users.c.user_id == user)
        assert tomb.purged_at is not None
        mine = [
            json.loads(bytes(r.payload))
            for r in await rows(
                env, tables.outbox, tables.outbox.c.event_type == "connector.disconnected"
            )
        ]
        assert (
            len([p for p in mine if p["user_id"] == str(user)]) == 3
        )  # one event per connection, none twice


async def _make_action(env: McpEnv, user: UUID, conn: UUID, message: str):  # type: ignore[no-untyped-def]
    async with SqlUnitOfWork(env.engine) as uow:
        rec = await uow.connections.get(conn)
    assert rec is not None
    return await env.container.create_action(
        user_id=user, conn=rec, exposed_tool="notion__create_page",
        spec=env.container.catalog.app("notion").tools["create_page"],
        args={"title": "t", "allow_async": False}, request_message_id=message, conversation_id=None,
    )  # fmt: skip


async def test_a_purge_deletes_the_users_pending_actions_and_nobody_elses(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        user, other = uuid4(), uuid4()
        conn = await env.add_connection(user, "notion")
        other_conn = await env.add_connection(other, "notion")
        mine = [
            await _make_action(env, user, conn, "m-1"),
            await _make_action(env, user, conn, "m-2"),
        ]
        theirs = await _make_action(env, other, other_conn, "m-3")
        result = await env.container.purge_user(user, "event-act-1")
        assert result.actions == 2
        async with SqlUnitOfWork(env.engine) as uow:
            assert [await uow.actions.get(a.id) for a in mine] == [None, None]
            assert await uow.actions.get(theirs.id) is not None
