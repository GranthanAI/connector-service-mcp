"""Write actions end to end (use cases, real Postgres and Valkey, the fake MCP server): a write tool call stores a pending action,
the user approves or denies it, and only an approval runs it, once, with the stored arguments."""

import json
from datetime import timedelta
from uuid import UUID, uuid4

import pytest
import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncEngine

from connector.actions.domain import ActionStatus
from connector.actions.use_cases import ExpireActions
from connector.platform.aad import aad_action_args
from connector.platform.context import RequestContext
from connector.platform.db import tables
from connector.platform.db.uow import SqlUnitOfWork
from connector.platform.errors import (
    ActionAlreadyPending,
    ActionExpired,
    ActionNotFound,
    ActionNotPending,
    ActionStale,
    NeedsReauth,
    WriteLimitReached,
    WriteNotInPlan,
)
from connector.platform.limits import PlanLimits
from connector.platform.records import RemoteTool, Sealed
from tests.fakes.fake_mcp_server import HttpFailure
from tests.support import infra
from tests.support.mcp_env import McpEnv, mcp_env

PRO = PlanLimits(5, 20)


def ctx(user: UUID) -> RequestContext:
    return RequestContext("c1", user)


async def ready(env: McpEnv, app: str = "notion", limits: PlanLimits = PRO) -> tuple[UUID, UUID]:
    """A user with a connection, the app's tool list cached (so only the call itself reaches the fake) and a plan."""
    env.entitlements.limits = limits
    user = uuid4()
    conn = await env.add_connection(user, app)
    await env.tool_names(user)
    env.server.requests_seen.clear()
    env.server.calls.clear()
    return user, conn


async def plan(
    env: McpEnv,
    user: UUID,
    *,
    tool: str = "notion__create_page",
    title: str = "Launch plan",
    message: str | None = "m-1",
) -> UUID:
    r = await env.call(
        user, tool, {"title": title}, request_message_id=message, conversation_id="conv-1"
    )
    assert r.status_code == 200 and r.json()["status"] == "confirmation_required", r.text
    return UUID(r.json()["action_id"])


async def row(env: McpEnv, action_id: UUID) -> sa.Row:  # type: ignore[type-arg]
    async with env.engine.connect() as c:
        return (
            await c.execute(
                sa.select(tables.pending_actions).where(tables.pending_actions.c.id == action_id)
            )
        ).one()


async def test_a_write_call_stores_a_pending_action_and_makes_no_call_to_the_app(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        user, conn = await ready(env)
        r = await env.call(
            user,
            "notion__create_page",
            {"title": "Launch plan"},
            request_message_id="m-1",
            conversation_id="conv-1",
        )
        body = r.json()
        assert r.status_code == 200 and body["status"] == "confirmation_required"
        assert body["summary"] == 'Create a page "Launch plan"' and body["app_id"] == "notion"
        assert (
            env.server.calls == {} and env.server.requests_seen == []
        )  # nothing at all went to the app
        stored = await row(env, UUID(body["action_id"]))
        assert (
            stored.status == "pending"
            and stored.connection_id == conn
            and stored.forced_args_applied is True
        )
        assert stored.request_message_id == "m-1" and stored.conversation_id == "conv-1"
        assert b"Launch plan" not in bytes(stored.args)  # sealed, never plain
        sealed = Sealed(stored.key_id, bytes(stored.args))
        frozen = json.loads(env.container.cipher.decrypt(sealed, aad_action_args(stored.id, user)))
        assert frozen == {
            "title": "Launch plan",
            "allow_async": False,
        }  # what the catalogue forces is part of what is approved
        assert (stored.expires_at - stored.created_at) == timedelta(minutes=10)
        assert [a.status for a in env.audit.rows] == ["confirmation_required"] and env.audit.rows[
            0
        ].risk == "write"


async def test_approve_runs_it_once_with_the_stored_arguments_and_never_twice(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        user, _ = await ready(env)
        action = await plan(env, user)
        view = await env.container.approve_action(ctx(user), action)
        assert view.status == "done" and view.error_code is None
        assert env.server.calls == {"create_page": 1}
        assert env.server.last_args["create_page"] == {"title": "Launch plan", "allow_async": False}
        # the first link in the result is off the app's hosts and is skipped; the one on its host is kept
        assert view.result_url == "https://app.test/created/launch-plan"
        assert view.result_excerpt and view.result_excerpt.startswith("created Launch plan")
        with pytest.raises(ActionNotPending):
            await env.container.approve_action(ctx(user), action)
        assert env.server.calls == {"create_page": 1}  # the second approve ran nothing
        stored = await row(env, action)
        assert (
            stored.status == "done" and stored.decided_at is not None and stored.result is not None
        )
        assert b"created Launch plan" not in bytes(stored.result)  # the stored result is sealed too
        # the decision went to the outbox, and the run is in the audit
        async with env.engine.connect() as c:
            events = [
                json.loads(bytes(r.payload))
                for r in await c.execute(
                    sa.select(tables.outbox).where(
                        tables.outbox.c.event_type == "connector.action.decided"
                    )
                )
            ]
        mine = [e for e in events if e["action_id"] == str(action)]
        assert [e["status"] for e in mine] == ["done"] and mine[0]["app_id"] == "notion"
        assert env.audit.rows[-1].status == "ok" and env.audit.rows[-1].risk == "write"


async def test_deny_runs_nothing(app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        user, _ = await ready(env)
        action = await plan(env, user)
        view = await env.container.deny_action(ctx(user), action)
        assert view.status == "denied" and env.server.calls == {} and env.server.requests_seen == []
        with pytest.raises(ActionNotPending):
            await env.container.approve_action(ctx(user), action)
        assert env.server.calls == {}


async def test_after_ten_minutes_approve_is_refused_and_the_job_expires_the_rest(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        user, _ = await ready(env)
        late = await plan(env, user, message="m-1")
        swept = await plan(env, user, message="m-2")
        env.clock.advance(minutes=10, seconds=1)
        with pytest.raises(ActionExpired):
            await env.container.approve_action(ctx(user), late)
        assert (await row(env, late)).status == "expired" and env.server.calls == {}
        assert (
            await ExpireActions(env.container.uow_factory, env.container.ids, env.clock)() >= 1
        )  # the one left (and any other test's)
        assert (await row(env, swept)).status == "expired"
        assert (await row(env, swept)).status == "expired"


async def test_another_users_action_is_not_found_and_stays_untouched(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        user, _ = await ready(env)
        action = await plan(env, user)
        stranger = uuid4()
        for use in (
            env.container.approve_action,
            env.container.deny_action,
            env.container.get_action,
        ):
            with pytest.raises(ActionNotFound):
                await use(ctx(stranger), action)
        with pytest.raises(ActionNotFound):
            await env.container.get_action(ctx(user), uuid4())
        assert (await row(env, action)).status == "pending" and env.server.calls == {}


async def test_a_free_plan_is_refused_at_planning_and_again_if_the_plan_drops_before_approval(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        free, _ = await ready(env, limits=PlanLimits(5, 0))
        r = await env.call(free, "notion__create_page", {"title": "x"}, request_message_id="m-1")
        assert r.status_code == 403 and r.json()["code"] == "WRITE_NOT_IN_PLAN"
        async with env.engine.connect() as c:
            assert (
                await c.execute(
                    sa.select(sa.func.count()).where(tables.pending_actions.c.user_id == free)
                )
            ).scalar_one() == 0
        # created on Pro, approved after a downgrade
        user, _ = await ready(env)
        action = await plan(env, user)
        env.entitlements.limits = PlanLimits(5, 0)
        env.limits_cache.expire_fresh()  # billing is asked again and now says no writes
        with pytest.raises(WriteNotInPlan):
            await env.container.approve_action(ctx(user), action)
        assert (await row(env, action)).status == "pending" and env.server.calls == {}


async def test_listing_shows_write_tools_only_to_plans_that_allow_them(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        pro, _ = await ready(env)
        free, _ = await ready(env, limits=PlanLimits(5, 0))
        assert "notion__create_page" in await env.tool_names(pro)
        names = await env.tool_names(free)
        assert "notion__create_page" not in names and "notion__search" in names
        by_name = {t["name"]: t for t in (await env.list_tools(pro)).json()["tools"]}
        assert by_name["notion__create_page"]["risk"] == "write"


async def test_the_twenty_first_write_of_the_ist_day_is_refused_with_retry_after_to_ist_midnight(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        user, conn = await ready(env)
        env.clock.advance(
            hours=9, minutes=29
        )  # 18:29 UTC is 23:59 IST: the day ends in about a minute
        env.container.call_tool._rate_limiter = _AllowAll()  # type: ignore[attr-defined,assignment]  # the burst limit is not what is tested
        actions = []
        for i in range(21):  # planned while the count is still 0, so planning does not stop them
            actions.append(
                (await env.container.create_action(
                    user_id=user, conn=await _conn(env, conn), exposed_tool="notion__create_page",
                    spec=env.container.catalog.app("notion").tools["create_page"],
                    args={"title": f"t{i}", "allow_async": False}, request_message_id=f"m-{i}", conversation_id=None,
                )).id
            )  # fmt: skip
        for action in actions[:20]:
            assert (await env.container.approve_action(ctx(user), action)).status == "done"
        with pytest.raises(WriteLimitReached) as err:
            await env.container.approve_action(ctx(user), actions[20])
        assert 1 <= err.value.extra["retry_after"] <= 120  # seconds to IST midnight, from 23:59
        assert (
            await row(env, actions[20])
        ).status == "pending"  # not run, still decidable tomorrow (until it expires)
        assert env.server.calls == {"create_page": 20}
        # a plain failure gives its slot back: 20 done, so nothing frees up here, but the next IST day starts at zero
        env.clock.advance(minutes=2)
        assert await env.container.call_tool._counter.used_today(user) == 0  # type: ignore[attr-defined]


class _AllowAll:
    async def take(self, bucket: str, key: str):  # type: ignore[no-untyped-def]
        from connector.platform.records import RateDecision

        return RateDecision(True)


async def _conn(env: McpEnv, conn_id: UUID):  # type: ignore[no-untyped-def]
    async with SqlUnitOfWork(env.engine) as uow:
        rec = await uow.connections.get(conn_id)
        assert rec is not None
        return rec


async def test_a_failing_write_is_failed_with_a_code_and_gives_its_slot_back(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        user, _ = await ready(env)
        action = await plan(env, user, tool="notion__create_broken")
        view = await env.container.approve_action(ctx(user), action)
        assert (
            view.status == "failed" and view.error_code == "TOOL_ERROR" and view.result_url is None
        )
        assert env.server.calls == {"create_broken": 1}
        async with SqlUnitOfWork(
            env.engine
        ) as uow:  # a plain failure does not count against the day
            assert await uow.actions.writes_since(user, env.clock.now() - timedelta(days=1)) == 0
        assert await env.container.call_tool._counter.used_today(user) == 0  # type: ignore[attr-defined]


async def test_a_timeout_after_the_request_was_sent_is_outcome_unknown_and_is_never_retried(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box, MCP_CALL_TIMEOUT_S=1.0) as env:
        user, _ = await ready(env)
        action = await plan(env, user, tool="notion__create_slow")
        view = await env.container.approve_action(ctx(user), action)
        assert view.status == "failed" and view.error_code == "OUTCOME_UNKNOWN"
        assert env.server.calls == {"create_slow": 1}
        async with SqlUnitOfWork(env.engine) as uow:  # it may have happened, so it counts
            assert await uow.actions.writes_since(user, env.clock.now() - timedelta(days=1)) == 1
        assert env.server.calls == {"create_slow": 1}  # and nothing sent it a second time


async def test_a_401_before_sending_refreshes_the_token_and_makes_one_call(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        user, _ = await ready(env)
        action = await plan(env, user)
        env.server.fail_next = [HttpFailure(401)]
        view = await env.container.approve_action(ctx(user), action)
        assert view.status == "done" and env.server.calls == {"create_page": 1}
        assert len(env.tokens.refreshes) == 1  # one forced refresh


async def test_the_write_headers_are_sent_only_for_the_approved_call(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        user, _ = await ready(env, "github")  # the github-like app keeps GitHub's real header rules
        tool = "github__create_page"
        await env.tool_names(user)
        action = await plan(env, user, tool=tool)
        await env.call(user, "github__search", {"query": "x"})  # a read call after planning
        assert {h.get("x-mcp-readonly") for h in env.server.requests_seen} == {
            "true"
        }  # listing, planning, reads: read-only
        before = len(env.server.requests_seen)
        assert (await env.container.approve_action(ctx(user), action)).status == "done"
        approved = env.server.requests_seen[before:]
        assert approved and {h.get("x-mcp-readonly") for h in approved} == {"false"}
        assert {h.get("x-mcp-tools") for h in approved} == {
            "create_page"
        }  # only the one write tool
        assert {h.get("x-mcp-toolsets") for h in approved} == {"repos,issues"}  # unchanged
        await env.call(user, "github__search", {"query": "again"})
        assert (
            env.server.requests_seen[-1].get("x-mcp-readonly") == "true"
        )  # reads are read-only again


async def test_a_second_write_for_the_same_message_is_refused_with_the_first_ones_id(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        user, _ = await ready(env)
        first = await plan(env, user, message="m-1")
        r = await env.call(
            user, "notion__create_page", {"title": "Another"}, request_message_id="m-1"
        )
        assert r.status_code == 409 and r.json()["code"] == "ACTION_ALREADY_PENDING"
        assert r.json()["action_id"] == str(first)
        await plan(env, user, message="m-2")  # another message is fine
        with pytest.raises(ActionAlreadyPending):
            await env.container.create_action(
                user_id=user, conn=await _conn(env, (await row(env, first)).connection_id), exposed_tool="notion__create_page",
                spec=env.container.catalog.app("notion").tools["create_page"], args={"title": "x"},
                request_message_id="m-1", conversation_id=None,
            )  # fmt: skip
        assert env.server.calls == {}


async def test_a_schema_change_between_planning_and_approval_makes_the_action_stale(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        user, conn = await ready(env)
        action = await plan(env, user)
        changed = {
            "type": "object",
            "properties": {"title": {"type": "string"}, "workspace": {"type": "string"}},
            "required": ["title", "workspace"],
        }
        await env.cache.set_remote_tools(
            conn, "test-catalog", [RemoteTool("create_page", "x", changed)]
        )
        with pytest.raises(ActionStale):
            await env.container.approve_action(ctx(user), action)
        assert env.server.calls == {} and (await row(env, action)).status == "pending"


async def test_a_deleted_user_cannot_approve(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    from connector.platform.errors import AccountDeleted

    async with mcp_env(app_engine, valkey_box) as env:
        user, _ = await ready(env)
        action = await plan(env, user)
        async with SqlUnitOfWork(
            env.engine
        ) as uow:  # the tombstone alone (the purge also removes the action)
            await uow.deleted_users.tombstone(user, "e-del", env.clock.now())
            await uow.commit()
        await env.container.deleted_users.mark_deleted(user)
        with pytest.raises(AccountDeleted):
            await env.container.approve_action(ctx(user), action)
        assert env.server.calls == {}


async def test_a_connection_that_needs_reauth_cannot_run_the_action(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        user, conn = await ready(env)
        action = await plan(env, user)
        await env.container.token_service.mark_needs_reauth(await _conn(env, conn), "test")
        with pytest.raises(NeedsReauth):
            await env.container.approve_action(ctx(user), action)
        assert (
            env.server.calls == {}
            and ActionStatus((await row(env, action)).status) is ActionStatus.PENDING
        )
