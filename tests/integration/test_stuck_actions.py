"""An approved action whose process died (P10-fix1): the `stuck_actions` job tells "never sent" from "may have been sent"."""

import json
from datetime import timedelta
from uuid import UUID, uuid4

import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncEngine

from connector.platform.context import RequestContext
from connector.platform.db import tables
from connector.platform.db.uow import SqlUnitOfWork
from connector.platform.limits import PlanLimits
from tests.support import infra
from tests.support.mcp_env import McpEnv, mcp_env

PRO = PlanLimits(5, 20)


async def planned(env: McpEnv, message: str) -> tuple[UUID, UUID]:
    env.entitlements.limits = PRO
    user = uuid4()
    await env.add_connection(user, "notion")
    await env.tool_names(user)
    r = await env.call(user, "notion__create_page", {"title": "Plan"}, request_message_id=message)
    assert r.status_code == 200, r.text
    return user, UUID(r.json()["action_id"])


async def die_after_approval(
    env: McpEnv, user: UUID, action: UUID, *, minutes_ago: float, call_started: bool
) -> None:
    """What a crash leaves behind: approved, a slot taken, no outcome (and maybe a call_started_at)."""
    await env.container.call_tool._counter.reserve(user, 20)  # type: ignore[attr-defined]
    decided = env.clock.now() - timedelta(minutes=minutes_ago)
    async with env.engine.begin() as c:
        await c.execute(
            sa.update(tables.pending_actions)
            .where(tables.pending_actions.c.id == action)
            .values(
                status="approved",
                decided_at=decided,
                call_started_at=decided if call_started else None,
            )
        )


async def row(env: McpEnv, action: UUID) -> sa.Row:  # type: ignore[type-arg]
    async with env.engine.connect() as c:
        return (
            await c.execute(
                sa.select(tables.pending_actions).where(tables.pending_actions.c.id == action)
            )
        ).one()


async def events_for(env: McpEnv, action: UUID) -> list[str]:
    async with env.engine.connect() as c:
        rows = await c.execute(
            sa.select(tables.outbox).where(tables.outbox.c.event_type == "connector.action.decided")
        )
    return [
        json.loads(bytes(r.payload))["status"]
        for r in rows
        if json.loads(bytes(r.payload))["action_id"] == str(action)
    ]


async def test_an_approval_marks_the_call_as_started_before_it_sends(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        user, action = await planned(env, "m-1")
        assert (await row(env, action)).call_started_at is None  # nothing started while pending
        await env.container.approve_action(RequestContext("c", user), action)
        stored = await row(env, action)
        assert stored.status == "done" and stored.call_started_at is not None
        assert (
            stored.call_started_at >= stored.decided_at
        )  # set after the approval, before the request


async def test_a_crash_before_the_request_is_not_run_and_gives_its_slot_back(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        user, action = await planned(env, "m-2")
        await die_after_approval(env, user, action, minutes_ago=3, call_started=False)
        counter = env.container.call_tool._counter  # type: ignore[attr-defined]
        assert await counter.used_today(user) == 1
        result = await env.container.job_deps.stuck_actions()  # type: ignore[misc]
        assert (result.not_run, result.unknown) == (1, 0)
        stored = await row(env, action)
        assert stored.status == "failed" and stored.error_code == "NOT_RUN"
        assert env.server.calls == {}  # it never reached the app
        assert await counter.used_today(user) == 0  # not a write: the slot is back
        async with SqlUnitOfWork(env.engine) as uow:
            assert await uow.actions.writes_since(user, env.clock.now() - timedelta(days=1)) == 0
        assert "failed" in await events_for(env, action)


async def test_a_crash_after_the_request_may_have_left_is_outcome_unknown_and_stays_counted(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        user, action = await planned(env, "m-3")
        await die_after_approval(env, user, action, minutes_ago=3, call_started=True)
        counter = env.container.call_tool._counter  # type: ignore[attr-defined]
        result = await env.container.job_deps.stuck_actions()  # type: ignore[misc]
        assert (result.not_run, result.unknown) == (0, 1)
        stored = await row(env, action)
        assert stored.status == "failed" and stored.error_code == "OUTCOME_UNKNOWN"
        assert (
            await counter.used_today(user) == 1
        )  # counted, once (taken at approval, not again here)
        async with SqlUnitOfWork(env.engine) as uow:
            assert await uow.actions.writes_since(user, env.clock.now() - timedelta(days=1)) == 1
        assert await events_for(env, action) == ["failed"]


async def test_a_recent_approval_is_left_alone_and_a_second_run_finds_nothing(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        user, fresh = await planned(env, "m-4")
        await die_after_approval(
            env, user, fresh, minutes_ago=1, call_started=True
        )  # may still be running
        job = env.container.job_deps.stuck_actions
        await job()  # type: ignore[misc]
        assert (await row(env, fresh)).status == "approved"
        env.clock.advance(minutes=2)  # now it is 3 minutes old
        first = await job()  # type: ignore[misc]
        assert first.unknown >= 1 and (await row(env, fresh)).error_code == "OUTCOME_UNKNOWN"
        again = await job()  # type: ignore[misc]
        assert (again.not_run, again.unknown) == (0, 0)  # idempotent
        assert await events_for(env, fresh) == ["failed"]  # one event, not two
        async with SqlUnitOfWork(env.engine) as uow:
            assert (
                await uow.actions.writes_since(user, env.clock.now() - timedelta(days=1)) == 1
            )  # counted at most once
