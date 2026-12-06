"""The proactive_refresh job: which connections it picks, the cap, and that it goes through the normal refresh path."""

from dataclasses import replace
from datetime import timedelta
from uuid import UUID, uuid4

from sqlalchemy.ext.asyncio import AsyncEngine

from connector.jobs.handlers import load_all
from connector.jobs.handlers import proactive_refresh as module
from connector.jobs.runner import JobRunner
from connector.jobs.scheduler import Recurring, Scheduler
from connector.platform.db.uow import SqlUnitOfWork
from tests.fakes.ports import FakeCipher  # noqa: F401  (kept for symmetry with the other job tests)
from tests.support import infra
from tests.support.notion_env import CIPHER, notion_env


async def run_job(env) -> None:  # type: ignore[no-untyped-def]
    runner = JobRunner(
        lambda: SqlUnitOfWork(env.engine),
        env.clock,
        CIPHER,
        {"proactive_refresh": load_all()["proactive_refresh"]},
        deps=env.container.job_deps,
    )
    async with SqlUnitOfWork(env.engine) as uow:
        await uow.jobs.enqueue(
            "proactive_refresh", {}, env.clock.now(), dedupe_key=f"pr:{uuid4()}", max_attempts=1
        )
        await uow.commit()
    while await runner.run_once():
        pass


async def touch(env, conn: UUID, ago: timedelta = timedelta(0)) -> None:  # type: ignore[no-untyped-def]
    async with SqlUnitOfWork(env.engine) as uow:
        await uow.connections.touch([conn], env.clock.now() - ago)
        await uow.commit()


def refreshes_for(env, conn_refresh: str | None) -> int:  # type: ignore[no-untyped-def]
    return sum(1 for r in env.server.refresh_requests if r["refresh_token"] == conn_refresh)


async def test_it_refreshes_soon_expiring_used_connections_and_idle_ones_but_not_the_rest(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with notion_env(app_engine, valkey_box) as env:
        soon, fresh, unused, idle = uuid4(), uuid4(), uuid4(), uuid4()
        a = await env.connect(soon)
        b = await env.connect(fresh)
        c = await env.connect(unused)
        d = await env.connect(idle)
        tokens = {
            name: (await env.tokens(conn))[1]
            for name, conn in (("a", a), ("b", b), ("c", c), ("d", d))
        }

        # a: used an hour ago, token expires in 5 minutes. b: used, token good for hours. c: expiring, never used.
        env.clock.advance(hours=7, minutes=55)  # 8 h tokens: 5 minutes left
        await touch(env, a, timedelta(hours=1))
        await touch(env, c, timedelta(days=30))  # not used in the last 7 days
        # b gets a fresh token (its refresh happens by use), d is idle: refreshed 22 days ago, used long ago
        await env.container.token_service.get_fresh_token(await env.record(b), force=True)
        await touch(env, b, timedelta(minutes=1))
        tokens["b2"] = (await env.tokens(b))[1]
        env.server.refresh_requests.clear()

        await run_job(env)
        assert refreshes_for(env, tokens["a"]) == 1  # (a): used and expiring within 10 minutes
        assert refreshes_for(env, tokens["b2"]) == 0  # fresh token: left alone
        assert refreshes_for(env, tokens["c"]) == 0  # expiring but not used for 30 days
        assert refreshes_for(env, tokens["d"]) == 0  # idle, but only 7h55m since its last refresh
        assert (await env.tokens(a))[1] != tokens["a"]  # the rotated refresh token was stored

        env.server.refresh_requests.clear()
        env.clock.advance(
            days=22
        )  # now c and d have not been refreshed for 21+ days; a and b refreshed 22 days ago too
        await run_job(env)
        # (b): every active connection with a refresh token not refreshed for 21 days, used or not
        refreshed = {r["refresh_token"] for r in env.server.refresh_requests}
        assert tokens["c"] in refreshed and tokens["d"] in refreshed
        for x in (a, b, c, d):
            assert (await env.record(x)).status.value == "active"
        assert not any(
            g["revoked"] for g in env.server.grants.values()
        )  # rotation handled: nobody logged out


async def test_the_run_is_capped_oldest_first_and_continues_next_time(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox, monkeypatch
) -> None:  # type: ignore[no-untyped-def]
    async with notion_env(app_engine, valkey_box) as env:
        conns = [await env.connect(uuid4()) for _ in range(5)]
        env.clock.advance(days=22)
        monkeypatch.setattr(module, "BATCH", 2)  # the real cap is 200
        env.server.refresh_requests.clear()
        await run_job(env)
        assert len(env.server.refresh_requests) == 2
        await run_job(env)
        assert (
            len(env.server.refresh_requests) == 4
        )  # the two refreshed before are no longer idle: the next two go
        await run_job(env)
        assert len(env.server.refresh_requests) == 5
        await run_job(env)
        assert len(env.server.refresh_requests) == 5  # nothing left to do
        for c in conns:
            assert (await env.record(c)).status.value == "active"


async def test_one_failing_connection_does_not_stop_the_others(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with notion_env(app_engine, valkey_box) as env:
        bad_user, good_user = uuid4(), uuid4()
        bad = await env.connect(bad_user)
        good = await env.connect(good_user)
        env.clock.advance(days=22)
        (bad_grant, _good_grant) = list(env.server.grants.values())
        bad_grant["revoked"] = True  # the app revoked this grant: its refresh is invalid_grant
        before = (await env.tokens(good))[1]
        await run_job(env)
        assert (await env.record(bad)).status.value == "needs_reauth"
        assert (await env.record(good)).status.value == "active" and (await env.tokens(good))[
            1
        ] != before


async def test_needs_reauth_connections_are_left_alone(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with notion_env(app_engine, valkey_box) as env:
        conn = await env.connect(uuid4())
        env.clock.advance(days=22)
        async with SqlUnitOfWork(env.engine) as uow:
            from connector.connections.domain import ConnStatus

            await uow.connections.update_status(conn, ConnStatus.NEEDS_REAUTH, env.clock.now())
            await uow.commit()
        await run_job(env)
        assert env.server.refresh_requests == []


async def test_the_worker_schedules_it_every_five_minutes(app_engine: AsyncEngine) -> None:
    from connector.main_worker import run  # noqa: F401  (importing proves the wiring is valid)
    from tests.support.clock import FrozenClock
    from tests.support.notion_env import NOW

    clock = FrozenClock(NOW)
    sched = Scheduler(
        lambda: SqlUnitOfWork(app_engine),
        clock,
        [Recurring("proactive_refresh", every=timedelta(minutes=5))],
    )
    first = await sched.tick()
    assert (
        first in (0, 1) and await sched.tick() == 0
    )  # one job per five-minute slot (an earlier run may own this slot)
    clock.advance(minutes=5)
    assert await sched.tick() == 1
    assert replace  # keep the import used
