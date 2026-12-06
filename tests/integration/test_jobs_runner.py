"""The job runner and scheduler on the throwaway Postgres, with a frozen clock."""

import asyncio
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
import sqlalchemy as sa
import structlog
from sqlalchemy.ext.asyncio import AsyncEngine

from connector.jobs.handlers import JobContext
from connector.jobs.runner import JobRunner, backoff_seconds
from connector.jobs.scheduler import Recurring, Scheduler, slot_start
from connector.platform.db import tables
from connector.platform.db.uow import SqlUnitOfWork
from tests.fakes.ports import FakeCipher
from tests.support.clock import FrozenClock

START = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)


def uow_factory(engine: AsyncEngine):  # type: ignore[no-untyped-def]
    return lambda: SqlUnitOfWork(engine)


async def enqueue(
    engine: AsyncEngine, kind: str, n: int = 1, *, max_attempts: int = 10, at: datetime = START
) -> None:
    async with SqlUnitOfWork(engine) as uow:
        for i in range(n):
            await uow.jobs.enqueue(
                kind, {"i": i}, at, dedupe_key=f"{kind}:{i}", max_attempts=max_attempts
            )
        await uow.commit()


async def job_rows(engine: AsyncEngine, kind: str):  # type: ignore[no-untyped-def]
    async with engine.connect() as c:
        return (
            await c.execute(
                sa.select(tables.jobs).where(tables.jobs.c.kind == kind).order_by(tables.jobs.c.id)
            )
        ).all()


def runner(engine: AsyncEngine, clock: FrozenClock, kind: str, handler, **kw):  # type: ignore[no-untyped-def]
    return JobRunner(uow_factory(engine), clock, FakeCipher(), {kind: handler}, **kw)


def test_backoff_doubles_from_one_minute_and_caps_at_six_hours() -> None:
    assert [backoff_seconds(n) for n in range(1, 6)] == [60, 120, 240, 480, 960]
    assert (
        backoff_seconds(9) == 15360
        and backoff_seconds(10) == 6 * 3600
        and backoff_seconds(40) == 6 * 3600
    )
    assert backoff_seconds(0) == 60


async def test_a_job_runs_once_and_is_done(app_engine: AsyncEngine) -> None:
    kind, ran = f"k{uuid4().hex[:8]}", []
    clock = FrozenClock(START)

    async def handler(ctx: JobContext) -> None:
        ran.append(ctx.job.id)
        await ctx.uow.outbox.add(  # the handler's own writes commit together with the job's completion
            __import__("connector.platform.records", fromlist=["OutboxRecord"]).OutboxRecord(
                "t", "u", "e", b"x"
            )
        )

    await enqueue(app_engine, kind)
    r = runner(app_engine, clock, kind, handler)
    assert await r.run_once() == 1 and await r.run_once() == 0
    assert len(ran) == 1
    (row,) = await job_rows(app_engine, kind)
    assert row.status == "done" and row.attempts == 1 and row.locked_until is None


async def test_two_runners_never_run_the_same_job(app_engine: AsyncEngine) -> None:
    kind, ran = f"k{uuid4().hex[:8]}", []
    clock = FrozenClock(START)

    async def handler(ctx: JobContext) -> None:
        ran.append(ctx.job.id)
        await asyncio.sleep(0.05)

    await enqueue(app_engine, kind, 12)
    a = runner(app_engine, clock, kind, handler, batch=3)
    b = runner(app_engine, clock, kind, handler, batch=3)
    for _ in range(4):
        await asyncio.gather(a.run_once(), b.run_once())
    assert len(ran) == 12 and len(set(ran)) == 12
    assert {r.status for r in await job_rows(app_engine, kind)} == {"done"}


async def test_a_failing_job_backs_off_and_goes_dead_after_max_attempts(
    app_engine: AsyncEngine,
) -> None:
    kind, calls = f"k{uuid4().hex[:8]}", []
    clock = FrozenClock(START)

    async def handler(ctx: JobContext) -> None:
        calls.append(clock.now())
        raise RuntimeError("secret-token-123 failed")

    await enqueue(app_engine, kind, max_attempts=3)
    r = runner(app_engine, clock, kind, handler)
    with structlog.testing.capture_logs() as logs:
        assert await r.run_once() == 1  # attempt 1 fails: wait 60 s
        (row,) = await job_rows(app_engine, kind)
        assert (
            row.status == "queued"
            and row.run_at == START + timedelta(seconds=60)
            and row.attempts == 1
        )
        clock.advance(seconds=59)
        assert await r.run_once() == 0  # not due yet
        clock.advance(seconds=1)
        assert await r.run_once() == 1  # attempt 2 fails: wait 120 s
        (row,) = await job_rows(app_engine, kind)
        assert row.run_at == clock.now() + timedelta(seconds=120) and row.attempts == 2
        clock.advance(seconds=120)
        assert await r.run_once() == 1  # attempt 3 fails: dead
    (row,) = await job_rows(app_engine, kind)
    assert row.status == "dead" and row.attempts == 3 and row.locked_until is None
    assert row.last_error.startswith("RuntimeError")
    clock.advance(days=30)
    assert await r.run_once() == 0 and len(calls) == 3  # a dead job never runs again
    assert [e["event"] for e in logs].count("job_dead") == 1 and [e["event"] for e in logs].count(
        "job_failed"
    ) == 2


async def test_a_runner_leaves_jobs_it_has_no_handler_for_alone(app_engine: AsyncEngine) -> None:
    kind = f"k{uuid4().hex[:8]}"
    await enqueue(app_engine, kind)
    r = JobRunner(uow_factory(app_engine), FrozenClock(START), FakeCipher(), {})
    assert await r.run_once() == 0
    (row,) = await job_rows(app_engine, kind)
    assert (
        row.status == "queued" and row.attempts == 0
    )  # a worker from an older release does not burn attempts


async def test_a_crashed_workers_job_is_reclaimed_when_its_lease_ends(
    app_engine: AsyncEngine,
) -> None:
    kind, ran = f"k{uuid4().hex[:8]}", []
    clock = FrozenClock(START)

    async def handler(ctx: JobContext) -> None:
        ran.append(ctx.job.attempts)

    await enqueue(app_engine, kind)
    async with SqlUnitOfWork(app_engine) as uow:  # a worker claims it, then dies before running it
        assert len(await uow.jobs.claim(5, clock.now(), 120, [kind])) == 1
        await uow.commit()
    r = runner(app_engine, clock, kind, handler, lease_seconds=120)
    clock.advance(seconds=60)
    assert await r.run_once() == 0  # the lease still holds
    clock.advance(seconds=61)
    assert await r.run_once() == 1 and ran == [2]  # re-claimed: second attempt


async def test_the_runner_loop_stops_on_the_event(app_engine: AsyncEngine) -> None:
    kind = f"k{uuid4().hex[:8]}"
    done = asyncio.Event()

    async def handler(ctx: JobContext) -> None:
        done.set()

    await enqueue(app_engine, kind)
    stop = asyncio.Event()
    r = runner(app_engine, FrozenClock(START), kind, handler, poll_seconds=0.05)
    task = asyncio.create_task(r.run(stop))
    await asyncio.wait_for(done.wait(), 5)
    stop.set()
    await asyncio.wait_for(task, 5)


async def test_the_scheduler_enqueues_each_slot_once(app_engine: AsyncEngine) -> None:
    kind = f"k{uuid4().hex[:8]}"
    clock = FrozenClock(START)
    s1 = Scheduler(uow_factory(app_engine), clock, [Recurring(kind, every=timedelta(minutes=5))])
    s2 = Scheduler(
        uow_factory(app_engine), clock, [Recurring(kind, every=timedelta(minutes=5))]
    )  # a second replica
    assert await s1.tick() == 1
    assert await s1.tick() == 0 and await s2.tick() == 0
    both = await asyncio.gather(
        *(
            Scheduler(
                uow_factory(app_engine), clock, [Recurring(kind, every=timedelta(minutes=5))]
            ).tick()
            for _ in range(4)
        )
    )
    assert sum(both) == 0
    clock.advance(minutes=5)
    assert await s2.tick() == 1  # the next slot
    assert len(await job_rows(app_engine, kind)) == 2


def test_slot_starts() -> None:
    every5 = Recurring("x", every=timedelta(minutes=5))
    assert slot_start(every5, datetime(2026, 12, 1, 12, 7, 33, tzinfo=UTC)) == datetime(
        2026, 12, 1, 12, 5, tzinfo=UTC
    )
    daily = Recurring("x", daily_at="02:10 IST")  # 20:40 UTC the day before
    assert slot_start(daily, datetime(2026, 12, 1, 12, 0, tzinfo=UTC)) == datetime(
        2026, 11, 30, 20, 40, tzinfo=UTC
    )
    assert slot_start(daily, datetime(2026, 12, 1, 21, 0, tzinfo=UTC)) == datetime(
        2026, 12, 1, 20, 40, tzinfo=UTC
    )
    with pytest.raises(ValueError):
        Recurring("x")
    with pytest.raises(ValueError):
        Recurring("x", every=timedelta(minutes=1), daily_at="01:00 IST")
    with pytest.raises(ValueError):
        slot_start(Recurring("x", daily_at="01:00 UTC"), START)
    with pytest.raises(ValueError):
        slot_start(every5, datetime(2026, 12, 1))


async def test_the_heartbeat_handler_is_a_registered_no_op(app_engine: AsyncEngine) -> None:
    from connector.jobs.handlers import load_all

    handlers = load_all()
    assert {"heartbeat", "revoke"} <= set(handlers)
    clock = FrozenClock(START)
    await enqueue(app_engine, "heartbeat")
    r = JobRunner(
        uow_factory(app_engine), clock, FakeCipher(), {"heartbeat": handlers["heartbeat"]}
    )
    assert await r.run_once() == 1
    assert (await job_rows(app_engine, "heartbeat"))[0].status == "done"
