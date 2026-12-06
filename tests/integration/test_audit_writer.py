"""The audit writer: batches into tool_calls (insert-only), updates last_used_at, drops when full, flushes on stop."""

import asyncio
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncEngine

from connector.connections.domain import ConnStatus
from connector.platform.db import tables
from connector.platform.db.uow import SqlUnitOfWork
from connector.platform.observability import AUDIT_DROPPED
from connector.platform.records import ConnectionRecord, ToolCallRecord
from connector.tools.adapters.audit.batch_writer import AuditBatchWriter

NOW = datetime(2026, 12, 1, 9, 0, tzinfo=UTC)


def uow_factory(engine: AsyncEngine):  # type: ignore[no-untyped-def]
    return lambda: SqlUnitOfWork(engine)


def row(user, conn=None, at=NOW, status="ok", tool="notion__search") -> ToolCallRecord:  # type: ignore[no-untyped-def]
    return ToolCallRecord(
        uuid4(), at, user, conn, "notion", tool, "read", status, 12, 31, False, "m-1", "t-1"
    )


async def count(engine: AsyncEngine, user) -> int:  # type: ignore[no-untyped-def]
    async with engine.connect() as c:
        return int(
            (
                await c.execute(
                    sa.select(sa.func.count()).where(tables.tool_calls.c.user_id == user)
                )
            ).scalar_one()
        )


async def test_rows_arrive_in_batches_and_last_used_at_is_updated(app_engine: AsyncEngine) -> None:
    user, conn = uuid4(), uuid4()
    async with SqlUnitOfWork(app_engine) as uow:
        await uow.connections.insert(
            ConnectionRecord(conn, user, "notion", ConnStatus.ACTIVE, "v1", NOW)
        )
        await uow.commit()
    published: list[int] = []

    async def publisher(rows):  # type: ignore[no-untyped-def]
        published.append(len(rows))

    writer = AuditBatchWriter(uow_factory(app_engine), publisher, flush_every_s=0.2)
    await writer.start()
    for i in range(250):
        writer.record(row(user, conn, NOW + timedelta(seconds=i)))
    await writer.stop()  # flushes the rest
    assert await count(app_engine, user) == 250
    assert (
        sum(published) == 250 and max(published) <= 100 and len(published) >= 3
    )  # batches of at most 100 rows
    async with app_engine.connect() as c:
        last = (
            await c.execute(
                sa.select(tables.connections.c.last_used_at).where(tables.connections.c.id == conn)
            )
        ).scalar_one()
        stored = (
            await c.execute(
                sa.select(tables.tool_calls).where(tables.tool_calls.c.user_id == user).limit(1)
            )
        ).one()
    assert last == NOW + timedelta(seconds=249)  # the newest call per connection
    assert (stored.status, stored.risk, stored.app_id, stored.request_message_id) == (
        "ok",
        "read",
        "notion",
        "m-1",
    )
    assert not any(
        k in stored._fields for k in ("args", "content", "result", "arguments")
    )  # metadata only


async def test_a_flush_happens_within_about_a_second_without_a_full_batch(
    app_engine: AsyncEngine,
) -> None:
    user = uuid4()
    writer = AuditBatchWriter(uow_factory(app_engine), flush_every_s=0.3)
    await writer.start()
    try:
        writer.record(row(user))
        for _ in range(30):
            if await count(app_engine, user) == 1:
                break
            await asyncio.sleep(0.1)
        assert await count(app_engine, user) == 1
    finally:
        await writer.stop()


async def test_a_full_queue_drops_rows_and_counts_them(app_engine: AsyncEngine) -> None:
    user = uuid4()
    writer = AuditBatchWriter(
        uow_factory(app_engine), queue_size=5
    )  # not started: nothing drains the queue
    before = AUDIT_DROPPED._value.get()
    for _ in range(8):
        writer.record(row(user))  # never blocks, never raises
    assert writer.pending == 5 and AUDIT_DROPPED._value.get() == before + 3
    await writer.start()
    await writer.stop()
    assert (
        await count(app_engine, user) == 5
    )  # the five that fit are written; the three dropped are gone


async def test_shutdown_flushes_what_is_queued(app_engine: AsyncEngine) -> None:
    user = uuid4()
    writer = AuditBatchWriter(
        uow_factory(app_engine), flush_every_s=30
    )  # would not flush on its own for 30 s
    await writer.start()
    for _ in range(7):
        writer.record(row(user))
    await asyncio.sleep(0.05)
    await writer.stop()
    assert await count(app_engine, user) == 7 and writer.pending == 0


async def test_a_database_failure_loses_the_batch_but_not_the_service(
    app_engine: AsyncEngine,
) -> None:
    class Broken:
        async def __aenter__(self):  # type: ignore[no-untyped-def]
            raise RuntimeError("database down")

        async def __aexit__(self, *a):  # type: ignore[no-untyped-def]
            return None

    writer = AuditBatchWriter(lambda: Broken(), flush_every_s=0.1)  # type: ignore[arg-type, return-value]
    before = AUDIT_DROPPED._value.get()
    await writer.start()
    for _ in range(4):
        writer.record(row(uuid4()))
    await writer.stop()
    assert AUDIT_DROPPED._value.get() == before + 4  # counted, not raised


async def test_a_failing_publisher_does_not_affect_the_stored_rows(app_engine: AsyncEngine) -> None:
    user = uuid4()

    async def publisher(rows):  # type: ignore[no-untyped-def]
        raise RuntimeError("kafka down")

    writer = AuditBatchWriter(uow_factory(app_engine), publisher, flush_every_s=0.1)
    await writer.start()
    writer.record(row(user))
    await writer.stop()
    assert await count(app_engine, user) == 1
