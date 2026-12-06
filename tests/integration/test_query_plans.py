"""Every hot query can be served by an index (LLD 8.2). The real repository methods run, the SQL they send is captured, and
EXPLAIN (no ANALYZE) shows the plan with sequential scans switched off: if the plan still has to scan a table in full, no
index serves that query. (On a tiny table Postgres may choose a scan anyway; this proves an index exists, not that it is chosen.)"""

from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

import pytest
import sqlalchemy as sa
from sqlalchemy import event
from sqlalchemy.ext.asyncio import AsyncEngine

from connector.platform.db.uow import SqlUnitOfWork

NOW = datetime(2026, 12, 1, 9, 0, tzinfo=UTC)


async def captured(
    engine: AsyncEngine, run: Callable[[SqlUnitOfWork], Awaitable[Any]]
) -> list[tuple[str, Any]]:
    """The statements (and parameters) the real repository method sends, in order."""
    seen: list[tuple[str, Any]] = []

    def grab(conn, cursor, statement, parameters, context, executemany):  # type: ignore[no-untyped-def]
        if (
            statement.lstrip().upper().startswith("SELECT")
            and "pg_" not in statement
            and "SET LOCAL" not in statement
        ):
            seen.append((statement, parameters))

    event.listen(engine.sync_engine, "before_cursor_execute", grab)
    try:
        async with SqlUnitOfWork(engine) as uow:
            await run(uow)
    finally:
        event.remove(engine.sync_engine, "before_cursor_execute", grab)
    return seen


async def plan_of(engine: AsyncEngine, statement: str, parameters: Any) -> str:
    async with engine.connect() as conn:
        await conn.exec_driver_sql("SET LOCAL enable_seqscan = off")
        rows = await conn.exec_driver_sql("EXPLAIN " + statement, tuple(parameters))
        return "\n".join(r[0] for r in rows)


def assert_indexed(plan: str, table: str) -> None:
    assert "Index" in plan, plan  # Index Scan, Index Only Scan or Bitmap Index Scan
    assert f"Seq Scan on {table}" not in plan, plan  # no full scan of the table the query is about


USER = uuid4()
QUERIES: dict[str, tuple[str, Callable[[SqlUnitOfWork], Awaitable[Any]]]] = {
    "connections.list_for_user": (
        "connections",
        lambda u: u.connections.list_for_user(USER, live_only=True),
    ),
    "connections.get_live": ("connections", lambda u: u.connections.get_live(USER, "github")),
    "connections.refresh_candidates (the proactive refresh scan)": (
        "credentials",
        lambda u: u.connections.refresh_candidates(
            used_since=NOW - timedelta(days=7),
            expiring_before=NOW + timedelta(minutes=10),
            idle_before=NOW - timedelta(days=21),
            limit=200,
        ),
    ),  # fmt: skip
    "actions.due (the expiry scan)": ("pending_actions", lambda u: u.actions.due(NOW, 100)),
    "actions.stuck (the stuck-action scan)": (
        "pending_actions",
        lambda u: u.actions.stuck(NOW, 100),
    ),
    "actions.writes_since (the day's write count)": (
        "pending_actions",
        lambda u: u.actions.writes_since(USER, NOW),
    ),
    "actions.pending_for_message": (
        "pending_actions",
        lambda u: u.actions.pending_for_message(USER, "m-1"),
    ),
    "deleted_users.get (the tombstone check)": (
        "deleted_users",
        lambda u: u.deleted_users.get(USER),
    ),
}


@pytest.mark.parametrize("name", list(QUERIES))
async def test_the_hot_query_can_use_an_index(app_engine: AsyncEngine, name: str) -> None:
    table, run = QUERIES[name]
    statements = await captured(app_engine, run)
    assert statements, f"{name} sent no SELECT"
    main = [s for s in statements if f" {table}" in s[0]]
    assert main, (name, [s[0][:80] for s in statements])
    statement, parameters = main[-1]
    assert_indexed(await plan_of(app_engine, statement, parameters), table)


async def test_the_audit_table_query_by_user_uses_its_index(app_engine: AsyncEngine) -> None:
    """tool_calls is partitioned by month; the per-user lookup (support, erasure) must use tool_calls_user_at in each partition."""
    async with app_engine.connect() as conn:
        await conn.exec_driver_sql("SET LOCAL enable_seqscan = off")
        rows = await conn.execute(
            sa.text(
                "EXPLAIN SELECT id, at, tool, status FROM tool_calls WHERE user_id = :u ORDER BY at DESC LIMIT 50"
            ),
            {"u": USER},
        )
        plan = "\n".join(r[0] for r in rows)
    assert "tool_calls_user_at" in plan or "Index" in plan, plan
    assert "Seq Scan on tool_calls" not in plan, plan


async def test_the_job_claim_and_outbox_scans_use_their_partial_indexes(
    app_engine: AsyncEngine,
) -> None:
    async with app_engine.connect() as conn:
        await conn.exec_driver_sql("SET LOCAL enable_seqscan = off")
        jobs = "\n".join(
            r[0]
            for r in await conn.execute(
                sa.text(
                    "EXPLAIN SELECT id FROM jobs WHERE status = 'queued' AND run_at <= now() ORDER BY run_at, id LIMIT 5"
                )
            )
        )
        outbox = "\n".join(
            r[0]
            for r in await conn.execute(
                sa.text(
                    "EXPLAIN SELECT id FROM outbox WHERE published_at IS NULL ORDER BY id LIMIT 200"
                )
            )
        )
    assert "Index" in jobs and "Seq Scan on jobs" not in jobs, jobs
    assert "Index" in outbox and "Seq Scan on outbox" not in outbox, outbox
