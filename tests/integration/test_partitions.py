from datetime import UTC, datetime
from uuid import uuid4

import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncEngine

from connector.platform.db import partitions
from connector.platform.db.tables import tool_calls


async def names(engine: AsyncEngine) -> list[str]:
    async with engine.connect() as c:
        rows = await c.execute(
            sa.text(
                "SELECT c.relname FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid "
                "WHERE i.inhparent = 'public.tool_calls'::regclass ORDER BY 1"
            )
        )
        return [r[0] for r in rows]


def month_name(year: int, month: int) -> str:
    return f"tool_calls_y{year}m{month:02d}"


async def test_ensure_is_idempotent_and_runs_as_the_runtime_role(app_engine: AsyncEngine) -> None:
    before = await names(app_engine)
    async with app_engine.begin() as c:
        assert await partitions.ensure_partitions(c, 3) == 0  # the migration already made them
    async with app_engine.begin() as c:
        assert await partitions.ensure_partitions(c, 5) == 2  # two more months
    async with app_engine.begin() as c:
        assert await partitions.ensure_partitions(c, 5) == 0
    after = await names(app_engine)
    assert len(after) == len(before) + 2 and after[: len(before)] == before


async def test_rows_land_in_the_partition_of_their_month(
    app_engine: AsyncEngine, migrator_engine: AsyncEngine
) -> None:
    now = datetime.now(UTC)
    row = {
        "id": uuid4(),
        "at": now,
        "app_id": "github",
        "tool": "t",
        "risk": "read",
        "status": "ok",
        "latency_ms": 1,
    }
    async with app_engine.begin() as c:
        await c.execute(sa.insert(tool_calls).values(**row))
    async with migrator_engine.connect() as c:
        where = (
            await c.execute(
                sa.text("SELECT tableoid::regclass::text FROM tool_calls WHERE id = :i"),
                {"i": row["id"]},
            )
        ).scalar_one()
    assert where == month_name(now.year, now.month)


async def test_drop_older_than_drops_only_whole_old_months(
    app_engine: AsyncEngine, migrator_engine: AsyncEngine
) -> None:
    # Old months are created by the superuser-owned migrator (the function only creates from the current month).
    async with migrator_engine.begin() as c:
        for year, month in ((2025, 6), (2025, 7), (2025, 8), (2025, 9)):
            start = datetime(year, month, 1, tzinfo=UTC)
            end = datetime(year + (month == 12), month % 12 + 1, 1, tzinfo=UTC)
            await c.execute(
                sa.text(
                    f"CREATE TABLE {month_name(year, month)} PARTITION OF tool_calls "
                    f"FOR VALUES FROM ('{start.isoformat()}') TO ('{end.isoformat()}')"
                )
            )
        await c.execute(
            sa.insert(tool_calls).values(
                id=uuid4(),
                at=datetime(2025, 9, 15, tzinfo=UTC),
                app_id="github",
                tool="t",
                risk="read",
                status="ok",
                latency_ms=1,
            )  # fmt: skip
        )
    current = await names(app_engine)

    # mid-October 2025 with 3 months of retention: cutoff is 1 July, so June goes and July onwards stays
    async with app_engine.begin() as c:
        dropped = await partitions.drop_older_than(c, 3, datetime(2025, 10, 15, tzinfo=UTC))
    assert dropped == [month_name(2025, 6)]
    after = await names(app_engine)
    assert set(after) == set(current) - {month_name(2025, 6)}

    async with app_engine.begin() as c:
        again = await partitions.drop_older_than(c, 3, datetime(2025, 10, 15, tzinfo=UTC))
    assert again == []  # nothing left to drop

    # a month that is not yet whole is never dropped: with the cutoff mid-way through September, only June..July go
    async with app_engine.begin() as c:
        dropped = await partitions.drop_older_than(c, 1, datetime(2025, 10, 31, 23, 59, tzinfo=UTC))
    assert dropped == [month_name(2025, 7), month_name(2025, 8)]  # cutoff 1 Sep: August ends on it
    remaining = await names(app_engine)
    assert month_name(2025, 9) in remaining
    # the current month and future months are untouched even with a tiny retention
    now = datetime.now(UTC)
    assert month_name(now.year, now.month) in remaining
    async with app_engine.connect() as c:
        kept = (
            await c.execute(sa.text("SELECT count(*) FROM tool_calls WHERE at < '2025-10-01'"))
        ).scalar_one()
    assert kept == 1  # the September row is still there


async def test_drop_with_a_bad_retention_is_refused(app_engine: AsyncEngine) -> None:
    import pytest

    async with app_engine.begin() as c:
        with pytest.raises(ValueError):
            await partitions.drop_older_than(c, 0, datetime.now(UTC))
