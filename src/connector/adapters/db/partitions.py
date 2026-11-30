"""tool_calls partition management (LLD D4). The job that calls these comes in Phase 7.

Both functions call SECURITY DEFINER SQL functions (migration 0003), so the runtime role needs no DDL rights.
"""

from datetime import UTC, datetime

import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncConnection


def _shift_months(moment: datetime, months: int) -> datetime:
    index = moment.year * 12 + (moment.month - 1) - months
    return moment.replace(
        year=index // 12, month=index % 12 + 1, day=1, hour=0, minute=0, second=0, microsecond=0
    )


async def ensure_partitions(conn: AsyncConnection, months_ahead: int) -> int:
    """Create the monthly partitions for the current UTC month and `months_ahead` more. Idempotent; returns
    how many were created."""
    res = await conn.execute(
        sa.text("SELECT connector_ensure_tool_call_partitions(:n)"), {"n": months_ahead}
    )
    return int(res.scalar_one())


async def drop_older_than(conn: AsyncConnection, months: int, now: datetime) -> list[str]:
    """Drop whole monthly partitions that ended on or before the first day of the month `months` months
    before `now` (UTC). With months=3 in mid-December the cutoff is 1 September: August and earlier go; September onwards stays.
    Returns the dropped partition names."""
    if months < 1:
        raise ValueError("months must be at least 1")
    cutoff = _shift_months(now.astimezone(UTC), months)
    res = await conn.execute(
        sa.text("SELECT connector_drop_tool_call_partitions(:cutoff)"), {"cutoff": cutoff}
    )
    return list(res.scalar_one())
