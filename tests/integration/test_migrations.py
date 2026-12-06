"""Migrations on throwaway databases of the shared Postgres."""

from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from uuid import uuid4

import pytest
import sqlalchemy as sa
from sqlalchemy.exc import DBAPIError, IntegrityError, ProgrammingError
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from connector.platform.db import tables
from tests.support import infra

NOW = datetime(2026, 12, 1, 9, 0, tzinfo=UTC)
ALL_TABLES = {
    "oauth_clients", "connections", "credentials", "connection_events", "processed_events",
    "outbox", "idempotency_keys", "jobs", "tool_calls", "alembic_version", "deleted_users", "pending_actions",
}  # fmt: skip


async def table_names(engine: AsyncEngine) -> set[str]:
    async with engine.connect() as c:
        rows = await c.execute(
            sa.text(
                "SELECT table_name FROM information_schema.tables WHERE table_schema = 'public' "
                "AND table_name NOT LIKE 'tool_calls_y%'"
            )
        )
        return {r[0] for r in rows}


async def test_upgrade_downgrade_upgrade(
    fresh_db: Callable[[], Awaitable[infra.TestDatabase]],
) -> None:
    db = await fresh_db()
    engine = create_async_engine(db.migrator_url)
    try:
        await infra.migrate(db.migrator_url)
        assert await table_names(engine) == ALL_TABLES
        await infra.migrate(db.migrator_url, "base", down=True)
        assert await table_names(engine) <= {"alembic_version"}
        async with engine.connect() as c:
            left = (
                await c.execute(
                    sa.text("SELECT count(*) FROM pg_type WHERE typname = 'conn_status'")
                )
            ).scalar_one()
            funcs = (
                await c.execute(
                    sa.text("SELECT count(*) FROM pg_proc WHERE proname LIKE 'connector_%'")
                )
            ).scalar_one()
        assert left == 0 and funcs == 0
        await infra.migrate(db.migrator_url)
        assert await table_names(engine) == ALL_TABLES
    finally:
        await engine.dispose()


def conn_values(
    user_id: object, app_id: str, status: str = "active", **over: object
) -> dict[str, object]:
    base: dict[str, object] = {
        "id": uuid4(), "user_id": user_id, "app_id": app_id, "status": status,
        "catalog_version": "v1", "created_at": NOW,
    }  # fmt: skip
    if status == "needs_reauth":
        base["needs_reauth_since"] = NOW
    if status == "revoked":
        base["revoked_at"] = NOW
    return {**base, **over}


async def test_one_live_connection_per_user_and_app(migrator_engine: AsyncEngine) -> None:
    user = uuid4()
    async with migrator_engine.begin() as c:
        await c.execute(
            sa.insert(tables.connections).values(**conn_values(user, "github", "revoked"))
        )
        await c.execute(
            sa.insert(tables.connections).values(**conn_values(user, "github"))
        )  # revoked + live: fine
        await c.execute(
            sa.insert(tables.connections).values(**conn_values(user, "notion"))
        )  # another app: fine
        await c.execute(
            sa.insert(tables.connections).values(**conn_values(uuid4(), "github"))
        )  # another user: fine
    with pytest.raises(IntegrityError, match="connections_one_live_per_app"):
        async with migrator_engine.begin() as c:
            await c.execute(
                sa.insert(tables.connections).values(**conn_values(user, "github", "needs_reauth"))
            )
    async with migrator_engine.begin() as c:  # revoking the live one frees the slot
        await c.execute(
            sa.update(tables.connections)
            .where(tables.connections.c.user_id == user, tables.connections.c.app_id == "github",
                   tables.connections.c.status == "active")
            .values(status="revoked", revoked_at=NOW)
        )  # fmt: skip
        await c.execute(sa.insert(tables.connections).values(**conn_values(user, "github")))


async def test_check_constraints(migrator_engine: AsyncEngine) -> None:
    user = uuid4()
    bad = [
        conn_values(
            user, "a1", "needs_reauth", needs_reauth_since=None
        ),  # needs_reauth without a timestamp
        conn_values(user, "a2", "active", needs_reauth_since=NOW),  # timestamp on an active row
        conn_values(user, "a3", "revoked", revoked_at=None),  # revoked without a timestamp
        conn_values(user, "a4", "active", revoked_at=NOW),  # timestamp on a live row
    ]
    for values in bad:
        with pytest.raises(IntegrityError, match="check"):
            async with migrator_engine.begin() as c:
                await c.execute(sa.insert(tables.connections).values(**values))
    with pytest.raises(IntegrityError):  # oauth_clients.source must be 'dcr'
        async with migrator_engine.begin() as c:
            await c.execute(
                sa.insert(tables.oauth_clients).values(
                    app_id="x",
                    client_id="c",
                    source="bogus",
                    auth_server_meta={},
                    registered_at=NOW,
                )
            )


async def test_tool_calls_are_insert_only_for_the_runtime_role(
    migrator_engine: AsyncEngine, app_engine: AsyncEngine
) -> None:
    user = uuid4()
    row = {
        "id": uuid4(), "at": datetime.now(UTC), "user_id": user, "app_id": "github", "tool": "github__x",
        "risk": "read", "status": "ok", "latency_ms": 5,
    }  # fmt: skip
    async with app_engine.begin() as c:
        await c.execute(sa.insert(tables.tool_calls).values(**row))
        got = (
            await c.execute(
                sa.select(tables.tool_calls.c.user_id).where(tables.tool_calls.c.id == row["id"])
            )
        ).scalar_one()
    assert got == user
    for stmt in (
        sa.update(tables.tool_calls).values(status="x"),
        sa.delete(tables.tool_calls),
    ):
        with pytest.raises(ProgrammingError, match="permission denied"):
            async with app_engine.begin() as c:
                await c.execute(stmt)
    with pytest.raises(DBAPIError, match="permission denied"):
        async with app_engine.begin() as c:
            await c.execute(sa.text("TRUNCATE tool_calls"))

    # the one allowed change: user_id -> NULL, through the SECURITY DEFINER function
    async with app_engine.begin() as c:
        n = (
            await c.execute(sa.text("SELECT connector_null_tool_call_user(:u, 1000)"), {"u": user})
        ).scalar_one()
    assert n == 1
    async with migrator_engine.connect() as c:
        row_now = (
            await c.execute(sa.select(tables.tool_calls).where(tables.tool_calls.c.id == row["id"]))
        ).one()
    assert row_now.user_id is None and row_now.tool == "github__x"


async def test_runtime_role_has_dml_but_no_ddl(app_engine: AsyncEngine) -> None:
    async with app_engine.begin() as c:
        await c.execute(sa.insert(tables.jobs).values(kind="x", run_at=NOW))
        await c.execute(sa.delete(tables.jobs).where(tables.jobs.c.kind == "x"))
    with pytest.raises(ProgrammingError, match="permission denied"):
        async with app_engine.begin() as c:
            await c.execute(sa.text("CREATE TABLE evil (x int)"))
    with pytest.raises(ProgrammingError, match="must be owner|permission denied"):
        async with app_engine.begin() as c:
            await c.execute(sa.text("ALTER TABLE connections ADD COLUMN evil int"))


async def test_three_future_partitions_exist(migrator_engine: AsyncEngine) -> None:
    async with migrator_engine.connect() as c:
        names = [
            r[0]
            for r in await c.execute(
                sa.text(
                    "SELECT c.relname FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid "
                    "WHERE i.inhparent = 'public.tool_calls'::regclass ORDER BY 1"
                )
            )
        ]
    now = datetime.now(UTC)
    expected = []
    for m in range(4):  # the current month and 3 more
        idx = now.year * 12 + (now.month - 1) + m
        expected.append(f"tool_calls_y{idx // 12}m{idx % 12 + 1:02d}")
    assert names == expected


async def test_tables_py_matches_the_live_schema(migrator_engine: AsyncEngine) -> None:
    async with migrator_engine.connect() as c:
        for table in tables.metadata.sorted_tables:
            rows = (
                await c.execute(
                    sa.text(
                        "SELECT column_name, is_nullable FROM information_schema.columns "
                        "WHERE table_schema = 'public' AND table_name = :t"
                    ),
                    {"t": table.name},
                )
            ).all()
            live = {r[0]: r[1] == "YES" for r in rows}
            assert set(live) == {col.name for col in table.columns}, table.name
            for col in table.columns:
                if not col.primary_key:
                    assert live[col.name] == bool(col.nullable), f"{table.name}.{col.name}"
            pk = (
                await c.execute(
                    sa.text(
                        "SELECT a.attname FROM pg_index i JOIN pg_attribute a ON a.attrelid = i.indrelid "
                        "AND a.attnum = ANY(i.indkey) WHERE i.indrelid = CAST(:t AS regclass) AND i.indisprimary"
                    ),
                    {"t": f"public.{table.name}"},
                )
            ).all()
            assert {r[0] for r in pk} == {c_.name for c_ in table.primary_key.columns}, table.name


def test_migrations_do_not_create_roles() -> None:
    for path in (infra.ROOT / "migrations" / "versions").glob("*.py"):
        assert "CREATE ROLE" not in path.read_text(encoding="utf-8").upper(), path
