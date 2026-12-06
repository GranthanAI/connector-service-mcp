"""Throwaway infrastructure for integration tests, on the SHARED dev services (never Testcontainers).

- Postgres: a database `conn_test_<8 hex>` owned by connector_migrator, migrated with Alembic, dropped WITH (FORCE).
- Valkey: key namespace `conn_test_<8 hex>:` on db 15, removed with SCAN in teardown.
- Kafka: a topic prefix `conn_test_<8 hex>.` (unused until Phase 3).
The roles connector_migrator and connector_app are created if missing, from deploy/sql/roles.sql.
"""

import asyncio
import re
import secrets
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlparse

import asyncpg
import redis.asyncio as redis_asyncio
from alembic import command
from alembic.config import Config

from connector.platform.settings import DEV_DATABASE_URL

ROOT = Path(__file__).resolve().parents[2]
ROLES_SQL = ROOT / "deploy" / "sql" / "roles.sql"
DB_PREFIX = "conn_test_"
STALE_AFTER_SECONDS = 3600
MIGRATOR_PASSWORD = "connector_migrator"  # development placeholders from roles.sql
APP_PASSWORD = "connector_app"
VALKEY_TEST_URL = "redis://127.0.0.1:6379/15"


def new_run_id() -> str:
    return secrets.token_hex(4)


@dataclass(frozen=True)
class PgServer:
    host: str
    port: int
    user: str
    password: str

    def dsn(self, user: str, password: str, database: str) -> str:
        return f"postgresql+asyncpg://{user}:{password}@{self.host}:{self.port}/{database}"


def pg_server() -> PgServer:
    """The shared Postgres, with the superuser credentials the dev DATABASE_URL carries."""
    parsed = urlparse(DEV_DATABASE_URL)
    return PgServer(parsed.hostname or "127.0.0.1", parsed.port or 5433, parsed.username or "postgres",
                    parsed.password or "")  # fmt: skip


@dataclass(frozen=True)
class TestDatabase:
    __test__ = False  # not a pytest class

    name: str
    server: PgServer

    @property
    def migrator_url(self) -> str:
        return self.server.dsn("connector_migrator", MIGRATOR_PASSWORD, self.name)

    @property
    def app_url(self) -> str:
        return self.server.dsn("connector_app", APP_PASSWORD, self.name)

    @property
    def superuser_url(self) -> str:
        return self.server.dsn(self.server.user, self.server.password, self.name)


async def _admin(server: PgServer) -> asyncpg.Connection:
    return await asyncpg.connect(
        host=server.host,
        port=server.port,
        user=server.user,
        password=server.password,
        database="postgres",
    )


def _roles_block() -> str:
    text = ROLES_SQL.read_text(encoding="utf-8")
    match = re.search(r"DO \$\$.*?\$\$;", text, re.S)
    if not match:
        raise RuntimeError("deploy/sql/roles.sql has no DO block")
    return match.group(0).removesuffix(";")


async def ensure_roles(server: PgServer) -> None:
    """connector_migrator and connector_app, idempotently, from roles.sql."""
    conn = await _admin(server)
    try:
        await conn.execute(_roles_block())
    except asyncpg.exceptions.DuplicateObjectError:
        pass  # two sessions raced to create the same role
    finally:
        await conn.close()


async def create_database(server: PgServer, run_id: str) -> TestDatabase:
    await ensure_roles(server)
    name = f"{DB_PREFIX}{run_id}"
    conn = await _admin(server)
    try:
        await conn.execute(f'CREATE DATABASE "{name}" OWNER connector_migrator')
        await conn.execute(f'GRANT CONNECT ON DATABASE "{name}" TO connector_app')
    finally:
        await conn.close()
    return TestDatabase(name, server)


async def drop_database(db: TestDatabase) -> None:
    """Never raises: a failed cleanup must not fail a test (stale databases are swept at the next start)."""
    try:
        conn = await _admin(db.server)
        try:
            await conn.execute(f'DROP DATABASE IF EXISTS "{db.name}" WITH (FORCE)')
        finally:
            await conn.close()
    except Exception:
        pass


async def drop_stale_databases(server: PgServer) -> list[str]:
    """Drop conn_test_* databases older than an hour (left by interrupted runs)."""
    conn = await _admin(server)
    dropped: list[str] = []
    try:
        rows = await conn.fetch(
            "SELECT datname, (pg_stat_file('base/' || oid || '/PG_VERSION')).modification AS made "
            "FROM pg_database WHERE datname ~ '^conn_test_[0-9a-f]{8}$' "
            "AND (pg_stat_file('base/' || oid || '/PG_VERSION')).modification < now() - make_interval(secs => $1)",
            float(STALE_AFTER_SECONDS),
        )
        for row in rows:
            await conn.execute(f'DROP DATABASE IF EXISTS "{row["datname"]}" WITH (FORCE)')
            dropped.append(row["datname"])
    finally:
        await conn.close()
    return dropped


async def leftover_databases(server: PgServer) -> list[str]:
    conn = await _admin(server)
    try:
        rows = await conn.fetch("SELECT datname FROM pg_database WHERE datname LIKE 'conn_test_%'")
        return [r["datname"] for r in rows]
    finally:
        await conn.close()


def alembic_config(url: str) -> Config:
    cfg = Config(str(ROOT / "alembic.ini"))
    cfg.set_main_option("script_location", str(ROOT / "migrations"))
    cfg.set_main_option("sqlalchemy.url", url)
    return cfg


async def migrate(url: str, revision: str = "head", *, down: bool = False) -> None:
    """Run Alembic in a worker thread (its env.py starts its own event loop)."""
    cfg = alembic_config(url)
    fn = command.downgrade if down else command.upgrade
    await asyncio.to_thread(fn, cfg, revision)


# --- Valkey ---


@dataclass(frozen=True)
class ValkeySandbox:
    __test__ = False

    url: str
    namespace: str

    def client(self) -> "redis_asyncio.Redis":
        return redis_asyncio.Redis.from_url(self.url, decode_responses=True)


def valkey_sandbox(run_id: str) -> ValkeySandbox:
    return ValkeySandbox(VALKEY_TEST_URL, f"{DB_PREFIX}{run_id}:")


async def clean_valkey(box: ValkeySandbox) -> None:
    client = box.client()
    try:
        keys = [k async for k in client.scan_iter(match=box.namespace + "*", count=500)]
        if keys:
            await client.delete(*keys)
    finally:
        await client.aclose()


async def leftover_valkey_keys() -> list[str]:
    client = redis_asyncio.Redis.from_url(VALKEY_TEST_URL, decode_responses=True)
    try:
        return [k async for k in client.scan_iter(match=DB_PREFIX + "*", count=500)]
    finally:
        await client.aclose()


# --- Kafka (used from Phase 3) ---


def kafka_topic_prefix(run_id: str) -> str:
    return f"{DB_PREFIX}{run_id}."
