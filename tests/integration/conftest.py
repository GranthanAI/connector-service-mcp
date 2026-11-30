"""Fixtures for tests that use the shared dev Postgres and Valkey with throwaway names."""

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator

import pytest
import pytest_asyncio
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from tests.support import infra


def _run[T](coro_fn: Callable[[], "asyncio.Future[T] | object"]) -> T:
    return asyncio.run(coro_fn())  # type: ignore[arg-type,return-value]


@pytest.fixture(scope="session")
def pg_server() -> infra.PgServer:
    server = infra.pg_server()
    _run(lambda: infra.ensure_roles(server))
    _run(lambda: infra.drop_stale_databases(server))
    return server


@pytest.fixture(scope="session")
def migrated_db(pg_server: infra.PgServer) -> Iterator[infra.TestDatabase]:
    """One migrated database for the whole session (tests use unique ids and never assume it is empty)."""
    db = _run(lambda: infra.create_database(pg_server, infra.new_run_id()))
    try:
        _run(lambda: infra.migrate(db.migrator_url))
        yield db
    finally:
        _run(lambda: infra.drop_database(db))


@pytest_asyncio.fixture
async def fresh_db(
    pg_server: infra.PgServer,
) -> AsyncIterator[Callable[[], Awaitable[infra.TestDatabase]]]:
    """An async factory for databases that tests may migrate up and down; every one is dropped in teardown."""
    made: list[infra.TestDatabase] = []

    async def make() -> infra.TestDatabase:
        db = await infra.create_database(pg_server, infra.new_run_id())
        made.append(db)
        return db

    yield make
    for db in made:
        await infra.drop_database(db)


@pytest_asyncio.fixture
async def migrator_engine(migrated_db: infra.TestDatabase) -> AsyncIterator[AsyncEngine]:
    engine = create_async_engine(migrated_db.migrator_url)
    yield engine
    await engine.dispose()


@pytest_asyncio.fixture
async def app_engine(migrated_db: infra.TestDatabase) -> AsyncIterator[AsyncEngine]:
    engine = create_async_engine(migrated_db.app_url)
    yield engine
    await engine.dispose()


@pytest_asyncio.fixture
async def valkey_box() -> AsyncIterator[infra.ValkeySandbox]:
    box = infra.valkey_sandbox(infra.new_run_id())
    yield box
    await infra.clean_valkey(box)
