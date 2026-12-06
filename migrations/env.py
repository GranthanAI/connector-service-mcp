"""Alembic environment (async). Runs as the DDL role; the runtime role never changes the schema."""

import asyncio

from alembic import context
from sqlalchemy.engine import Connection
from sqlalchemy.ext.asyncio import create_async_engine

from connector.platform.settings import get_settings

config = context.config


def _url() -> str:
    settings = get_settings()
    return (
        config.get_main_option("sqlalchemy.url")
        or settings.MIGRATION_DATABASE_URL
        or settings.DATABASE_URL
    )


def _run(connection: Connection) -> None:
    context.configure(connection=connection, target_metadata=None)
    with context.begin_transaction():
        context.run_migrations()


async def _run_async() -> None:
    engine = create_async_engine(_url())
    async with engine.connect() as conn:
        await conn.run_sync(_run)
        await conn.commit()
    await engine.dispose()


if context.is_offline_mode():
    raise RuntimeError("offline mode is not supported")
asyncio.run(_run_async())
