"""Readiness probes for the shared infrastructure. Each one raises when the dependency is not usable."""

import asyncio
from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from connector.platform.ports import Probe


def postgres_probe(engine: AsyncEngine) -> Probe:
    async def probe() -> None:
        async with engine.connect() as conn:
            await conn.execute(text("SELECT 1"))

    return probe


def valkey_probe(client: Any) -> Probe:
    async def probe() -> None:
        await client.ping()

    return probe


def kafka_probe(bootstrap_servers: str) -> Probe:
    """A TCP connect to the first broker. Cheap enough for every /readyz call."""
    host, _, port = bootstrap_servers.split(",")[0].strip().rpartition(":")

    async def probe() -> None:
        _, writer = await asyncio.open_connection(host or "127.0.0.1", int(port or 9092))
        writer.close()
        await writer.wait_closed()

    return probe
