"""Composition root: the only place that knows which adapter fills which port.

Phase 0 holds settings, clock and the readiness probes. Later phases add the catalogue, repositories and use cases.
"""

from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field

from connector.adapters.clock import SystemClock
from connector.app.ports import Clock, Probe
from connector.domain.catalog import Catalog
from connector.settings import Settings

Closer = Callable[[], Awaitable[None]]


@dataclass
class Container:
    settings: Settings
    clock: Clock
    catalog: Catalog | None = None
    probes: Mapping[str, Probe] = field(default_factory=dict)
    closers: list[Closer] = field(default_factory=list)

    async def close(self) -> None:
        for closer in reversed(self.closers):
            await closer()


def build_container(settings: Settings) -> Container:
    from redis.asyncio import Redis
    from sqlalchemy.ext.asyncio import create_async_engine

    from connector.adapters.catalog.yaml_loader import load_catalog
    from connector.adapters.probes import kafka_probe, postgres_probe, valkey_probe

    catalog = load_catalog(
        settings.CATALOG_PATH, settings.disabled_apps
    )  # a bad catalogue stops the start
    engine = create_async_engine(
        settings.DATABASE_URL,
        pool_size=settings.DB_POOL_SIZE,
        max_overflow=settings.DB_MAX_OVERFLOW,
        pool_timeout=settings.DB_POOL_TIMEOUT_SECONDS,
        pool_recycle=settings.DB_POOL_RECYCLE_SECONDS,
    )
    valkey = Redis.from_url(settings.VALKEY_URL)
    return Container(
        settings=settings,
        clock=SystemClock(),
        catalog=catalog,
        probes={
            "postgres": postgres_probe(engine),
            "valkey": valkey_probe(valkey),
            "kafka": kafka_probe(settings.KAFKA_BOOTSTRAP_SERVERS),
        },
        closers=[engine.dispose, valkey.aclose],
    )
