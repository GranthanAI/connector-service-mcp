"""Composition root: the only place that knows which adapter fills which port.

Phase 2 adds the cipher, id generator, unit-of-work factory and the Valkey primitives. Later phases add the use cases.
"""

from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field

from connector.adapters.clock import SystemClock
from connector.app.ports import (
    Clock,
    ConcurrencyLimiter,
    DistributedLock,
    IdGenerator,
    OAuthStateStore,
    Probe,
    RateLimiter,
    SecretCipher,
    ToolCache,
    UnitOfWork,
)
from connector.domain.catalog import Catalog
from connector.settings import Settings

Closer = Callable[[], Awaitable[None]]


@dataclass
class Container:
    settings: Settings
    clock: Clock
    catalog: Catalog | None = None
    ids: IdGenerator | None = None
    cipher: SecretCipher | None = None
    uow_factory: Callable[[], UnitOfWork] | None = None
    state_store: OAuthStateStore | None = None
    tool_cache: ToolCache | None = None
    lock: DistributedLock | None = None
    rate_limiter: RateLimiter | None = None
    concurrency: ConcurrencyLimiter | None = None
    probes: Mapping[str, Probe] = field(default_factory=dict)
    closers: list[Closer] = field(default_factory=list)

    async def close(self) -> None:
        for closer in reversed(self.closers):
            await closer()


def build_container(settings: Settings) -> Container:
    from connector.adapters.catalog.yaml_loader import load_catalog
    from connector.adapters.crypto.aesgcm_cipher import AesGcmCipher
    from connector.adapters.db.engine import make_engine
    from connector.adapters.db.uow import SqlUnitOfWork
    from connector.adapters.ids import Uuid7Generator
    from connector.adapters.probes import kafka_probe, postgres_probe, valkey_probe
    from connector.adapters.valkey.client import make_client
    from connector.adapters.valkey.keys import KeyBuilder
    from connector.adapters.valkey.locks import ValkeyLock
    from connector.adapters.valkey.oauth_state import ValkeyOAuthStateStore
    from connector.adapters.valkey.rate_limit import (
        ValkeyConcurrencyLimiter,
        ValkeyRateLimiter,
        default_buckets,
    )
    from connector.adapters.valkey.tool_cache import ValkeyToolCache

    catalog = load_catalog(
        settings.CATALOG_PATH, settings.disabled_apps
    )  # a bad catalogue stops the start
    cipher = AesGcmCipher.from_config(settings.CONNECTOR_ENCRYPTION_KEYS)  # bad keys stop the start
    engine = make_engine(settings)
    valkey = make_client(settings.VALKEY_URL)
    keys = KeyBuilder()
    buckets = default_buckets(
        settings.RATE_TOOL_CALLS_PER_MIN,
        settings.RATE_CONNECTS_PER_HOUR,
        settings.RATE_TOOL_LISTS_PER_MIN,
    )
    return Container(
        settings=settings,
        clock=SystemClock(),
        catalog=catalog,
        ids=Uuid7Generator(),
        cipher=cipher,
        uow_factory=lambda: SqlUnitOfWork(engine),
        state_store=ValkeyOAuthStateStore(valkey, keys),
        tool_cache=ValkeyToolCache(valkey, keys),
        lock=ValkeyLock(valkey),
        rate_limiter=ValkeyRateLimiter(valkey, keys, buckets),
        concurrency=ValkeyConcurrencyLimiter(valkey),
        probes={
            "postgres": postgres_probe(engine),
            "valkey": valkey_probe(valkey),
            "kafka": kafka_probe(settings.KAFKA_BOOTSTRAP_SERVERS),
        },
        closers=[engine.dispose, valkey.aclose],
    )
