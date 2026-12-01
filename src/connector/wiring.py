"""Composition root: the only place that knows which adapter fills which port.

Builds the adapters and the use cases once per process. The API process uses the use cases; the worker process uses
the unit-of-work factory, producer, cipher and the job handlers. Tests build a Container with fakes
(tests/support/containers.py).
"""

from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field

from connector.adapters.clock import SystemClock
from connector.adapters.kafka.producer import KafkaProducer
from connector.app.catalog_service import ListApps
from connector.app.connect import CompleteConnect, ConnectDeps, StartConnect, StartReconnect
from connector.app.connections import Disconnect, ListConnections
from connector.app.plan_gate import PlanGate
from connector.app.ports import (
    Clock,
    ConcurrencyLimiter,
    DistributedLock,
    IdGenerator,
    OAuthClientResolver,
    OAuthStateStore,
    Probe,
    RateLimiter,
    SecretCipher,
    ToolCache,
    UnitOfWork,
)
from connector.app.token_service import TokenService
from connector.domain.catalog import Catalog
from connector.jobs.handlers import JobDeps
from connector.settings import Settings

Closer = Callable[[], Awaitable[None]]


@dataclass
class Container:
    settings: Settings
    clock: Clock
    catalog: Catalog
    ids: IdGenerator
    cipher: SecretCipher
    uow_factory: Callable[[], UnitOfWork]
    state_store: OAuthStateStore
    tool_cache: ToolCache
    lock: DistributedLock
    rate_limiter: RateLimiter
    concurrency: ConcurrencyLimiter
    plan_gate: PlanGate
    producer: KafkaProducer
    list_apps: ListApps
    list_connections: ListConnections
    disconnect: Disconnect
    start_connect: StartConnect
    start_reconnect: StartReconnect
    token_service: TokenService
    clients: OAuthClientResolver
    complete_connect: CompleteConnect
    job_deps: JobDeps
    probes: Mapping[str, Probe] = field(default_factory=dict)
    closers: list[Closer] = field(default_factory=list)

    async def close(self) -> None:
        for closer in reversed(self.closers):
            await closer()


def build_container(settings: Settings) -> Container:
    from connector.adapters.billing.grpc_client import BillingGrpcClient
    from connector.adapters.catalog.yaml_loader import load_catalog
    from connector.adapters.crypto.aesgcm_cipher import AesGcmCipher
    from connector.adapters.db.engine import make_engine
    from connector.adapters.db.uow import SqlUnitOfWork
    from connector.adapters.http.outbound import OutboundHttp
    from connector.adapters.ids import Uuid7Generator
    from connector.adapters.metrics import PrometheusMetrics
    from connector.adapters.oauth.account_info import (
        AccountInfoRouter,
        GitHubAccountInfo,
        IdentityAccountInfo,
    )
    from connector.adapters.oauth.client_store import StaticClientResolver
    from connector.adapters.oauth.discovery import OAuthMetadataDiscovery
    from connector.adapters.oauth.registration import ClientResolver
    from connector.adapters.oauth.token_client import TokenClient
    from connector.adapters.probes import kafka_probe, postgres_probe, valkey_probe
    from connector.adapters.valkey.client import make_client
    from connector.adapters.valkey.keys import KeyBuilder
    from connector.adapters.valkey.limits_cache import ValkeyLimitsCache
    from connector.adapters.valkey.locks import ValkeyLock
    from connector.adapters.valkey.meta_cache import ValkeyOAuthMetaCache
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
    clock = SystemClock()
    ids = Uuid7Generator()
    buckets = default_buckets(
        settings.RATE_TOOL_CALLS_PER_MIN,
        settings.RATE_CONNECTS_PER_HOUR,
        settings.RATE_TOOL_LISTS_PER_MIN,
    )
    billing = BillingGrpcClient(settings.BILLING_GRPC_TARGET, settings.CONN_BILLING_TOKEN)
    plan_gate = PlanGate(billing, ValkeyLimitsCache(valkey, keys))
    tool_cache = ValkeyToolCache(valkey, keys)
    producer = KafkaProducer(settings.KAFKA_BOOTSTRAP_SERVERS)

    def uow_factory() -> UnitOfWork:
        return SqlUnitOfWork(engine)

    outbound = OutboundHttp(settings.OUTBOUND_TIMEOUT_S)
    lock = ValkeyLock(valkey)
    discovery = OAuthMetadataDiscovery(outbound, ValkeyOAuthMetaCache(valkey, keys))
    clients = ClientResolver(
        settings,
        StaticClientResolver(settings),
        discovery,
        outbound,
        uow_factory,
        cipher,
        lock,
        keys.dcr_lock,
        clock,
    )
    token_endpoint = TokenClient(outbound, clock, settings.oauth_callback_url)
    metrics = PrometheusMetrics()
    token_service = TokenService(
        uow_factory,
        cipher,
        lock,
        keys.refresh_lock,
        clients,
        discovery,
        token_endpoint,
        clock,
        ids,
        metrics,
        tool_cache,
        catalog,
    )
    state_store = ValkeyOAuthStateStore(valkey, keys)
    deps = ConnectDeps(
        catalog,
        uow_factory,
        plan_gate,
        clients,
        discovery,
        state_store,
        clock,
        ids,
        PrometheusMetrics(),
    )
    rate_limiter = ValkeyRateLimiter(valkey, keys, buckets)

    return Container(
        settings=settings,
        clock=clock,
        catalog=catalog,
        ids=ids,
        cipher=cipher,
        uow_factory=uow_factory,
        state_store=state_store,
        tool_cache=tool_cache,
        lock=lock,
        rate_limiter=rate_limiter,
        concurrency=ValkeyConcurrencyLimiter(valkey),
        plan_gate=plan_gate,
        producer=producer,
        list_apps=ListApps(catalog, uow_factory, plan_gate, clients),
        list_connections=ListConnections(catalog, uow_factory),
        disconnect=Disconnect(uow_factory, cipher, ids, clock, tool_cache, catalog),
        start_connect=StartConnect(
            deps, rate_limiter=rate_limiter, callback_url=settings.oauth_callback_url
        ),
        complete_connect=CompleteConnect(
            deps,
            token_endpoint=token_endpoint,
            account_info=AccountInfoRouter(GitHubAccountInfo(outbound), IdentityAccountInfo()),
            cipher=cipher,
            tool_cache=tool_cache,
        ),
        start_reconnect=StartReconnect(
            deps, rate_limiter=rate_limiter, callback_url=settings.oauth_callback_url
        ),
        token_service=token_service,
        clients=clients,
        job_deps=JobDeps(catalog, clients, discovery, token_endpoint, token_service),
        probes={
            "postgres": postgres_probe(engine),
            "valkey": valkey_probe(valkey),
            "kafka": kafka_probe(settings.KAFKA_BOOTSTRAP_SERVERS),
        },
        closers=[engine.dispose, valkey.aclose, billing.close, producer.stop, outbound.close],
    )
