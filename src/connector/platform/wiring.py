"""Composition root: the only place that knows which adapter fills which port.

Builds the adapters and the use cases once per process. The API process uses the use cases; the worker process uses
the unit-of-work factory, producer, cipher and the job handlers. Tests build a Container with fakes
(tests/support/containers.py).
"""

from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field

from connector.actions.use_cases import (
    ActionViews,
    ApproveAction,
    CreatePendingAction,
    DenyAction,
    ExpireActions,
    GetAction,
    StuckActions,
    WriteCounter,
)
from connector.connections.use_cases.connections import Disconnect, ListConnections
from connector.connections.use_cases.deleted_users import DeletedUsers
from connector.connections.use_cases.purge import PurgeUser
from connector.connectors.domain import Catalog
from connector.connectors.use_cases import ListApps
from connector.jobs.handlers import JobDeps
from connector.oauth.use_cases.connect import (
    CompleteConnect,
    ConnectDeps,
    StartConnect,
    StartReconnect,
)
from connector.oauth.use_cases.token_service import TokenService
from connector.platform.clock import SystemClock
from connector.platform.crypto.rekey import ReencryptOldKeys
from connector.platform.kafka.producer import KafkaProducer
from connector.platform.plan_gate import PlanGate
from connector.platform.ports import (
    AuditSink,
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
from connector.platform.settings import Settings
from connector.tools.use_cases import CallTool, ListUserTools, ToolFetcher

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
    list_tools: ListUserTools
    call_tool: CallTool
    deleted_users: DeletedUsers
    purge_user: PurgeUser
    create_action: CreatePendingAction
    approve_action: ApproveAction
    deny_action: DenyAction
    get_action: GetAction
    expire_actions: ExpireActions
    audit: AuditSink
    start_connect: StartConnect
    start_reconnect: StartReconnect
    token_service: TokenService
    clients: OAuthClientResolver
    complete_connect: CompleteConnect
    job_deps: JobDeps
    probes: Mapping[str, Probe] = field(default_factory=dict)
    startups: list[Closer] = field(
        default_factory=list
    )  # run when the API starts (the audit writer)
    closers: list[Closer] = field(default_factory=list)

    async def startup(self) -> None:
        for starter in self.startups:
            await starter()

    async def close(self) -> None:
        for closer in reversed(self.closers):
            await closer()


def warn_about_old_settings(settings: Settings, catalog: Catalog) -> None:
    """One release of grace for the env names the first versions used (docs/ARCHITECTURE.md, "Settings")."""
    import structlog

    log = structlog.get_logger("connector.platform.settings")
    for app in catalog.apps.values():
        for old, new in settings.legacy_client_env_in_use(app):
            log.warning(
                "deprecated_env_name",
                app_id=app.app_id,
                old=old,
                new=new,
                hint=f"rename {old} to {new}; the old name stops working in the next release",
            )
    if settings.env_value("CATALOG_PATH"):
        log.warning(
            "deprecated_env_name",
            old="CATALOG_PATH",
            new="CONNECTORS_DIR",
            hint="config/catalog.yaml is gone; apps are folders under connectors/ and CATALOG_PATH is ignored",
        )


def build_container(settings: Settings) -> Container:
    from connector.connectors.loader import load_catalog
    from connector.connectors.registry import build_adapters, build_registry
    from connector.oauth.adapters.account_info import AccountInfoRouter
    from connector.oauth.adapters.client_store import EnvClientResolver
    from connector.oauth.adapters.discovery import OAuthMetadataDiscovery
    from connector.oauth.adapters.registration import ClientResolver
    from connector.oauth.adapters.token_client import TokenClient
    from connector.platform.billing.grpc_client import BillingGrpcClient
    from connector.platform.crypto.aesgcm_cipher import AesGcmCipher
    from connector.platform.db.engine import make_engine
    from connector.platform.db.uow import SqlUnitOfWork
    from connector.platform.http.outbound import OutboundHttp
    from connector.platform.kafka.tool_called import ToolCalledPublisher
    from connector.platform.metrics import PrometheusMetrics
    from connector.platform.probes import kafka_probe, postgres_probe, valkey_probe
    from connector.platform.uuid7 import Uuid7Generator
    from connector.platform.valkey.client import make_client
    from connector.platform.valkey.deleted_user_cache import ValkeyDeletedUserCache
    from connector.platform.valkey.keys import KeyBuilder
    from connector.platform.valkey.limits_cache import ValkeyLimitsCache
    from connector.platform.valkey.locks import ValkeyLock
    from connector.platform.valkey.meta_cache import ValkeyOAuthMetaCache
    from connector.platform.valkey.oauth_state import ValkeyOAuthStateStore
    from connector.platform.valkey.rate_limit import (
        ValkeyConcurrencyLimiter,
        ValkeyRateLimiter,
        default_buckets,
    )
    from connector.platform.valkey.tool_cache import ValkeyToolCache
    from connector.platform.valkey.write_counter import ValkeyWriteCounterStore
    from connector.tools.adapters.audit.batch_writer import AuditBatchWriter
    from connector.tools.adapters.resilience.guard import ResilienceGuard

    catalog = load_catalog(
        settings.CONNECTORS_DIR, settings.disabled_apps
    )  # a bad connectors/ folder stops the start (the message names the file)
    warn_about_old_settings(settings, catalog)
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
    billing = BillingGrpcClient(
        settings.BILLING_GRPC_TARGET,
        settings.CONN_BILLING_TOKEN,
        tls=settings.BILLING_GRPC_TLS,
        ca_file=settings.BILLING_GRPC_CA_FILE or None,
    )
    plan_gate = PlanGate(billing, ValkeyLimitsCache(valkey, keys))
    tool_cache = ValkeyToolCache(valkey, keys)
    producer = KafkaProducer(settings.KAFKA_BOOTSTRAP_SERVERS)

    def uow_factory() -> UnitOfWork:
        return SqlUnitOfWork(engine)

    outbound = OutboundHttp(settings.OUTBOUND_TIMEOUT_S)
    registry = build_registry(outbound)
    adapters = build_adapters(catalog, outbound)
    guard = ResilienceGuard(clock, settings.APP_MAX_CONCURRENCY)
    audit = AuditBatchWriter(uow_factory, ToolCalledPublisher(producer))

    lock = ValkeyLock(valkey)
    discovery = OAuthMetadataDiscovery(registry.auth_kinds, ValkeyOAuthMetaCache(valkey, keys))
    clients = ClientResolver(
        settings,
        EnvClientResolver(settings),
        registry.auth_kinds,
        discovery,
        outbound,
        uow_factory,
        cipher,
        lock,
        keys.dcr_lock,
        clock,
    )
    token_endpoint = TokenClient(
        outbound, clock, settings.oauth_callback_url, registry.auth_kinds, registry.revokers
    )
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
    deleted_users = DeletedUsers(uow_factory, ValkeyDeletedUserCache(valkey, keys))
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
        deleted_users,
    )
    rate_limiter = ValkeyRateLimiter(valkey, keys, buckets)
    concurrency = ValkeyConcurrencyLimiter(valkey)
    fetcher = ToolFetcher(catalog, adapters, token_service, tool_cache, guard)
    list_tools = ListUserTools(
        fetcher,
        uow_factory,
        plan_gate,
        tool_cache,
        metrics,
        settings.MAX_TOOLS_PER_USER,
        deleted_users,
    )
    counter = WriteCounter(ValkeyWriteCounterStore(valkey, keys), uow_factory, clock)
    create_action = CreatePendingAction(uow_factory, cipher, ids, clock)
    call_tool = CallTool(
        fetcher, uow_factory, plan_gate, token_service, adapters, guard, rate_limiter, concurrency, keys.user_calls,
        audit, metrics, clock, ids, deleted_users,
        create_action=create_action, counter=counter,
        result_max_chars=settings.TOOL_RESULT_MAX_CHARS,
        deadline_s=settings.TOOL_CALL_DEADLINE_S,
        mcp_timeout_s=settings.MCP_CALL_TIMEOUT_S,
    )  # fmt: skip

    views = ActionViews(catalog, cipher)
    approve_action = ApproveAction(
        uow_factory,
        cipher,
        ids,
        clock,
        catalog,
        deleted_users,
        plan_gate,
        call_tool,
        counter,
        views,
        audit,
        metrics,
    )
    disconnect = Disconnect(uow_factory, cipher, ids, clock, tool_cache, catalog)
    purge_user = PurgeUser(uow_factory, disconnect, deleted_users, tool_cache, clock)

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
        concurrency=concurrency,
        plan_gate=plan_gate,
        producer=producer,
        list_apps=ListApps(catalog, uow_factory, plan_gate, clients, deleted_users),
        list_connections=ListConnections(catalog, uow_factory, deleted_users),
        disconnect=disconnect,
        list_tools=list_tools,
        call_tool=call_tool,
        deleted_users=deleted_users,
        create_action=create_action,
        approve_action=approve_action,
        deny_action=DenyAction(uow_factory, views, ids, clock),
        get_action=GetAction(uow_factory, views),
        expire_actions=ExpireActions(uow_factory, ids, clock),
        purge_user=purge_user,
        audit=audit,
        startups=[audit.start],
        start_connect=StartConnect(
            deps, rate_limiter=rate_limiter, callback_url=settings.oauth_callback_url
        ),
        complete_connect=CompleteConnect(
            deps,
            token_endpoint=token_endpoint,
            account_info=AccountInfoRouter(registry.account_sources),
            cipher=cipher,
            tool_cache=tool_cache,
            warm_up=list_tools,  # P6h: a connected user's tool list is ready before the first chat message
        ),
        start_reconnect=StartReconnect(
            deps, rate_limiter=rate_limiter, callback_url=settings.oauth_callback_url
        ),
        token_service=token_service,
        clients=clients,
        job_deps=JobDeps(
            catalog,
            clients,
            discovery,
            token_endpoint,
            token_service,
            purge_user,
            ReencryptOldKeys(uow_factory, cipher),
            expire_actions=ExpireActions(uow_factory, ids, clock),
            stuck_actions=StuckActions(uow_factory, ids, clock, plan_gate, counter),
            audit_retention_months=settings.AUDIT_RETENTION_MONTHS,
        ),
        probes={
            "postgres": postgres_probe(engine),
            "valkey": valkey_probe(valkey),
            "kafka": kafka_probe(settings.KAFKA_BOOTSTRAP_SERVERS),
        },
        closers=[
            audit.stop,
            engine.dispose,
            valkey.aclose,
            billing.close,
            producer.stop,
            outbound.close,
        ],
    )
