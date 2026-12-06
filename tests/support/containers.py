"""Containers for tests: real use cases and middleware over fakes (unit) or over the throwaway Postgres and Valkey
(integration). Never talks to real apps, billing or llm-service."""

from collections.abc import Callable
from dataclasses import replace
from pathlib import Path

from connector.actions.use_cases import (
    ActionViews,
    ApproveAction,
    CreatePendingAction,
    DenyAction,
    ExpireActions,
    GetAction,
    StuckActions,
    WriteCounter,
    WriteCountStore,
)
from connector.connections.use_cases.connections import Disconnect, ListConnections
from connector.connections.use_cases.deleted_users import DeletedUsers
from connector.connections.use_cases.purge import PurgeUser
from connector.connectors.domain import Catalog
from connector.connectors.loader import load_catalog
from connector.connectors.registry import build_registry
from connector.connectors.use_cases import ListApps
from connector.jobs.handlers import JobDeps
from connector.oauth.adapters.account_info import AccountInfoRouter
from connector.oauth.adapters.client_store import EnvClientResolver
from connector.oauth.adapters.discovery import OAuthMetadataDiscovery
from connector.oauth.adapters.registration import ClientResolver
from connector.oauth.adapters.token_client import TokenClient
from connector.oauth.use_cases.connect import (
    CompleteConnect,
    ConnectDeps,
    StartConnect,
    StartReconnect,
)
from connector.oauth.use_cases.token_service import TokenService
from connector.platform.crypto.rekey import ReencryptOldKeys
from connector.platform.http.outbound import OutboundHttp
from connector.platform.kafka.producer import KafkaProducer
from connector.platform.metrics import PrometheusMetrics
from connector.platform.plan_gate import PlanGate
from connector.platform.ports import (
    AppGuard,
    AuditSink,
    Clock,
    ConcurrencyLimiter,
    DeletedUserCache,
    DistributedLock,
    EntitlementsPort,
    LimitsCache,
    Metrics,
    OAuthClientResolver,
    OAuthDiscovery,
    OAuthMetaCache,
    OAuthStateStore,
    RateLimiter,
    SecretCipher,
    TokenEndpoint,
    ToolCache,
    UnitOfWork,
)
from connector.platform.settings import Settings
from connector.platform.uuid7 import Uuid7Generator
from connector.platform.valkey.keys import KeyBuilder
from connector.platform.wiring import Container
from connector.tools.adapters.mcp.remote_adapter import RemoteMcpAdapter
from connector.tools.adapters.mcp.session_factory import PerCallSessionFactory
from connector.tools.adapters.resilience.guard import ResilienceGuard
from connector.tools.use_cases import CallTool, ListUserTools, ToolFetcher
from tests.fakes.ports import (
    FakeAuditSink,
    FakeCipher,
    FakeConcurrencyLimiter,
    FakeDeletedUserCache,
    FakeEntitlements,
    FakeLimitsCache,
    FakeLock,
    FakeOAuthStateStore,
    FakeRateLimiter,
    FakeState,
    FakeToolCache,
    FakeWriteCountStore,
    make_uow_factory,
)
from tests.support.clock import FrozenClock

ROOT = Path(__file__).resolve().parents[2]
GATEWAY_SECRET = "gw-secret-one"
GATEWAY_SECRET_NEW = "gw-secret-two"
LLM_TOKEN = "llm-token-0123456789abcdef0123456789abcdef"
ADMIN_TOKEN = "admin-token-0123456789abcdef0123456789abcdef"
CALLBACK_URL = "http://127.0.0.1:8011/connectors/v1/oauth/callback"


def catalog_version() -> str:
    """The version of the real connectors/ folder (a hash of its files), as the service reports it."""
    return load_catalog(ROOT / "connectors").version


def make_settings(**over: object) -> Settings:
    base: dict[str, object] = {
        "GATEWAY_SHARED_SECRET": f"{GATEWAY_SECRET},{GATEWAY_SECRET_NEW}",
        "INTERNAL_SERVICE_TOKENS": f"llm:{LLM_TOKEN},admin:{ADMIN_TOKEN}",
        "CONNECTORS_DIR": str(ROOT / "connectors"),
        "READY_PROBE_TIMEOUT_SECONDS": 0.2,
        "CONNECTOR_GITHUB_CLIENT_ID": "test-client-id",
        "CONNECTOR_GITHUB_CLIENT_SECRET": "test-client-secret",
        "OAUTH_CALLBACK_URL": CALLBACK_URL,
    }
    return Settings(_env_file=None, **{**base, **over})  # type: ignore[arg-type]


def make_container(
    *,
    uow_factory: Callable[[], UnitOfWork],
    clock: Clock | None = None,
    cipher: SecretCipher | None = None,
    tool_cache: ToolCache | None = None,
    entitlements: EntitlementsPort | None = None,
    limits_cache: LimitsCache | None = None,
    state_store: OAuthStateStore | None = None,
    lock: DistributedLock | None = None,
    rate_limiter: RateLimiter | None = None,
    concurrency: ConcurrencyLimiter | None = None,
    settings: Settings | None = None,
    oauth_base_url: str | None = None,
    github_overrides: dict[str, object] | None = None,
    notion_base_url: str | None = None,
    notion_overrides: dict[str, object] | None = None,
    meta_cache: OAuthMetaCache | None = None,
    metrics: Metrics | None = None,
    keys: KeyBuilder | None = None,
    token_endpoint: TokenEndpoint | None = None,
    clients: OAuthClientResolver | None = None,
    warm_up: bool = True,
    deleted_user_cache: DeletedUserCache | None = None,
    write_store: WriteCountStore | None = None,
    discovery: OAuthDiscovery | None = None,
    audit: AuditSink | None = None,
    guard: AppGuard | None = None,
    catalog: Catalog | None = None,
) -> Container:
    settings = settings or make_settings()
    clock = clock or FrozenClock()
    cipher = cipher or FakeCipher()
    tool_cache = tool_cache or FakeToolCache()
    ids = Uuid7Generator()
    catalog = catalog or load_catalog(settings.CONNECTORS_DIR, settings.disabled_apps)
    if (
        oauth_base_url is not None
    ):  # point GitHub at the fake server (http on 127.0.0.1 is allowed in tests only)
        catalog = point_github_at(catalog, oauth_base_url, **(github_overrides or {}))
    if notion_base_url is not None:  # point Notion at the fake server too
        catalog = point_notion_at(catalog, notion_base_url, **(notion_overrides or {}))
    plan_gate = PlanGate(entitlements or FakeEntitlements(), limits_cache or FakeLimitsCache())
    state_store = state_store or FakeOAuthStateStore(
        clock if isinstance(clock, FrozenClock) else FrozenClock()
    )
    rate_limiter = rate_limiter or FakeRateLimiter()
    lock = lock or FakeLock()
    outbound = OutboundHttp(5.0, allow_loopback_http=True)
    registry = build_registry(outbound)
    discovery = discovery or OAuthMetadataDiscovery(registry.auth_kinds, meta_cache)
    keys = keys or KeyBuilder()
    clients = clients or ClientResolver(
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
    token_endpoint = token_endpoint or TokenClient(
        outbound, clock, settings.oauth_callback_url, registry.auth_kinds, registry.revokers
    )
    metrics = metrics or PrometheusMetrics()
    token_service = TokenService(
        uow_factory, cipher, lock, keys.refresh_lock, clients, discovery, token_endpoint, clock, ids, metrics, tool_cache, catalog
    )  # fmt: skip
    deleted_users = DeletedUsers(uow_factory, deleted_user_cache or FakeDeletedUserCache())
    deps = ConnectDeps(
        catalog,
        uow_factory,
        plan_gate,
        clients,
        discovery,
        state_store,
        clock,
        ids,
        metrics,
        deleted_users,
    )
    audit = audit or FakeAuditSink()
    guard = guard or ResilienceGuard(clock, settings.APP_MAX_CONCURRENCY)
    adapters = {"remote_mcp": RemoteMcpAdapter(PerCallSessionFactory(outbound, record_headers=True))}
    concurrency = concurrency or FakeConcurrencyLimiter()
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
    counter = WriteCounter(write_store or FakeWriteCountStore(), uow_factory, clock)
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
        producer=KafkaProducer(
            "127.0.0.1:1"
        ),  # never started: the lazy producer only connects when used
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
        start_connect=StartConnect(
            deps, rate_limiter=rate_limiter, callback_url=settings.oauth_callback_url
        ),
        start_reconnect=StartReconnect(
            deps, rate_limiter=rate_limiter, callback_url=settings.oauth_callback_url
        ),
        complete_connect=CompleteConnect(
            deps,
            token_endpoint=token_endpoint,
            account_info=AccountInfoRouter(registry.account_sources),
            cipher=cipher,
            tool_cache=tool_cache,
            warm_up=list_tools if warm_up else None,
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
        closers=[outbound.close],
    )


def fake_container(state: FakeState | None = None, **kw: object) -> Container:
    """Use cases and middleware over the in-memory fakes."""
    return make_container(uow_factory=make_uow_factory(state or FakeState()), **kw)  # type: ignore[arg-type]


def point_github_at(catalog: Catalog, base_url: str, **overrides: object) -> Catalog:
    """A catalogue whose GitHub URLs are the fake server's. Built directly (the loader requires https)."""
    values: dict[str, object] = {
        "authorize_url": f"{base_url}/login/oauth/authorize",
        "token_url": f"{base_url}/login/oauth/access_token",
        "account": replace(catalog.app("github").account, url=f"{base_url}/user"),
        "revoke_url": f"{base_url}/applications/{{client_id}}/grant",
        "allowed_hosts": frozenset({"127.0.0.1"}),
        **overrides,
    }
    github = replace(catalog.app("github"), **values)  # type: ignore[arg-type]
    return Catalog.build(
        catalog.version, [github if a.app_id == "github" else a for a in catalog.apps.values()]
    )


def point_notion_at(catalog: Catalog, base_url: str, **overrides: object) -> Catalog:
    """A catalogue whose Notion MCP URL is the fake server's (http on 127.0.0.1 is allowed in tests only)."""
    values: dict[str, object] = {
        "mcp_url": f"{base_url}/mcp",
        "allowed_hosts": frozenset({"127.0.0.1"}),
        **overrides,
    }
    notion = replace(catalog.app("notion"), **values)  # type: ignore[arg-type]
    return Catalog.build(
        catalog.version, [notion if a.app_id == "notion" else a for a in catalog.apps.values()]
    )
