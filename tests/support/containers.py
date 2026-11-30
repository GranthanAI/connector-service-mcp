"""Containers for tests: real use cases and middleware over fakes (unit) or over the throwaway Postgres and Valkey
(integration). Never talks to real apps, billing or llm-service."""

from collections.abc import Callable
from pathlib import Path

from connector.adapters.catalog.yaml_loader import load_catalog
from connector.adapters.ids import Uuid7Generator
from connector.adapters.kafka.producer import KafkaProducer
from connector.app.catalog_service import ListApps
from connector.app.connections import Disconnect, ListConnections
from connector.app.plan_gate import PlanGate
from connector.app.ports import (
    Clock,
    ConcurrencyLimiter,
    DistributedLock,
    EntitlementsPort,
    LimitsCache,
    OAuthStateStore,
    RateLimiter,
    SecretCipher,
    ToolCache,
    UnitOfWork,
)
from connector.settings import Settings
from connector.wiring import Container
from tests.fakes.ports import (
    FakeCipher,
    FakeConcurrencyLimiter,
    FakeEntitlements,
    FakeLimitsCache,
    FakeLock,
    FakeOAuthStateStore,
    FakeRateLimiter,
    FakeState,
    FakeToolCache,
    make_uow_factory,
)
from tests.support.clock import FrozenClock

ROOT = Path(__file__).resolve().parents[2]
GATEWAY_SECRET = "gw-secret-one"
GATEWAY_SECRET_NEW = "gw-secret-two"
LLM_TOKEN = "llm-token-0123456789abcdef0123456789abcdef"
ADMIN_TOKEN = "admin-token-0123456789abcdef0123456789abcdef"


def make_settings(**over: object) -> Settings:
    base: dict[str, object] = {
        "GATEWAY_SHARED_SECRET": f"{GATEWAY_SECRET},{GATEWAY_SECRET_NEW}",
        "INTERNAL_SERVICE_TOKENS": f"llm:{LLM_TOKEN},admin:{ADMIN_TOKEN}",
        "CATALOG_PATH": str(ROOT / "config" / "catalog.yaml"),
        "READY_PROBE_TIMEOUT_SECONDS": 0.2,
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
) -> Container:
    settings = settings or make_settings()
    clock = clock or FrozenClock()
    cipher = cipher or FakeCipher()
    tool_cache = tool_cache or FakeToolCache()
    ids = Uuid7Generator()
    catalog = load_catalog(settings.CATALOG_PATH, settings.disabled_apps)
    plan_gate = PlanGate(entitlements or FakeEntitlements(), limits_cache or FakeLimitsCache())
    return Container(
        settings=settings,
        clock=clock,
        catalog=catalog,
        ids=ids,
        cipher=cipher,
        uow_factory=uow_factory,
        state_store=state_store or FakeOAuthStateStore(FrozenClock()),
        tool_cache=tool_cache,
        lock=lock or FakeLock(),
        rate_limiter=rate_limiter or FakeRateLimiter(),
        concurrency=concurrency or FakeConcurrencyLimiter(),
        plan_gate=plan_gate,
        producer=KafkaProducer(
            "127.0.0.1:1"
        ),  # never started: the lazy producer only connects when used
        list_apps=ListApps(catalog, uow_factory, plan_gate),
        list_connections=ListConnections(catalog, uow_factory),
        disconnect=Disconnect(uow_factory, cipher, ids, clock, tool_cache),
    )


def fake_container(state: FakeState | None = None, **kw: object) -> Container:
    """Use cases and middleware over the in-memory fakes."""
    return make_container(uow_factory=make_uow_factory(state or FakeState()), **kw)  # type: ignore[arg-type]
