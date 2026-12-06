# connector-service: low-level design

Nov 30, 2026 · @ShubhChi

Companion to `docs/hld.md`. The HLD says **what** and **why**; this document says **where the code goes, what each piece does, and how it scales**. Where the two disagree, section 1 (Decisions) wins, then the rest of this LLD, then the HLD. That's the same rule as billing-service's `AGENTS.md`.

## Contents

1. [Decisions](#1-decisions)
2. [Architecture style and layer rules](#2-architecture-style-and-layer-rules)
3. [Repository layout](#3-repository-layout)
4. [Domain layer](#4-domain-layer)
5. [Application layer: ports and use cases](#5-application-layer-ports-and-use-cases)
6. [Adapters](#6-adapters)
7. [API layer](#7-api-layer)
8. [Database](#8-database)
9. [Valkey keys and scripts](#9-valkey-keys-and-scripts)
10. [Events, outbox and consumers](#10-events-outbox-and-consumers)
11. [Jobs](#11-jobs)
12. [Resilience: timeouts, retries, circuit breakers, bulkheads](#12-resilience)
13. [Scaling](#13-scaling)
14. [Security details](#14-security-details)
15. [Observability](#15-observability)
16. [Settings](#16-settings)
17. [Testing](#17-testing)
18. [Build, run and deploy](#18-build-run-and-deploy)
19. [Adding a new app](#19-adding-a-new-app)

---

## 1. Decisions

These override the HLD.

| # | Decision | Replaces |
| --- | --- | --- |
| D1 | **Hexagonal layout copied from billing-service** (import-linter contracts), not organisation-service's flat `app/` layout. Since R4 the folders are per feature: `src/connector/{connectors,oauth,tools,actions,connections,platform,api,jobs}`, and each feature has `domain`, `use_cases` and `adapters` instead of one global `domain/`, `app/` and `adapters/` | HLD phase 0 "layout copied from organisation-service" |
| D2 | Package name `connector`; dev port **8011**; processes `connector-api` and `connector-worker` from one image | — |
| D3 | Postgres database `connector_db`, roles `connector_migrator` (DDL) and `connector_app` (DML only), as in billing | HLD "`connector` database" |
| D4 | `tool_calls` is **range-partitioned by month**; retention drops whole partitions instead of running `DELETE` | HLD "keep 90 days" (same rule, cheaper) |
| D5 | Encryption goes through a `SecretCipher` port. v1 adapter is AES-256-GCM with keys from env. A KMS envelope adapter can be swapped in later without touching use cases | — |
| D6 | Tool-call audit rows are written by a **buffered batch writer** (bounded queue, flush every 1 s or 100 rows), not inline in the request | HLD "write a `tool_calls` row" (same data, off the hot path) |
| D7 | Every outgoing call to a third party passes through **one** `OutboundHttp` factory that enforces `allowed_hosts`, timeouts and redaction | — |
| D8 | The per-user tool list is cached under a **generation counter** that is bumped on connect, disconnect and status changes, so invalidation is one `INCR` | HLD "tool-list cache" |
| D9 | Circuit breaker and bulkhead per app, per replica, in process | — |
| D10 | MCP session per call in v1, behind a `McpSessionFactory` port; the pooled version is a phase 10 adapter swap | — |

---

## 2. Architecture style and layer rules

Ports and adapters (hexagonal), the same as billing-service, with one folder per feature (R4). Each feature repeats
the same three layers; the shared kernel and everything that talks to Postgres, Valkey, Kafka, crypto, HTTP and
billing is in `platform/`:

```
            ┌─────────────────────────── api (FastAPI routers, middleware, request/response models)
            │                ┌────────── jobs (scheduler, handlers)
            ▼                ▼
        ┌───────────────────────────────────────────────┐
        │ <feature>/use_cases: use cases + ports        │  ← depends on domain and on Protocols (platform/ports.py)
        └─────────────────────┬─────────────────────────┘
                              ▼
        ┌───────────────────────────────────────────────┐
        │ <feature>/domain: pure rules                  │  ← standard library only
        └───────────────────────────────────────────────┘
        <feature>/adapters and platform/{db,valkey,kafka,crypto,http,billing} implement the ports
        platform/wiring.py is the only place that knows which adapter fills which port
```

Features: `connectors` (the app registry), `oauth`, `tools`, `actions`, `connections`. `platform/` also holds the
shared kernel (`errors`, `ids`, `calendar`, `limits`, `ports`, `records`, `events`, `context`, `aad`, `plan_gate`).

| Layer | May import | Must not import |
| --- | --- | --- |
| `<feature>/domain` (and `platform/errors.py`, `ids.py`, `calendar.py`, `limits.py`) | Standard library and other domain modules | Everything else (pydantic, httpx, sqlalchemy, mcp, fastapi, `use_cases`, `adapters`, `platform` infrastructure, …) |
| `<feature>/use_cases` (and `platform/ports.py`, `records.py`, `events.py`, `context.py`, `aad.py`, `plan_gate.py`) | `domain`, `platform/ports.py` and records | `adapters`, `api`, `jobs`, `platform/{db,valkey,kafka,crypto,http,billing,wiring}`, fastapi, sqlalchemy, httpx, mcp |
| `<feature>/adapters`, `platform/{db,valkey,kafka,crypto,http,billing}` | `domain`, `use_cases` (ports, records), third-party libraries | `api`, `jobs` |
| `api` | `use_cases`, `domain`, `platform/wiring.py` | `adapters` directly (only through `platform/wiring.py`) |
| `jobs` | `use_cases`, `domain`, `platform/wiring.py` | `api`; the strategies in `connectors/` |
| `gen` (protobuf) | — | used only by `platform/billing` |

`pyproject.toml` (the names with `*` are wildcards over the features):

```toml
[tool.importlinter]
root_package = "connector"
include_external_packages = true

[[tool.importlinter.contracts]]
name = "domain imports only the standard library (and other domain modules)"
type = "forbidden"
source_modules = [
  "connector.*.domain",
  "connector.platform.errors",
  "connector.platform.ids",
  "connector.platform.calendar",
  "connector.platform.limits",
]
forbidden_modules = [
  "connector.*.use_cases",
  "connector.*.adapters",
  "connector.api",
  "connector.jobs",
  "connector.platform.settings",
  "connector.platform.wiring",
  "connector.platform.observability",
  "connector.platform.redaction",
  "connector.platform.uuid7",
  "connector.platform.clock",
  "connector.platform.metrics",
  "connector.platform.probes",
  "connector.platform.db",
  "connector.platform.valkey",
  "connector.platform.kafka",
  "connector.platform.crypto",
  "connector.platform.http",
  "connector.platform.billing",
  "connector.platform.ports",
  "connector.platform.records",
  "connector.platform.events",
  "connector.platform.context",
  "connector.platform.aad",
  "connector.platform.plan_gate",
  "fastapi",
  "pydantic",
  "pydantic_settings",
  "sqlalchemy",
  "asyncpg",
  "alembic",
  "valkey",
  "redis",
  "aiokafka",
  "grpc",
  "httpx",
  "mcp",
  "cryptography",
  "structlog",
  "prometheus_client",
  "yaml",
  "starlette",
]

[[tool.importlinter.contracts]]
name = "use cases depend on domain and ports only"
type = "forbidden"
source_modules = [
  "connector.*.use_cases",
  "connector.platform.ports",
  "connector.platform.records",
  "connector.platform.events",
  "connector.platform.context",
  "connector.platform.aad",
  "connector.platform.plan_gate",
]
forbidden_modules = [
  "connector.*.adapters",
  "connector.api",
  "connector.jobs",
  "connector.platform.wiring",
  "connector.platform.db",
  "connector.platform.valkey",
  "connector.platform.kafka",
  "connector.platform.crypto",
  "connector.platform.http",
  "connector.platform.billing",
  "fastapi",
  "sqlalchemy",
  "httpx",
  "mcp",
  "valkey",
  "redis",
  "aiokafka",
  "cryptography",
]

[[tool.importlinter.contracts]]
name = "adapters do not import api or jobs"
type = "forbidden"
source_modules = [
  "connector.*.adapters",
  "connector.platform.db",
  "connector.platform.valkey",
  "connector.platform.kafka",
  "connector.platform.crypto",
  "connector.platform.http",
  "connector.platform.billing",
]
forbidden_modules = [
  "connector.api",
  "connector.jobs",
]

[[tool.importlinter.contracts]]
name = "api reaches adapters only through wiring"
type = "forbidden"
allow_indirect_imports = true  # wiring.py is the sanctioned bridge to adapters
source_modules = [
  "connector.api",
]
forbidden_modules = [
  "connector.*.adapters",
  "connector.platform.db",
  "connector.platform.valkey",
  "connector.platform.kafka",
  "connector.platform.crypto",
  "connector.platform.http",
  "connector.platform.billing",
]

[[tool.importlinter.contracts]]
name = "domain, use cases and jobs do not import the connector strategies"
type = "forbidden"
allow_indirect_imports = true  # wiring.py and settings.py are the sanctioned bridges
source_modules = [
  "connector.*.domain",
  "connector.*.use_cases",
  "connector.jobs",
  "connector.platform.errors",
  "connector.platform.ids",
  "connector.platform.calendar",
  "connector.platform.limits",
  "connector.platform.ports",
  "connector.platform.records",
  "connector.platform.events",
  "connector.platform.context",
  "connector.platform.aad",
  "connector.platform.plan_gate",
]
forbidden_modules = [
  "connector.connectors.loader",
  "connector.connectors.registry",
  "connector.connectors.auth_kinds",
  "connector.connectors.account_sources",
  "connector.connectors.revoke_kinds",
  "connector.connectors.adapters",
  "connector.connectors.manifest",
]

[[tool.importlinter.contracts]]
name = "generated protobuf only in the billing client"
type = "forbidden"
allow_indirect_imports = true  # wiring.py is the sanctioned bridge to the billing client
source_modules = [
  "connector.*.domain",
  "connector.*.use_cases",
  "connector.*.adapters",
  "connector.api",
  "connector.jobs",
]
forbidden_modules = [
  "connector.gen",
]
```

---

## 3. Repository layout

```
connector-service/
├── AGENTS.md                      # agent rules (copy billing's; adapt names)
├── PHASES.md                      # build plan, one phase per session
├── README.md                      # run, test, env, troubleshooting
├── Makefile                       # sync, up, down, lint, fmt, test-fast, test-int, test-all, migrate, run-api, run-worker, proto
├── Dockerfile                     # multi-stage uv build, non-root, arm64 + amd64
├── docker-compose.yml             # Valkey for local dev; Postgres/Kafka come from ../docker-compose.yml
├── docker-compose.test.yml
├── pyproject.toml                 # deps, ruff, mypy --strict, pytest, import-linter
├── uv.lock
├── alembic.ini
├── connectors/                    # the app registry: ONE FOLDER PER APP (section 6.1, docs/ARCHITECTURE.md)
│   ├── connector.schema.json      # JSON Schema every connector.yaml is validated against
│   ├── _template/                 # copy this folder to add an app (connector.yaml, tools.md, README.md)
│   ├── github/                    # connector.yaml + tools.md
│   └── notion/
├── contracts/
│   ├── internal-api.openapi.json  # generated from api/internal; llm-service tests against it
│   └── events.schema.json         # generated from platform/kafka/schemas.py
├── deploy/
│   ├── sql/roles.sql              # connector_db, connector_migrator, connector_app
│   └── compose.snippet.yml        # services for granthan-platform
├── docs/
│   ├── hld.md
│   ├── lld.md                     # this file
│   ├── runbook.md
│   └── alerts.md
├── migrations/
│   ├── env.py
│   └── versions/
│       ├── 0001_core.py
│       ├── 0002_plumbing.py
│       ├── 0003_tool_calls_partitioned.py
│       ├── 0004_oauth_client_grants.py
│       ├── 0005_deleted_users.py
│       └── 0006_pending_actions.py          # phase 9
├── proto/granthan/billing/v1/billing.proto  # copied from billing-service; `make proto-check` diffs it
├── scripts/
│   ├── topics.txt                 # every topic produced or consumed
│   ├── gen_contracts.py           # writes contracts/*.json
│   └── dev_connect.py             # prints an authorize URL for a local user (manual testing)
├── src/connector/                 # one folder per feature (R4); each feature repeats domain / use_cases / adapters
│   ├── __init__.py
│   ├── main_api.py                # uvicorn entry: FastAPI app
│   ├── main_worker.py             # outbox relay, consumers, job scheduler, audit writer
│   │
│   ├── connectors/                # the app registry in code (section 6.1, 6.4; docs/ARCHITECTURE.md)
│   │   ├── domain.py              # AppSpec, ToolSpec, AccountSpec, Risk, Catalog (immutable), mcp_request_headers()
│   │   ├── use_cases.py           # ListApps
│   │   ├── manifest.py            # reads connectors/<id>/ (connector.yaml, tools.md), catalogue hash
│   │   ├── loader.py              # folders + JSON Schema → Catalog
│   │   ├── auth_kinds.py          # oauth_static, oauth_discovery
│   │   ├── account_sources.py     # http_get, token_response
│   │   ├── revoke_kinds.py        # github_grant, rfc7009 (none: nothing to call)
│   │   ├── adapters.py            # remote_mcp, native:<module>:<Class>
│   │   └── registry.py            # builds the four registries
│   │
│   ├── oauth/                     # connect, callback, refresh, revoke
│   │   ├── domain/
│   │   │   ├── oauth.py           # PkcePair, OAuthState, parse_www_authenticate(), host_allowed()
│   │   │   └── tokens.py          # TokenSet, needs_refresh(), merge_refresh()
│   │   ├── use_cases/
│   │   │   ├── connect.py         # StartConnect, CompleteConnect, StartReconnect
│   │   │   ├── token_service.py   # get_fresh_token(), refresh_locked()
│   │   │   └── revoke_queue.py    # queue_revoke(): enqueues the revoke job
│   │   └── adapters/
│   │       ├── discovery.py       # protected-resource + auth-server metadata
│   │       ├── registration.py    # dynamic client registration
│   │       ├── token_client.py    # code exchange, refresh, revoke (RFC 6749/7009)
│   │       ├── client_store.py    # OAuthClientResolver: static from env, DCR from DB
│   │       ├── account_info.py    # AccountInfoRouter: picks the connector's `account.from` source
│   │       └── responses.py       # small helpers for an app's HTTP answers
│   │
│   ├── tools/                     # list, call, MCP client, naming, schemas, breaker
│   │   ├── domain/
│   │   │   ├── tool_names.py      # expose_name(), NAME_RE
│   │   │   ├── schemas.py         # trim_schema(), validate_args() (stdlib JSON-Schema subset)
│   │   │   ├── results.py         # ContentPart, truncate_text(), flatten_content()
│   │   │   └── policy.py          # decide_call(): allowed / needs_confirmation / refused
│   │   ├── use_cases.py           # ListUserTools, CallTool
│   │   └── adapters/
│   │       ├── mcp/
│   │       │   ├── session_factory.py # McpSessionFactory (per call), later PooledSessionFactory
│   │       │   ├── remote_adapter.py  # RemoteMcpAdapter implements ConnectorAdapter
│   │       │   └── mapping.py         # SDK types → ContentPart / ToolSpec
│   │       ├── resilience/
│   │       │   ├── breaker.py     # CircuitBreaker per app
│   │       │   ├── bulkhead.py    # asyncio.Semaphore per app
│   │       │   └── guard.py       # breaker + bulkhead around one call
│   │       ├── audit/
│   │       │   └── batch_writer.py # AuditSink: bounded queue → COPY/INSERT batches
│   │       └── native/            # later: google_drive.py implementing ConnectorAdapter
│   │
│   ├── actions/                   # pending writes and approval
│   │   ├── domain.py              # PendingAction state machine, render_summary()
│   │   └── use_cases.py           # CreatePendingAction, ApproveAction, DenyAction, GetAction, ExpireActions, StuckActions
│   │
│   ├── connections/               # list, disconnect, purge, deleted users
│   │   ├── domain.py              # Connection entity + state machine
│   │   └── use_cases/
│   │       ├── connections.py     # ListConnections, Disconnect
│   │       ├── purge.py           # PurgeUser (user.deleted), SweepDeleted
│   │       ├── deleted_users.py   # DeletedUsers: tombstones and the cache in front of them
│   │       └── convert.py         # ConnectionRecord → Connection
│   │
│   ├── platform/                  # shared kernel + everything that touches the outside
│   │   ├── errors.py              # ConnectorError + one subclass per error code        (pure)
│   │   ├── ids.py                 # ConnectionId, ActionId, UserId (NewType over UUID), AppId (str)   (pure)
│   │   ├── calendar.py            # IST day helpers                                     (pure)
│   │   ├── limits.py              # PlanLimits, can_connect(), can_write(), pick_usable_connections()   (pure)
│   │   ├── ports.py               # every Protocol (section 5.1)
│   │   ├── records.py             # DTOs crossing ports (ConnectionRecord, CredentialRecord, …)
│   │   ├── events.py              # OutboxEvent + builders for connector.* events
│   │   ├── context.py             # RequestContext(user_id, correlation_id, trace_id)
│   │   ├── aad.py                 # AAD builders for the sealed fields
│   │   ├── plan_gate.py           # PlanGate: limits with cache and fallback rules
│   │   ├── settings.py            # pydantic-settings + production guard
│   │   ├── wiring.py              # composition root: builds adapters, injects into use cases
│   │   ├── observability.py       # structlog, Prometheus, OpenTelemetry, Sentry setup
│   │   ├── redaction.py           # log processors that strip secrets
│   │   ├── metrics.py             # PrometheusMetrics (the Metrics port)
│   │   ├── probes.py              # readiness probes
│   │   ├── clock.py               # SystemClock
│   │   ├── uuid7.py               # uuid7 generator
│   │   ├── crypto/
│   │   │   ├── keyring.py         # parses CONNECTOR_ENCRYPTION_KEYS
│   │   │   ├── aesgcm_cipher.py   # SecretCipher (AES-256-GCM, AAD)
│   │   │   └── rekey.py           # ReencryptOldKeys
│   │   ├── db/
│   │   │   ├── engine.py          # async engine, pool sizing
│   │   │   ├── tables.py          # SQLAlchemy Core tables
│   │   │   ├── uow.py             # SqlUnitOfWork
│   │   │   ├── partitions.py      # create next months, drop old
│   │   │   └── repos/
│   │   │       ├── connections.py
│   │   │       ├── credentials.py
│   │   │       ├── actions.py
│   │   │       ├── housekeeping.py
│   │   │       └── plumbing.py    # outbox, inbox, jobs, idempotency, tool calls, events
│   │   ├── valkey/
│   │   │   ├── client.py
│   │   │   ├── keys.py            # every key builder in one file (section 9)
│   │   │   ├── oauth_state.py     # OAuthStateStore
│   │   │   ├── tool_cache.py      # ToolCache with generation counters
│   │   │   ├── meta_cache.py, limits_cache.py, deleted_user_cache.py, write_counter.py
│   │   │   ├── locks.py           # DistributedLock (SET NX PX + token-checked release)
│   │   │   ├── rate_limit.py      # RateLimiter, ConcurrencyLimiter
│   │   │   └── scripts/
│   │   │       ├── token_bucket.lua
│   │   │       ├── semaphore_acquire.lua
│   │   │       ├── semaphore_release.lua
│   │   │       └── unlock.lua
│   │   ├── http/
│   │   │   └── outbound.py        # OutboundHttp: httpx factory with host allow-list, timeouts, redaction
│   │   ├── billing/
│   │   │   └── grpc_client.py     # EntitlementsClient → PlanLimits
│   │   └── kafka/
│   │       ├── producer.py
│   │       ├── consumer.py        # generic loop: decode, inbox check, handler, commit, DLQ
│   │       ├── outbox_relay.py
│   │       ├── schemas.py         # produced (strict) and consumed (lenient) events
│   │       ├── codec.py, topics.py, tool_called.py
│   │       ├── user_consumer.py   # user.deleted → PurgeUser
│   │       └── dlq.py
│   │
│   ├── api/                       # routes and HTTP plumbing; reaches adapters only through platform/wiring.py
│   │   ├── __init__.py
│   │   ├── app_factory.py         # create_app(container): routers, middleware, lifespan
│   │   ├── deps.py                # FastAPI dependencies: container, RequestContext, uow
│   │   ├── errors.py              # ConnectorError → problem+json; unexpected → 500 with correlation id
│   │   ├── middleware/
│   │   │   ├── correlation.py     # X-Correlation-ID in/out, contextvars
│   │   │   ├── gateway_auth.py    # X-Gateway-Secret (constant-time, fails closed)
│   │   │   ├── service_auth.py    # Bearer per caller for /internal
│   │   │   └── body_limit.py      # 64 KiB for all routes
│   │   ├── idempotency.py         # IdempotentRoute (as organisation-service)
│   │   ├── health.py              # /healthz /readyz /metrics
│   │   ├── public/
│   │   │   ├── apps.py
│   │   │   ├── connect.py
│   │   │   ├── connections.py
│   │   │   ├── oauth_callback.py
│   │   │   ├── actions.py
│   │   │   └── models.py          # request/response pydantic models
│   │   └── internal/
│   │       ├── tools.py
│   │       ├── users.py
│   │       ├── ping.py
│   │       └── models.py
│   │
│   ├── jobs/
│   │   ├── __init__.py
│   │   ├── runner.py              # jobs table + SKIP LOCKED (copy billing's)
│   │   ├── scheduler.py           # cron-like schedule → enqueue
│   │   ├── gauge.py               # connection gauge
│   │   ├── worker_health.py       # worker /healthz on 8012
│   │   └── handlers/
│   │       ├── revoke.py
│   │       ├── proactive_refresh.py
│   │       └── housekeeping.py    # partitions, purge sweep, rekey, idempotency gc, expire and stuck actions, table counts
│   │
│   └── gen/                       # generated protobuf (billing), never edited
│
└── tests/
    ├── conftest.py
    ├── unit/                      # domain + app with in-memory fakes; no I/O; < 10 s total
    │   ├── domain/
    │   └── app/
    ├── property/                  # hypothesis: state machines, truncation, naming, schema trim
    ├── integration/               # Testcontainers Postgres, Valkey, Kafka + fake servers
    │   ├── test_connect_github.py
    │   ├── test_connect_notion.py
    │   ├── test_tools.py
    │   ├── test_refresh_race.py
    │   ├── test_purge.py
    │   └── test_outbox.py
    ├── contract/                  # internal API and event shapes vs contracts/*.json
    ├── live/                      # @pytest.mark.live, real Notion/GitHub, run by hand only
    ├── fakes/
    │   ├── ports.py               # in-memory implementations of every port
    │   ├── fake_mcp_server.py     # FastMCP app with search/fetch/create tools, auth check
    │   └── fake_oauth_server.py   # metadata, DCR, authorize, token (rotating refresh), revoke
    └── support/
        ├── factories.py
        └── clock.py               # FrozenClock
```

**Rules for the layout**

- One use case per class with one public `async def __call__` or `execute`. Use cases receive ports in `__init__` and nothing global.
- `records.py` DTOs are frozen dataclasses. Pydantic lives only in `api/*/models.py`, `platform/kafka/schemas.py` and `platform/settings.py`.
- Every Valkey key is built in `platform/valkey/keys.py`; every error code is defined in `platform/errors.py`; every metric is defined in `platform/observability.py`. A grep finds each one in a single place.
- `platform/wiring.py` builds a `Container` dataclass once per process. Tests build one with fakes.

---

## 4. Domain layer

Pure functions and immutable dataclasses; no I/O, no clock (time comes in as a parameter).

### 4.1 Catalogue types (`connectors/domain.py`)

```python
class Risk(StrEnum):
    READ = "read"
    WRITE = "write"


@dataclass(frozen=True)
class ToolSpec:
    remote_name: str
    risk: Risk
    user_selectable: bool = False
    description: str | None = None  # overrides the server's
    when_to_use: str = ""
    when_not_to_use: str = ""
    summary_template: str | None = None  # required when risk == WRITE


@dataclass(frozen=True)
class AccountSpec:  # connector.yaml `account:`
    source: str  # "http_get" | "token_response"
    url: str | None
    headers: Mapping[str, str]
    label: str  # field of the JSON answer / of the token response
    ref: str


@dataclass(frozen=True)
class AppSpec:
    app_id: str  # ^[a-z][a-z0-9]{1,19}$ = the folder name under connectors/
    name: str
    enabled: bool
    adapter: str  # "remote_mcp" | "native:<module>:<Class>"   (keys of the registries in connector/connectors/)
    auth: str  # "oauth_static" | "oauth_discovery"
    mcp_url: str | None
    allowed_hosts: frozenset[str]
    scopes: tuple[str, ...]
    authorize_url: str | None  # static only
    token_url: str | None  # static only
    revoke_kind: str | None  # "github_grant" | "rfc7009" | "none"
    tools: Mapping[str, ToolSpec]  # keyed by remote_name
    account: AccountSpec
    client_id_env: str  # NAMES of the env vars holding the OAuth client
    client_secret_env: str


@dataclass(frozen=True)
class Catalog:
    version: str
    apps: Mapping[str, AppSpec]

    def app(self, app_id: str) -> AppSpec: ...  # raises AppNotSupported
```

### 4.2 Connection state machine (`connections/domain.py`)

```
            connect ok                 refresh ok / reconnect ok
   (none) ───────────► ACTIVE ◄───────────────────────────┐
                         │                                │
              refresh fails / 2nd 401                     │
                         ▼                                │
                    NEEDS_REAUTH ─────────────────────────┘
                         │
   ACTIVE or NEEDS_REAUTH │ disconnect / purge
                         ▼
                      REVOKED   (terminal; a new connect creates a new row)
```

`Connection.transition(event: ConnEvent, now: datetime) -> Connection` raises `InvalidTransition` for anything not drawn. A property test walks random event sequences and checks two things: `REVOKED` is terminal, and `needs_reauth_since` is set only when the status is `NEEDS_REAUTH`.

### 4.3 Tokens (`oauth/domain/tokens.py`)

```python
@dataclass(frozen=True)
class TokenSet:
    access_token: str
    refresh_token: str | None
    expires_at: datetime | None              # None = does not expire (GitHub OAuth app)
    scope: str | None

def needs_refresh(t: TokenSet, now: datetime, skew: timedelta = timedelta(minutes=2)) -> bool
def merge_refresh(old: TokenSet, response: TokenSet) -> TokenSet   # keep old refresh token if the server sent none
```

`TokenSet.__repr__` returns `TokenSet(***)` so tokens never end up in a log or a traceback.

### 4.4 OAuth helpers (`oauth/domain/oauth.py`)

- `PkcePair.new() -> PkcePair`: 64-byte `secrets.token_urlsafe` verifier; S256 challenge via `hashlib`.
- `OAuthState.new() -> (raw: str, digest: str)`: 32 random bytes; only the SHA-256 digest is used as the storage key.
- `parse_www_authenticate(header: str) -> dict[str, str]`: extracts `resource_metadata`, tolerant of quoting.
- `host_allowed(url: str, allowed: frozenset[str]) -> bool`: https only, exact host or subdomain of an allowed host, no IP literals, no userinfo, default port only.
- `safe_return_to(path: str | None) -> str`: only `/settings/connectors` and paths under it; anything else becomes the default.

### 4.5 Tool names, schemas and results

- `expose_name(app_id, remote_name) -> str`: `f"{app_id}__{remote_name}"`, lower-cased, characters outside `[a-z0-9_-]` replaced with `_`. Raises if longer than 64 characters (the catalogue loader calls it at start, so a bad catalogue never boots).
- `split_name(exposed) -> (app_id, remote_name)` uses the catalogue's reverse map, never string splitting alone, because remote names can contain `__`.
- `trim_schema(schema, max_desc=200) -> dict`: removes `description` text over the limit, drops `examples`, inlines local `$ref`, and rejects schemas deeper than 8 levels or with more than 50 properties (`ToolSchemaTooLarge`; the tool is then hidden and logged).
- `validate_args(schema, args) -> list[str]`: a small validator covering `type`, `required`, `enum`, `properties`, `items`, `minLength`/`maxLength`, `minimum`/`maximum`. It's enough to catch planner mistakes; the app's server still validates in full.
- `flatten_content(parts) -> str` and `truncate_text(text, limit) -> (text, truncated, total_chars)`: text parts joined with blank lines; resource links rendered as `[link] title — uri`; images replaced with `[image omitted]`; cut at the last newline before `limit`.

### 4.6 Limits and policy

```python
@dataclass(frozen=True)
class PlanLimits:
    connectors: int                  # -1 unlimited
    connector_writes_per_day: int    # 0 = not in plan

def can_connect(limits: PlanLimits, live_count: int) -> bool
def pick_usable_connections(limits: PlanLimits, conns: Sequence[Connection]) -> list[Connection]
    # oldest `limits.connectors` live connections are usable; the rest are over the limit after a downgrade

class Decision(StrEnum): RUN = "run"; CONFIRM = "confirm"; REFUSE = "refuse"
def decide_call(tool: ToolSpec, limits: PlanLimits, writes_today: int) -> tuple[Decision, str | None]
```

### 4.7 Pending actions (`actions/domain.py`, phase 9)

```
PENDING ──approve──► APPROVED ──run ok──► DONE
   │                    └──────run fail──► FAILED
   ├──deny──► DENIED
   └──now > expires_at──► EXPIRED
```

`render_summary(template, args) -> str`: substitutes `{field}` or a dotted path such as `{pages.0.properties.title}` (dict keys and list indexes) from args, renders `(not set)` for a path that is missing, cuts each value to 80 characters, escapes control characters, and never substitutes a field the template doesn't name.

For a write tool the catalogue may set `forced_args` (merged into the frozen args when the action is created, so the user approves exactly what runs) and the app may set `mcp_write_headers` (sent only for the one approved call; `{tool}` is that write tool). Approval takes a slot of the IST day's write count (`conn:writes:{user}:{yyyymmdd}`, INCR with a database fallback and a seed from the database when the key is missing). A write whose request was sent and whose answer was lost ends `failed` with `OUTCOME_UNKNOWN` and counts as a write; it is never retried.

### 4.8 Errors (`platform/errors.py`)

```python
class ConnectorError(Exception):
    code: ClassVar[str]
    http_status: ClassVar[int]
    retryable: ClassVar[bool] = False

    def __init__(self, detail: str = "", **extra: Any) -> None: ...


class AppNotSupported(ConnectorError):
    code = "APP_NOT_SUPPORTED"
    http_status = 404


class ConnectorLimit(ConnectorError):
    code = "CONNECTOR_LIMIT"
    http_status = 403


class AlreadyConnected(ConnectorError):
    code = "ALREADY_CONNECTED"
    http_status = 409


class OAuthStateInvalid(ConnectorError):
    code = "OAUTH_STATE_INVALID"
    http_status = 400


class OAuthDenied(ConnectorError):
    code = "OAUTH_DENIED"
    http_status = 400


class OAuthExchangeFailed(ConnectorError):
    code = "OAUTH_EXCHANGE_FAILED"
    http_status = 502


class NotConnected(ConnectorError):
    code = "NOT_CONNECTED"
    http_status = 404


class AccountDeleted(ConnectorError):
    code = "USER_DELETED"  # the account was deleted; an old access token may still be valid at auth-service
    http_status = 403


class NeedsReauth(ConnectorError):
    code = "NEEDS_REAUTH"
    http_status = 409


class ToolNotAllowed(ConnectorError):
    code = "TOOL_NOT_ALLOWED"
    http_status = 403


class InvalidArgs(ConnectorError):
    code = "INVALID_ARGS"
    http_status = 422


class ToolFailed(ConnectorError):
    code = "TOOL_ERROR"
    http_status = 422  # MCP isError=true


class WriteNotInPlan(ConnectorError):
    code = "WRITE_NOT_IN_PLAN"
    http_status = 403


class RateLimited(ConnectorError):
    code = "RATE_LIMITED"
    http_status = 429
    retryable = True


class AppRateLimited(ConnectorError):
    code = "APP_RATE_LIMITED"
    http_status = 429
    retryable = True


class AppUnavailable(ConnectorError):
    code = "APP_UNAVAILABLE"
    http_status = 502
    retryable = True


class CallTimeout(ConnectorError):
    code = "TIMEOUT"
    http_status = 504
    retryable = True


class ActionExpired(ConnectorError):
    code = "ACTION_EXPIRED"
    http_status = 410


class ActionNotPending(ConnectorError):
    code = "ACTION_NOT_PENDING"
    http_status = 409


class ActionNotFound(ConnectorError):
    code = "ACTION_NOT_FOUND"  # unknown, or another user's: the same answer
    http_status = 404


class ActionAlreadyPending(ConnectorError):
    code = "ACTION_ALREADY_PENDING"  # a second write for the same message; the body has the first action_id
    http_status = 409


class ActionStale(ConnectorError):
    code = "ACTION_STALE"  # the app's schema changed between planning and approval
    http_status = 409


class OutcomeUnknown(ConnectorError):
    code = "OUTCOME_UNKNOWN"  # a write was sent and the answer lost
    http_status = 502


class AppMisconfigured(ConnectorError):
    code = "APP_MISCONFIGURED"
    http_status = 500


class WriteLimitReached(ConnectorError):
    code = "WRITE_LIMIT_REACHED"
    http_status = 429
    retryable = True  # daily write limit used up; the day is the IST calendar day (phase 9)
```

A unit test checks that every subclass has a unique `code` and that the HLD's error table lists every code.

---

## 5. Application layer: ports and use cases

### 5.1 Ports (`platform/ports.py`)

```python
class Clock(Protocol):
    def now(self) -> datetime: ...


class IdGenerator(Protocol):
    def new(self) -> UUID: ...  # UUIDv7


class SecretCipher(Protocol):
    def encrypt(self, plaintext: bytes, aad: bytes) -> Sealed: ...  # Sealed(key_id, blob)
    def decrypt(self, sealed: Sealed, aad: bytes) -> bytes: ...
    def current_key_id(self) -> str: ...


class UnitOfWork(Protocol):  # async context manager; commit/rollback
    connections: ConnectionRepo
    credentials: CredentialRepo
    oauth_clients: OAuthClientRepo
    conn_events: ConnectionEventRepo
    actions: ActionRepo
    outbox: OutboxRepo
    inbox: InboxRepo
    idempotency: IdempotencyRepo
    jobs: JobRepo

    async def commit(self) -> None: ...


class ConnectionRepo(Protocol):
    async def get(self, conn_id: UUID, *, for_update: bool = False) -> ConnectionRecord | None: ...
    async def get_live(self, user_id: UUID, app_id: str) -> ConnectionRecord | None: ...
    async def list_for_user(self, user_id: UUID, *, live_only: bool) -> list[ConnectionRecord]: ...
    async def insert(self, rec: ConnectionRecord) -> None: ...
    async def update_status(self, conn_id: UUID, status: ConnStatus, at: datetime) -> None: ...
    async def touch(
        self, conn_ids: Sequence[UUID], at: datetime
    ) -> None: ...  # last_used_at, batched


class CredentialRepo(Protocol):
    async def get(self, conn_id: UUID, *, for_update: bool = False) -> CredentialRecord | None: ...
    async def upsert(self, rec: CredentialRecord) -> None: ...
    async def delete(self, conn_id: UUID) -> None: ...
    async def iter_by_key(
        self, key_id: str, batch: int
    ) -> AsyncIterator[list[CredentialRecord]]: ...


class OAuthStateStore(Protocol):
    async def put(self, digest: str, payload: OAuthStatePayload, ttl_s: int) -> None: ...
    async def take(self, digest: str) -> OAuthStatePayload | None: ...  # GETDEL: single use


class ToolCache(Protocol):
    async def get_user_tools(self, user_id: UUID) -> list[ExposedTool] | None: ...
    async def set_user_tools(self, user_id: UUID, tools: list[ExposedTool], ttl_s: int) -> None: ...
    async def get_remote_tools(
        self, conn_id: UUID, catalog_version: str
    ) -> list[RemoteTool] | None: ...
    async def set_remote_tools(
        self, conn_id: UUID, catalog_version: str, tools: list[RemoteTool]
    ) -> None: ...
    async def bump_user_generation(self, user_id: UUID) -> None: ...


class DistributedLock(Protocol):
    def hold(self, key: str, ttl_ms: int, wait_ms: int) -> AbstractAsyncContextManager[bool]: ...


class RateLimiter(Protocol):
    async def take(self, bucket: str, key: str) -> RateDecision: ...  # allowed, retry_after_s


class ConcurrencyLimiter(Protocol):
    def slot(self, key: str, limit: int, ttl_ms: int) -> AbstractAsyncContextManager[bool]: ...


class EntitlementsPort(Protocol):
    async def limits_for(self, user_id: UUID) -> PlanLimits: ...  # raises BillingUnavailable


class OAuthDiscovery(Protocol):
    async def discover(self, app: AppSpec) -> AuthServerMeta: ...


class OAuthClientResolver(Protocol):
    async def client_for(self, app: AppSpec) -> OAuthClient: ...  # static, or DCR (registers once)


class TokenEndpoint(Protocol):
    async def exchange(
        self, app: AppSpec, client: OAuthClient, meta: AuthServerMeta, code: str, verifier: str
    ) -> TokenSet: ...
    async def refresh(
        self, app: AppSpec, client: OAuthClient, meta: AuthServerMeta, refresh_token: str
    ) -> TokenSet: ...
    async def revoke(
        self, app: AppSpec, client: OAuthClient, meta: AuthServerMeta, token: TokenSet
    ) -> None: ...


class AccountInfo(Protocol):
    async def label(self, app: AppSpec, token: TokenSet) -> AccountLabel: ...


class ConnectorAdapter(Protocol):  # one per AdapterKind
    async def list_tools(self, app: AppSpec, token: TokenSet) -> list[RemoteTool]: ...
    async def call_tool(
        self, app: AppSpec, token: TokenSet, name: str, args: Mapping[str, Any], timeout_s: float
    ) -> RemoteResult: ...


class AuditSink(Protocol):
    def record(self, row: ToolCallRecord) -> None: ...  # non-blocking


class Metrics(Protocol):  # thin wrapper so use cases stay pure
    def tool_call(self, app: str, tool: str, status: str, seconds: float) -> None: ...
    def oauth(self, app: str, result: str) -> None: ...
    def refresh(self, app: str, result: str) -> None: ...
```

### 5.2 Records (`platform/records.py`)

Frozen dataclasses: `ConnectionRecord`, `CredentialRecord` (sealed blobs, not plaintext), `OAuthClient`, `AuthServerMeta`, `OAuthStatePayload(user_id, app_id, verifier, return_to, connection_id | None, created_at)`, `RemoteTool(name, description, input_schema)`, `RemoteResult(parts, is_error)`, `ExposedTool`, `ToolCallRecord`, `ActionRecord`, `AccountLabel(label, ref)`.

### 5.3 Use cases

Each section lists the signature, the steps in order, and what is locked or written.

#### `StartConnect` (`oauth/use_cases/connect.py`)

```python
async def __call__(self, ctx: RequestContext, app_id: str, return_to: str | None) -> AuthorizeUrl
```

1. `app = catalog.app(app_id)`; refuse if `not app.enabled`.
2. `limits = await plan_gate.limits_for(ctx.user_id)`. If billing is down and there are no last known limits, refuse with `AppUnavailable("billing")`.
3. In a read-only UoW: `live = list_for_user(live_only=True)`; `AlreadyConnected` if `app_id` is among them; `ConnectorLimit` if `not can_connect(limits, len(live))`.
4. `meta = await discovery.discover(app)` (cached 1 h in Valkey); `client = await clients.client_for(app)`.
5. `pkce, (raw, digest) = PkcePair.new(), OAuthState.new()`; `state_store.put(digest, payload, ttl=600)`.
6. Build the URL: `response_type=code`, `client_id`, `redirect_uri`, `state=raw`, `code_challenge`, `code_challenge_method=S256`, `scope` if any, `resource=app.mcp_url` when `auth == OAUTH_DISCOVERY`.
7. `metrics.oauth(app_id, "started")`.

#### `CompleteConnect`

```python
async def __call__(self, raw_state: str, code: str | None, error: str | None) -> RedirectTarget
```

1. `payload = await state_store.take(sha256(raw_state))` → `OAuthStateInvalid` if `None`. Always runs first, so a reused state can't do anything.
2. `error == "access_denied"` → `OAuthDenied`.
3. `tokens = await token_endpoint.exchange(...)`; `label = await account_info.label(app, tokens)`.
4. UoW transaction:
   - `payload.connection_id` set (reconnect): `connections.get(for_update=True)`; must belong to `payload.user_id`; transition `REAUTH_OK`; `credentials.upsert`.
   - else: re-check the limit and `get_live` **inside the transaction**. The partial unique index is the final guard: a unique violation is mapped to `AlreadyConnected`, and the new tokens are revoked at the app by a job.
   - `conn_events.insert(kind="connected"|"reconnected")`; `outbox.add(connector.connected)`; commit.
5. `tool_cache.bump_user_generation(user_id)`.
6. Fire-and-forget warm-up: `list_tools` for this connection (errors only logged).
7. Return `{FRONTEND_URL}{safe_return_to(payload.return_to)}?connected={app_id}`. On any `ConnectorError` the API layer redirects with `?error={code}` instead.

#### `TokenService.get_fresh_token` (`oauth/use_cases/token_service.py`)

```python
async def get_fresh_token(self, conn: ConnectionRecord, *, force: bool = False) -> TokenSet
```

1. Read and decrypt `credentials` (AAD = `credentials:{conn.id}:{conn.user_id}`).
2. If `not force and not needs_refresh(tokens, now)`, return them.
3. `async with lock.hold(keys.refresh_lock(conn.id), ttl_ms=15000, wait_ms=5000) as got:`
   - Not `got` → re-read the credentials; if another replica refreshed them, return the new tokens; otherwise raise `AppUnavailable` (retryable).
   - Re-read inside the lock (double-checked). If they are fresh now, return them.
   - No refresh token → `NeedsReauth`.
   - `new = merge_refresh(old, await token_endpoint.refresh(...))`.
   - UoW: `credentials.upsert(sealed(new))`, `conn_events.insert("refreshed")`, commit.
   - On `invalid_grant` / 400 / 401 from the token endpoint: UoW `update_status(NEEDS_REAUTH)` + `conn_events("refresh_failed")` + `outbox(connector.needs_reauth)`, commit, `bump_user_generation`, raise `NeedsReauth`.
   - On 5xx or timeout: raise `AppUnavailable`; the status stays the same.

#### `ListUserTools` (`tools/use_cases.py`)

```python
async def __call__(self, user_id: UUID) -> list[ExposedTool]
```

1. `cached = await tool_cache.get_user_tools(user_id)`; return if hit (the key includes the user's generation, section 9).
2. **Singleflight**: concurrent misses for the same user in this replica share one computation (`asyncio` future map, cleared when it finishes).
3. `conns = live connections`; `limits` (from the cache; if billing is down, the last known value, else `PlanLimits(connectors=-1, writes=0)` for listing only); `usable = pick_usable_connections(limits, [c for c in conns if c.status == ACTIVE])`.
4. For each usable connection, **in parallel** (`asyncio.gather`, each with a 4 s timeout, guarded by the app's breaker):
   - `remote = tool_cache.get_remote_tools(conn.id, catalog.version)` or `adapter.list_tools(app, await token_service.get_fresh_token(conn))`, then `set_remote_tools` (TTL 15 min).
   - Keep only names in `app.tools`; `trim_schema`; `expose_name`; apply catalogue description and `when_to_use` overrides.
   - A failure for one app drops that app's tools only (logged, metric) and never fails the whole list.
5. Order: read tools before write tools, then catalogue order; cap at `MAX_TOOLS_PER_USER` (12).
6. `set_user_tools(user_id, tools, ttl=300)`; return. Write tools are included only if `limits.connector_writes_per_day != 0`.

#### `CallTool`

```python
async def __call__(self, cmd: CallToolCommand) -> CallOutcome   # Ok(content, truncated, chars) | NeedsConfirmation(action_id, summary)
```

1. `app_id, remote = catalog.split(cmd.tool)`; `spec = app.tools.get(remote)` → `ToolNotAllowed` if missing.
2. `conn = get_live(user_id, app_id)` → `NotConnected`; `NEEDS_REAUTH` → `NeedsReauth`; not in `pick_usable_connections` → `ConnectorLimit`.
3. `schema` from the remote-tools cache (or a fresh `list_tools`) → `errors = validate_args(schema, cmd.args)` → `InvalidArgs`.
4. `rate_limiter.take("tool_calls_user", user_id)` → `RateLimited`; `async with concurrency.slot(keys.user_calls(user_id), limit=3, ttl_ms=20000)` → `RateLimited` if no slot.
5. `decision = decide_call(spec, limits, writes_today)`. `CONFIRM` → `CreatePendingAction` (phase 9) and return `NeedsConfirmation`. `REFUSE` → the matching error.
6. `token = await token_service.get_fresh_token(conn)`.
7. `async with bulkhead(app_id), breaker(app_id):` call `adapter.call_tool(app, token, remote, args, timeout_s=10)`.
   - `AppAuthError` (401) on the first attempt → `get_fresh_token(conn, force=True)` and retry **once**; a second one → mark `NEEDS_REAUTH` (as in the token service) and raise `NeedsReauth`.
   - `AppRateLimited` (429) → raise with `retry_after`; no retry.
   - Timeout → `CallTimeout`; 5xx or connection error → `AppUnavailable`. Both count as breaker failures.
8. `result.is_error` → `ToolFailed(detail=truncated text)`. This doesn't count as a breaker failure: the app is up, but the call itself was wrong.
9. `text, truncated, total = truncate_text(flatten_content(result.parts), settings.tool_result_max_chars)`.
10. `audit.record(...)` (non-blocking) and `connections.touch` (batched by the audit writer); `metrics.tool_call(...)`; return `Ok`.

The total time budget is 12 s (section 12).

After a plan change (for example Free to Pro), write tools appear in or disappear from `tools/list` when the user's tool-list cache expires (up to 5 minutes), while approving an action re-checks the plan live, so nothing unsafe can run on a stale list.

#### `Disconnect` / `RevokeAtApp` / `PurgeUser`

- `Disconnect(ctx, conn_id)`: UoW `get(for_update)` → must belong to the user, else `NotConnected`. Then transition `DISCONNECT`, move the sealed credentials into a `revoke` job payload (still encrypted), `credentials.delete`, `conn_events("revoked")`, outbox `connector.disconnected`, commit. Finally `bump_user_generation`.
- `RevokeAtApp(job)`: decrypt, call `token_endpoint.revoke` (GitHub grant API, or RFC 7009). It retries with backoff up to 6 times over 24 h, then gives up and logs. The job payload is deleted when the job finishes either way.
- `PurgeUser(user_id, event_id)`: look at `processed_events` for `event_id` (read only). Write the `deleted_users` tombstone first and refresh its cache. Then, one unit of work per connection, `Disconnect` logic for every live connection (actor `system`, reason `purge`, event kind `purged`, account label, reference and scopes stripped), then strip labels from the user's other connections and `connection_events`, delete their `idempotency_keys`, set `tool_calls.user_id = NULL` in batches of 1,000 rows (`connector_null_tool_call_user`), delete `pending_actions` (Phase 9), and in the last unit of work set `purged_at` and write `processed_events`, so a redelivery after a crash repeats only what is left. Then `bump_user_generation`. `purge_sweep` runs it again with the event id `sweep:<date>:<user_id>` for any tombstoned user that still has a live connection, credentials, audit rows with their id, or no `purged_at`.
- **Tombstones** (`deleted_users`, never deleted): connect start, reconnect, the OAuth callback, `tools/list` (returns `[]`) and `tools/call` refuse a tombstoned user with `USER_DELETED` (403); `GET /apps` and `GET /connections` show nothing connected. The answer is cached in Valkey (`conn:deleted:{user_id}`, 1 h for deleted, 60 s for not deleted); with Valkey down the table is read.

#### `PlanGate` (`platform/plan_gate.py`)

- `limits_for(user_id)`: Valkey cache `conn:limits:{user_id}` for 60 s → else billing `GetEntitlements` (1 s timeout, one retry) → cache it.
- Billing down: use the last known value if it's under 24 h old (`conn:limits:last:{user_id}`). If there's none: connecting refuses, listing uses `connectors=-1, writes=0`, and calls on existing connections are allowed but writes are refused.

---

## 6. Adapters

### 6.1 Connector loader (`connectors/loader.py`, `connectors/manifest.py`)

Each app is a folder `connectors/<id>/` with `connector.yaml` (sign-in `auth`, `account`, `revoke`, `mcp`, `tools` with their risk) and `tools.md` (one `## <tool name>` section per tool with `description`, `when_to_use`, `when_not_to_use`, `user_description`). Folders starting with `_` (the template) are skipped.

1. Read `CONNECTORS_DIR` (default `connectors`). For each folder, merge the `tools.md` text into the tools and validate with `connectors/connector.schema.json`, which requires a `summary_template` on every write tool. The `id` must equal the folder name.
2. Check the kind names against the registries (section 6.4): `auth.kind`, `account.from`, `revoke.kind`, `mcp.adapter` (`native:<module>:<Class>` must import). Each kind lists the fields it needs. Check that `mcp.allowed_hosts` cover `mcp.url`, `auth.authorize_url`, `auth.token_url`, `account.url` and `revoke.url`.
3. Build the `domain.Catalog`; compute the reverse name map; call `expose_name` for every tool (fails at start if a name is too long or collides).
4. Every problem is collected and starts with the file and the field (`connectors/github/connector.yaml: auth.kind: unknown 'x' (known: ...)`, `connectors/github/tools.md:12: ...`), so a bad connector stops the start and says where to look.
5. `CONNECTOR_DISABLED_APPS=github,notion` in env turns apps off without a deploy (kill switch).
6. `catalog_version` is a hash (sha256, 16 hex characters) of every loaded `connector.yaml` and `tools.md` (line endings normalised). It is exposed where the old hand-written version was (`GET /apps`, `/internal/v1/tools/list`, `connections.catalog_version`) and invalidates the remote-tools cache keys automatically.
7. The catalogue is loaded once per process. Changing it means a restart.

### 6.2 Crypto (`platform/crypto/`)

- `keyring.py`: `CONNECTOR_ENCRYPTION_KEYS="k2:<b64 32 bytes>,k1:<b64>"`; the first key is current; key ids match `^[a-z0-9]{1,8}$`; duplicate ids or wrong lengths fail at start.
- `aesgcm_cipher.py`: `cryptography.hazmat.primitives.ciphers.aead.AESGCM`; blob = `nonce(12) || ciphertext+tag`; stored as `bytea` with `key_id` in its own column.
- AAD strings (constant, in `platform/aad.py`): `credentials:{conn_id}:{user_id}:{field}`, `oauth_client:{app_id}`, `action_args:{action_id}:{user_id}`, `action_result:{action_id}:{user_id}`.
- Later `kms_envelope_cipher.py`: a per-row data key encrypted by AWS KMS. Same port, so no change to use cases.

### 6.3 Outbound HTTP (`platform/http/outbound.py`)

```python
class OutboundHttp:
    def client(self, app: AppSpec, *, timeout: httpx.Timeout) -> httpx.AsyncClient
```

- Shared `httpx.AsyncClient` per app per process with `limits=httpx.Limits(max_connections=50, max_keepalive_connections=20)`, HTTP/2 off (simpler debugging), `follow_redirects=False`.
- A request hook rejects any URL failing `host_allowed(url, app.allowed_hosts)` with `AppMisconfigured`, **before** DNS.
- A response hook rejects redirects to other hosts. `User-Agent: GranthanAI-Connector/<version>`.
- Never logs request or response bodies. Logs only method, host, path template, status and duration.

### 6.4 OAuth (`oauth/adapters/`)

| File | Does | Cache |
| --- | --- | --- |
| `discovery.py` | Picks the connector's sign-in kind (`connectors/auth_kinds.py`) and caches what it fetched. `oauth_static`: the URLs in `connector.yaml`. `oauth_discovery`, in order: (1) `GET mcp_url` without a token and read `resource_metadata` from the 401's `WWW-Authenticate`; (2) the path-inserted RFC 9728 URL `https://host/.well-known/oauth-protected-resource/<mcp path>`; (3) the same document at the host root. Notion serves it at the **host root**. Then `<issuer origin>/.well-known/oauth-authorization-server` (falls back to `openid-configuration`). Needs `authorization_endpoint` and `token_endpoint`; `S256` if `code_challenge_methods_supported` is present. **Every URL, including those the server returns, passes `host_allowed` before a request is made to it** | Valkey `conn:oauth:meta:{app_id}` 1 h |
| `registration.py` (`ClientResolver`) | Static clients from the two env vars `connector.yaml` names (`auth.client_id_env`, `auth.client_secret_env`; the first-release names `<ID>_CLIENT_ID/SECRET` still work with a warning). Discovery apps: the current row of `oauth_clients`; if there is none, register **once** under `conn:lock:dcr:{app_id}`: POST to `registration_endpoint` with `client_name`, **every** redirect URI (`OAUTH_CALLBACK_URL` + `OAUTH_EXTRA_REDIRECT_URIS`), `grant_types: [authorization_code, refresh_token]`, `response_types: [code]`, `token_endpoint_auth_method: none`. Stored per (app, client id), one current. **Never re-registered automatically**: re-registering orphans the grants made under the old client, and a refresh with a client id that differs from the grant's is `invalid_grant`. If the current client's redirect URIs do not include `OAUTH_CALLBACK_URL`, connecting is refused (`APP_MISCONFIGURED`); `scripts/oauth_client.py register` is the deliberate way to add a client. No `registration_endpoint`: the same two env vars as a `manual` client, else `APP_MISCONFIGURED` | DB |
| `token_client.py` (`TokenClient`) | Form-encoded POST; `Accept: application/json`; `grant_type` and `resource` (RFC 8707, unless `connector.yaml` says `auth.send_resource: false`) for discovery apps; no client secret unless registration returned one. Errors: `invalid_grant` -> `RefreshRejected` (final), `invalid_client` -> `ClientRejected` (client broken), `temporarily_unavailable`, 5xx, timeouts -> `AppUnavailable`, 429 -> `AppRateLimited`. Revoke goes to the connector's `revoke.kind` strategy (`connectors/revoke_kinds.py`): `github_grant` = `DELETE <revoke.url>` with `{client_id}` filled in (basic auth, body `{"access_token": …}`; 204, 404 and 422 mean done); `rfc7009` = `POST revocation_endpoint` when the app publishes one; `none` (Notion documents no revocation endpoint) queues no revoke job and the UI tells the user to remove GranthanAI in the app | — |
| `account_info.py` | Picks the connector's `account.from` source (`connectors/account_sources.py`). `http_get`: `GET account.url` with the bearer token, `account.label` and `account.ref` name fields of the answer (GitHub: `login`, `id`). `token_response`: fields of the token response (Notion: `workspace_name`, else "<name> workspace", and `workspace_id`) | — |

Notion facts the design relies on (Notion's MCP client guide, read 1 Dec 2026; confirm with the live check):
access tokens last about 8 hours; **every refresh rotates the refresh token**, and a grant keeps the current and the
previous one (reusing an older one revokes the whole grant), which is why one refresh at a time runs under a lock and
the new tokens are committed inside it; refresh tokens expire after 30 days without a successful refresh and 180 days
after first authorization, so `proactive_refresh` also refreshes any active connection not refreshed for 21 days.

### 6.5 MCP (`tools/adapters/mcp/`)

```python
class PerCallSessionFactory:  # implements McpSessionFactory
    @asynccontextmanager
    async def open(
        self, app: AppSpec, token: TokenSet, timeout_s: float
    ) -> AsyncIterator[ClientSession]:
        async with streamablehttp_client(
            app.mcp_url,
            headers={"Authorization": f"Bearer {token.access_token}"},
            timeout=timeout_s,
            sse_read_timeout=timeout_s,
        ) as (read, write, _):
            async with ClientSession(read, write) as session:
                await session.initialize()
                yield session
```

The SDK's function name changes between versions (`streamablehttp_client` / `streamable_http_client`); pin the SDK and wrap it here only.

- `RemoteMcpAdapter.list_tools`: `session.list_tools()`, following `nextCursor` up to 5 pages, mapped to `RemoteTool`.
- `RemoteMcpAdapter.call_tool`: `session.call_tool(name, arguments)` under `asyncio.timeout(timeout_s)`; maps `content` (TextContent, ResourceLink, EmbeddedResource with text, ImageContent) and `isError` to `RemoteResult`. Uses `structuredContent`, serialised as compact JSON, only when there are no text parts.
- Error mapping: an HTTP 401 from the transport → `AppAuthError`; 429 → `AppRateLimited(retry_after from header)`; 5xx, connection refused, TLS errors → `AppUnavailable`; `TimeoutError` → `CallTimeout`.
- `PooledSessionFactory` (phase 10): `dict[(conn_id, token_hash)] → (session, last_used)`, max 200 sessions per replica (LRU), idle close at 5 minutes, dropped on any transport error or token change. Swapped in by `platform/wiring.py` when `MCP_SESSION_POOL=true`.

### 6.6 Resilience (`tools/adapters/resilience/`)

- `CircuitBreaker(app_id)`: rolling window of the last 20 calls. It opens when at least 10 calls have happened and ≥ 50% failed, or after 5 failures in a row. It stays open for 30 s (then `AppUnavailable` is raised at once, without calling the app), then half-open lets 1 probe call through. State is per process; metric `connector_breaker_state{app}`.
- `Bulkhead(app_id)`: `asyncio.Semaphore(APP_MAX_CONCURRENCY=50)` per replica. If no slot is free within 2 s → `AppUnavailable("busy")`.

### 6.7 Billing (`platform/billing/grpc_client.py`)

`grpc.aio` channel created once, metadata `authorization: Bearer CONN_BILLING_TOKEN` and `x-correlation-id`, deadline 1 s, one retry on `UNAVAILABLE`. Maps `Entitlements.limits["connectors"]` and `["connector_writes_per_day"]`; a missing key means billing's `plans.yaml` is older, so it is treated as Free (1 and 0) and a warning is logged.

### 6.8 Audit writer (`tools/adapters/audit/batch_writer.py`)

- `asyncio.Queue(maxsize=10_000)`. `record()` uses `put_nowait`; when the queue is full the row is dropped and `connector_audit_dropped_total` goes up.
- A background task flushes every 1 s or every 100 rows with one multi-row `INSERT` into `tool_calls` (partition chosen by Postgres), plus one `UPDATE connections SET last_used_at` per distinct connection.
- Flushes on shutdown (lifespan) with a 5 s limit.

### 6.9 Kafka (`platform/kafka/`)

Copied from billing: `producer.py` (idempotent producer, `acks=all`), `outbox_relay.py` (polls `outbox` with `FOR UPDATE SKIP LOCKED`, batch 200, marks sent), `consumer.py` (decode → inbox check → handler in UoW → commit offset; after 5 failures → `connector.dlq`), `schemas.py`.

---

## 7. API layer

### 7.1 App factory and middleware order

`create_app(container)` adds, outermost first:

1. `CorrelationMiddleware`: reads or creates `X-Correlation-ID`, binds structlog contextvars, echoes it in the response.
2. `BodyLimitMiddleware`: 64 KiB.
3. `GatewayAuthMiddleware` on `/connectors/v1/*` except `/connectors/v1/oauth/callback`: constant-time compare against `GATEWAY_SHARED_SECRET` (comma-separated for rotation); missing or wrong → 401, nothing else runs. Reads `X-User-Id` (UUID) into `RequestContext`.
4. `ServiceAuthMiddleware` on `/internal/*`: `Authorization: Bearer` matched against `INTERNAL_SERVICE_TOKENS` (`llm:…,admin:…`); sets `ctx.caller`. Route-level dependency `require_caller("llm")`.
5. Exception handlers: `ConnectorError` → problem+json `{type, title, status, code, detail, correlation_id, retry_after?}`; `RequestValidationError` → 422 `INVALID_REQUEST`; anything else → 500 `INTERNAL` (Sentry, no detail leaked).

Lifespan: start the audit writer and warm the catalogue on start; drain HTTP, flush audit, close httpx clients, close the gRPC channel and dispose the DB engine on stop.

### 7.2 Public routes (`api/public/*`)

The gateway serves everything under `/api/v1`, so a browser or the frontend sees these as `/api/v1/connectors/<rest>`; connector-service itself serves `/connectors/v1/<rest>`. The public OAuth callback is `GET /api/v1/connectors/oauth/callback`.

| Method and path | Handler | Request | Response |
| --- | --- | --- | --- |
| `GET /connectors/v1/apps` | `ListApps` | — | `{catalog_version, connections_used, connections_allowed, limits_known, apps: [{app_id, name, enabled, status: not_connected\|active\|needs_reauth, connection_id?, account_label?, revoke_at_app}]}` |
| `POST /connectors/v1/apps/{app_id}/connect` | `StartConnect` (idempotent) | `{return_to?}` | `{authorize_url}` |
| `GET /connectors/v1/oauth/callback` | `CompleteConnect` | `code`, `state`, `error?` query | `302` to the frontend; `Cache-Control: no-store`; `Referrer-Policy: no-referrer` |
| `GET /connectors/v1/connections` | `ListConnections` | — | `{connections: [{id, app_id, status, account_label, created_at, last_used_at}]}` |
| `POST /connectors/v1/connections/{id}/reconnect` | `StartReconnect` (idempotent) | — | `{authorize_url}` |
| `DELETE /connectors/v1/connections/{id}` | `Disconnect` | — | `204` |
| `GET /connectors/v1/actions/{id}` | `GetAction` | — | `{id, status, summary, app_id, result_text?, error_code?}` (phase 9) |
| `POST /connectors/v1/actions/{id}/approve` · `/deny` | `ApproveAction` · `DenyAction` (idempotent) | — | `{id, status}` |

### 7.3 Internal routes (`api/internal/*`)

```python
class ListToolsIn(BaseModel):
    user_id: UUID


class ToolOut(BaseModel):
    name: str
    app_id: str
    description: str
    parameters: dict[str, Any]
    when_to_use: str = ""
    when_not_to_use: str = ""
    user_description: str = ""
    user_selectable: bool = False
    risk: Literal["read", "write"]


class ListToolsOut(BaseModel):
    catalog_version: str
    tools: list[ToolOut]


class CallToolIn(BaseModel):
    user_id: UUID
    tool: str = Field(pattern=r"^[a-z0-9_-]{3,64}$")
    args: dict[str, Any] = Field(default_factory=dict)
    request_message_id: str | None = None
    conversation_id: str | None = None
    trace_id: str | None = None


class CallToolOk(BaseModel):
    status: Literal["ok"] = "ok"
    app_id: str
    tool: str
    content: str
    truncated: bool
    result_chars: int


class CallToolConfirm(BaseModel):
    status: Literal["confirmation_required"] = "confirmation_required"
    action_id: UUID
    app_id: str
    summary: str
    expires_at: datetime
```

| Method and path | Caller | Notes |
| --- | --- | --- |
| `POST /internal/v1/tools/list` | llm | p99 target 30 ms on a cache hit |
| `POST /internal/v1/tools/call` | llm | 200 with `CallToolOk` or `CallToolConfirm`; errors as problem+json |
| `GET /internal/v1/users/{user_id}/summary` | admin | `{connections: [{app_id, status, created_at, last_used_at}]}` |
| `GET /internal/ping` | any | `{caller}` |

`scripts/gen_contracts.py` writes these models to `contracts/internal-api.openapi.json`. llm-service's contract test loads that file, so a breaking change fails llm-service's CI rather than production.

### 7.4 Idempotency

`IdempotentRoute` from organisation-service: key = (`user_id`, route, `Idempotency-Key`); the stored response is replayed for 24 h; the same key with a different body → 422 `IDEMPOTENCY_MISMATCH`. Used on `connect`, `reconnect`, `approve` and `deny`. `DELETE` is naturally idempotent (a second call → 204).

---

## 8. Database

### 8.1 Migrations

**`0001_core`**

```sql
CREATE TYPE conn_status AS ENUM ('active', 'needs_reauth', 'revoked');

CREATE TABLE oauth_clients (
  app_id           text PRIMARY KEY,
  client_id        text NOT NULL,
  client_secret    bytea,                       -- sealed; NULL for public clients
  key_id           text,
  source           text NOT NULL CHECK (source IN ('dcr')),
  auth_server_meta jsonb NOT NULL,
  registered_at    timestamptz NOT NULL
);

CREATE TABLE connections (
  id                  uuid PRIMARY KEY,
  user_id             uuid NOT NULL,
  app_id              text NOT NULL,
  status              conn_status NOT NULL,
  account_label       text,
  account_ref         text,
  scopes              text,
  catalog_version     text NOT NULL,
  created_at          timestamptz NOT NULL,
  last_used_at        timestamptz,
  needs_reauth_since  timestamptz,
  revoked_at          timestamptz,
  CHECK ((status = 'needs_reauth') = (needs_reauth_since IS NOT NULL)),
  CHECK ((status = 'revoked') = (revoked_at IS NOT NULL))
);
CREATE UNIQUE INDEX connections_one_live_per_app ON connections (user_id, app_id) WHERE status <> 'revoked';
CREATE INDEX connections_user_live ON connections (user_id) WHERE status <> 'revoked';
CREATE INDEX connections_refresh_scan ON connections (last_used_at) WHERE status = 'active';

CREATE TABLE credentials (
  connection_id   uuid PRIMARY KEY REFERENCES connections (id) ON DELETE CASCADE,
  access_token    bytea NOT NULL,
  refresh_token   bytea,
  key_id          text NOT NULL,
  expires_at      timestamptz,
  updated_at      timestamptz NOT NULL
);
CREATE INDEX credentials_key_id ON credentials (key_id);
CREATE INDEX credentials_expiring ON credentials (expires_at) WHERE expires_at IS NOT NULL;

CREATE TABLE connection_events (
  id             uuid PRIMARY KEY,
  connection_id  uuid NOT NULL REFERENCES connections (id),
  user_id        uuid,
  kind           text NOT NULL,
  details        jsonb NOT NULL DEFAULT '{}',
  correlation_id text,
  at             timestamptz NOT NULL
);
CREATE INDEX connection_events_conn ON connection_events (connection_id, at DESC);
```

**`0002_plumbing`**: `outbox`, `processed_events`, `idempotency_keys` and `jobs`, the same columns as billing-service (copy the DDL). Add `jobs.payload_sealed bytea` for revoke jobs.

**`0003_tool_calls_partitioned`**

```sql
CREATE TABLE tool_calls (
  id                 uuid NOT NULL,
  at                 timestamptz NOT NULL,
  user_id            uuid,
  connection_id      uuid,
  app_id             text NOT NULL,
  tool               text NOT NULL,
  risk               text NOT NULL,
  status             text NOT NULL,          -- ok | confirmation_required | <error code>
  latency_ms         integer NOT NULL,
  result_chars       integer,
  truncated          boolean NOT NULL DEFAULT false,
  request_message_id text,
  trace_id           text,
  PRIMARY KEY (id, at)
) PARTITION BY RANGE (at);
CREATE INDEX tool_calls_user_at ON tool_calls (user_id, at DESC);
CREATE INDEX tool_calls_app_status_at ON tool_calls (app_id, status, at DESC);
-- insert-only for connector_app: no UPDATE/DELETE grants; purge uses a SECURITY DEFINER function
-- that only sets user_id = NULL; retention drops partitions as connector_migrator.
```

Partitions are created three months ahead by the `partitions` job, and partitions older than 3 months are dropped.

**`0004_oauth_client_grants`** (phase 5): `oauth_clients` primary key becomes `(app_id, client_id)` and gains `redirect_uris`, `issuer`, `is_current` (one per app) and `broken_at`; `connections` gains `oauth_client_id` and `first_authorized_at`. A grant is refreshed with the client it was issued to; a changed redirect URI never triggers a silent re-registration.

**`0005_deleted_users`** (phase 7): `deleted_users(user_id pk, event_id, deleted_at, purged_at)`, one row per deleted account, kept forever. It lets connect, the OAuth callback, tool list and tool call refuse a user whose access token auth-service still honours, and lets `purge_sweep` clean up what appears after a purge.

**`0006_pending_actions`** (phase 9; the DDL below plus `forced_args_applied boolean NOT NULL DEFAULT false`, `result_url text`, the unique index `pending_actions_one_per_message ON (user_id, request_message_id) WHERE status = 'pending' AND request_message_id IS NOT NULL`, and the function `connector_delete_user_actions(uuid)`; `connector_app` has SELECT, INSERT and UPDATE only)

```sql
CREATE TYPE action_status AS ENUM ('pending','approved','denied','expired','done','failed');
CREATE TABLE pending_actions (
  id                 uuid PRIMARY KEY,
  user_id            uuid NOT NULL,
  connection_id      uuid NOT NULL REFERENCES connections (id),
  tool               text NOT NULL,
  args               bytea NOT NULL,           -- sealed
  key_id             text NOT NULL,
  summary            text NOT NULL,
  status             action_status NOT NULL,
  result             bytea,                    -- sealed
  error_code         text,
  request_message_id text,
  conversation_id    text,
  created_at         timestamptz NOT NULL,
  expires_at         timestamptz NOT NULL,
  decided_at         timestamptz
);
CREATE INDEX pending_actions_expiry ON pending_actions (expires_at) WHERE status = 'pending';
CREATE INDEX pending_actions_user ON pending_actions (user_id, created_at DESC);
CREATE INDEX pending_actions_writes_today ON pending_actions (user_id, decided_at) WHERE status IN ('approved','done');
```

### 8.2 Data access rules

- SQLAlchemy **Core** (not ORM), as in billing; one `SqlUnitOfWork` per request or job, `READ COMMITTED`.
- **Lock order** wherever more than one row is locked: `connections` row, then `credentials` row, then `pending_actions` row. Never lock two users' rows in one transaction.
- Pool: `pool_size = 10`, `max_overflow = 10` per process. With 2 API replicas + 1 worker that's at most 60 connections; keep Postgres `max_connections` over that, or add PgBouncer (transaction mode) when replicas go past 4.
- Every query is by primary key or a listed index; `EXPLAIN` checks in tests for `list_for_user`, `get_live`, the refresh scan and the expiry scan.

---

## 9. Valkey keys and scripts

All keys start with `conn:` and are built in `platform/valkey/keys.py`.

| Key | Type | TTL | Purpose |
| --- | --- | --- | --- |
| `conn:oauth:state:{sha256}` | string (JSON) | 600 s | OAuth state, taken with `GETDEL` |
| `conn:oauth:meta:{app_id}` | string (JSON) | 3,600 s | Discovery result |
| `conn:gen:{user_id}` | integer | 7 days, refreshed on bump | User's tool-list generation |
| `conn:tools:user:{user_id}:{gen}` | string (JSON) | 300 s | Assembled tool list; a new generation makes old keys unreachable (they expire on their own) |
| `conn:tools:remote:{conn_id}:{catalog_version}` | string (JSON) | 900 s | Raw remote tools per connection |
| `conn:limits:{user_id}` | hash | 60 s | Plan limits |
| `conn:limits:last:{user_id}` | hash | 24 h | Last known limits, for billing outages |
| `conn:lock:refresh:{conn_id}` | string (owner token) | 15 s | Refresh lock |
| `conn:lock:dcr:{app_id}` | string | 30 s | Registration lock |
| `conn:rl:{bucket}:{key}` | hash | bucket window × 2 | Token bucket |
| `conn:sem:{key}` | zset | 20 s | Concurrency slots (member = slot id, score = expiry ms) |
| `conn:writes:{user_id}:{yyyymmdd}` | integer | 26 h | Write actions today (phase 9) |

**Buckets** (in `settings`, overridable):

| Bucket | Key | Rate |
| --- | --- | --- |
| `tool_calls_user` | user_id | 30 per minute, burst 10 |
| `connect_user` | user_id | 10 per hour (backs up the gateway rule) |
| `list_user` | user_id | 120 per minute |

**Scripts**

- `token_bucket.lua`: `KEYS[1]` bucket; `ARGV` = rate per ms, burst, now ms, cost. Refill, take, `PEXPIRE`; returns `{allowed, retry_after_ms}`. One round trip, atomic.
- `semaphore_acquire.lua`: `ZREMRANGEBYSCORE` the expired members; if `ZCARD < limit`, `ZADD` a slot id with an expiry score; returns 1 or 0. `semaphore_release.lua` runs `ZREM`. Slots expire even if a replica dies.
- `unlock.lua`: delete the lock only if the value equals the caller's owner token.

Valkey down: rate limits and semaphores **fail open**, with a metric and an alert (the chat matters more than a limit); OAuth state **fails closed** (connect returns `AppUnavailable`); caches are skipped.

---

## 10. Events, outbox and consumers

### 10.1 Envelope

The same as billing's `Envelope`: `event_type`, `schema_version: "1.0"`, `event_id` (UUIDv7), `occurred_at`, `correlation_id`, `producer: "connector-service"`. Produced events are `extra="forbid"`; consumed events are `extra="ignore"`. Key = `user_id`.

### 10.2 Produced

| Topic | Extra fields |
| --- | --- |
| `connector.connected` | `user_id, app_id, connection_id, reconnect: bool` |
| `connector.disconnected` | `user_id, app_id, connection_id, reason: user\|purge\|limit` |
| `connector.needs_reauth` | `user_id, app_id, connection_id, reason` |
| `connector.tool.called` | `user_id, app_id, tool, risk, status, latency_ms, request_message_id` (sent by the audit writer in batches; no content) |
| `connector.action.decided` | `user_id, action_id, app_id, tool, status` (phase 9) |

All except `connector.tool.called` go through the outbox in the same transaction as the state change. `connector.tool.called` is analytics, so it's produced straight from the audit writer's flush, and a lost message is acceptable.

### 10.3 Consumed

| Topic | Group | Handler | Idempotency |
| --- | --- | --- | --- |
| `user.deleted` (auth-service, schema 1.0) | `connector-user` | `PurgeUser` | `processed_events(event_id)` in the same transaction |

DLQ: `connector.dlq` after 5 attempts with backoff of 1, 5, 30, 120 and 600 s; alert on any message there.

---

## 11. Jobs

Jobs table + `SELECT … FOR UPDATE SKIP LOCKED`, copied from billing (`jobs/runner.py`); the scheduler enqueues recurring jobs with a unique `(kind, run_key)` so two workers never enqueue twice.

| Job | Schedule | Does |
| --- | --- | --- |
| `revoke` | On demand (from Disconnect/Purge) | Revoke at the app; backoff 1 min → 6 h, 6 attempts; payload deleted after |
| `proactive_refresh` | Every 5 min | Connections used in the last 7 days whose token expires in < 10 min: `get_fresh_token` (same lock), at most 200 per run, so a user's first call after a quiet hour doesn't wait on a refresh |
| `expire_actions` | Every minute | `pending` past `expires_at` → `expired` (phase 9) |
| `partitions` | Daily 02:10 IST | Create the next 3 monthly partitions of `tool_calls`; drop those older than 3 months |
| `purge_sweep` | Daily 02:30 IST | Find connections of users deleted in auth-service whose purge is missing (from `processed_events` gaps and an internal check) and run `PurgeUser` |
| `rekey` | Daily 03:00 IST, and on demand | Re-encrypt `credentials`, `oauth_clients` and `pending_actions` rows whose `key_id` isn't the current key, 500 per batch |
| `idempotency_gc` | Hourly | Delete idempotency keys older than 24 h |

---

## 12. Resilience

### 12.1 Time budget for one `tools/call`

```
llm-service ConnectorTool timeout ............................ 15.0 s
└─ connector-service request deadline ........................ 12.0 s  (asyncio.timeout around the use case)
   ├─ plan limits (cache, else gRPC 1 s ×2) ................... ≤ 2.0 s
   ├─ token refresh if needed (lock wait 5 s, endpoint 3 s) ... ≤ 3.0 s typical
   └─ MCP initialize + call ................................... ≤ 10.0 s (whatever is left of the 12 s)
```

The use case computes the time left before each step and passes it down, so a slow refresh can't push the MCP call past the deadline.

### 12.2 Retries

| Operation | Retry |
| --- | --- |
| MCP call | None, except one retry after a 401 with a forced refresh |
| Token refresh | None inside the request; `proactive_refresh` tries again later |
| Billing gRPC | 1 retry on `UNAVAILABLE` |
| Revoke | Job backoff, 6 attempts |
| Kafka consumer | 5 attempts with backoff, then DLQ |
| Discovery / DCR | 1 retry after 500 ms |

### 12.3 What users see when something fails

| Failure | `tools/list` | `tools/call` | Connect |
| --- | --- | --- | --- |
| One app down | That app's tools dropped from the list | `APP_UNAVAILABLE` (breaker opens fast) | Fails with `?error=OAUTH_EXCHANGE_FAILED` |
| Billing down | Last known limits | Reads allowed, writes refused | Refused |
| Valkey down | Built without cache (slower) | Limits fail open | Refused (no state store) |
| Postgres down | `/readyz` fails; gateway returns 503 | same | same |
| connector-service down | llm-service gets `[]` after 1.5 s and answers without connectors | — | — |

---

## 13. Scaling

### 13.1 Expected load and headroom

Assume 20% of active users connect an app and 1 in 8 of their messages uses a tool. At 10,000 daily active users that's about 2,000 users and roughly 2,500 tool calls a day. The peak is under 1 call a second, so one replica has more than 50× headroom. The design targets that one replica handles **50 tool calls a second** (mostly waiting on the network) and **1,000 `tools/list` a second** from cache.

### 13.2 What scales how

| Part | How it scales | When to act |
| --- | --- | --- |
| `connector-api` | Stateless; add replicas behind the gateway. Per-replica parts (breaker, bulkhead, session pool, singleflight) only make each replica more conservative | p95 latency of cache hits > 50 ms or CPU > 60% |
| `connector-worker` | Jobs use `SKIP LOCKED`; consumers scale up to the partition count of `user.deleted` | Outbox lag > 30 s |
| Postgres | Hot paths are single-row primary-key reads; audit writes batched; `tool_calls` partitioned | More than 4 API replicas → PgBouncer; read replica not needed |
| Valkey | O(1) keys, Lua scripts, short TTLs | Memory > 200 MB (it won't be for a long time) |
| Third-party limits | Per-user rate limits keep any one user from using up the app's budget; per-app bulkheads | 429s from an app > 1% of calls → lower `tool_calls_user` |
| Tool-list cost per message | Generation-keyed cache; llm-service in-process cache (60 s empty, 5 min non-empty) | — |

### 13.3 Moving to Kubernetes later

Liveness `/healthz`, readiness `/readyz` (Postgres, Valkey; Kafka only for the worker). `SIGTERM` handling: stop taking requests, finish in-flight work for up to 20 s, flush audit. HPA on CPU for `connector-api`, 2–6 replicas. PodDisruptionBudget `minAvailable: 1`. Secrets from the cluster's secret store. Nothing in the code changes.

---

## 14. Security details

| Area | Implementation |
| --- | --- |
| Secrets in memory | `TokenSet.__repr__` is masked; decrypted tokens are held only in local variables of the adapter call; no caching of plaintext tokens across requests |
| Logs | `platform/redaction.py` processor drops keys matching `token|secret|code|authorization|cookie|password|args|content` and masks bearer strings with a regex; a test runs a full connect and call while capturing logs, then searches them for the fake tokens |
| Headers | Internal and public routes: `Cache-Control: no-store`; callback adds `Referrer-Policy: no-referrer` |
| Gateway secret | Constant-time compare (`hmac.compare_digest`); multiple values for rotation; refuses to start without it in production |
| Service tokens | One per caller; ≥ 32 bytes; production guard refuses dev values |
| OAuth state | Hashed in storage; single use; 10 minutes; bound to the user and app; `return_to` restricted |
| PKCE | S256 only; verifier never leaves the service |
| SSRF | `OutboundHttp` host check before DNS; no redirects; https only; catalogue-only URLs |
| Content | Results never stored, except sealed action args and results for at most 30 days; returned as text for llm-service to wrap |
| Dependencies | `uv` lock, `pip-audit` in CI, Dependabot, pinned `mcp` SDK |
| Container | Non-root user, read-only root filesystem, no shell in the final image (distroless or slim + `USER 10001`) |

---

## 15. Observability

**Logs** (structlog JSON): `event`, `correlation_id`, `trace_id`, `user_id`, `app_id`, `tool`, `connection_id`, `status`, `duration_ms`. Never args, content or tokens.

**Metrics** (Prometheus, all defined in `platform/observability.py`):

| Name | Type | Labels |
| --- | --- | --- |
| `connector_tool_calls_total` | counter | app, tool, status |
| `connector_tool_call_seconds` | histogram (0.1–15 s) | app |
| `connector_tools_list_seconds` | histogram | cache (hit/miss) |
| `connector_oauth_total` | counter | app, result |
| `connector_refresh_total` | counter | app, result |
| `connector_breaker_state` | gauge (0 closed, 1 half, 2 open) | app |
| `connector_bulkhead_rejected_total` | counter | app |
| `connector_rate_limited_total` | counter | bucket |
| `connector_audit_dropped_total` | counter | — |
| `connector_decrypt_failures_total` | counter | — |
| `connector_connections` | gauge (refreshed every 5 min by the worker) | app, status |
| `outbox_lag_seconds`, `consumer_lag` | gauge | as other services |

**Traces** (OpenTelemetry): spans `connector.list_tools`, `connector.call_tool`, `connector.refresh`, `connector.mcp.call`, `connector.billing.limits`. Trace context comes in from llm-service; **no trace headers are sent to third-party apps**.

**Alerts** (`docs/alerts.md`): breaker open > 5 min for an app; tool error rate > 20% for 10 min; refresh failures > 10% for 1 h; any decrypt failure; any DLQ message; audit drops > 0 in 10 min; outbox lag > 60 s; `/readyz` failing.

---

## 16. Settings

`platform/settings.py` (pydantic-settings, prefix-free, as in other services) with `validate_production()` that collects every problem and refuses to start.

| Setting | Dev default | Production rule |
| --- | --- | --- |
| `ENV` | `dev` | `prod` turns on the guard |
| `SERVICE_PORT` | `8011` | — |
| `DATABASE_URL` / `MIGRATION_DATABASE_URL` | `postgresql+asyncpg://connector_app:…@localhost:5433/connector_db` | Set, not dev |
| `VALKEY_URL` | `redis://localhost:6379/3` | Set |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Set |
| `CONNECTORS_DIR` | `connectors` | A folder of apps (`CATALOG_PATH` is gone and ignored) |
| `CONNECTOR_DISABLED_APPS` | empty | — |
| `CONNECTOR_ENCRYPTION_KEYS` | dev key | Required, not the dev key, 32-byte keys |
| `GATEWAY_SHARED_SECRET` | dev value | Required, not dev |
| `INTERNAL_SERVICE_TOKENS` | `llm:dev-llm-connector-token,admin:dev-admin-token` | Required, not dev, ≥ 32 characters each |
| `PUBLIC_BASE_URL` | `http://127.0.0.1:8080` | https, not localhost |
| `OAUTH_CALLBACK_URL` | empty = `{PUBLIC_BASE_URL}/api/v1/connectors/oauth/callback` | https, not localhost |
| `OAUTH_EXTRA_REDIRECT_URIS` | empty | — (extra redirect URIs registered with a dynamically registered client) |
| `FRONTEND_URL` | `http://127.0.0.1:3000` | https |
| `CONNECTOR_<ID>_CLIENT_ID` / `CONNECTOR_<ID>_CLIENT_SECRET` (the names each `connector.yaml` declares) | empty (an `oauth_static` app is disabled when empty; an `oauth_discovery` app registers itself) | Required for every enabled `oauth_static` connector. The old `<ID>_CLIENT_ID/SECRET` names still work for one more release and log a warning |
| `BILLING_GRPC_TARGET` / `CONN_BILLING_TOKEN` | `127.0.0.1:50061` / dev | Required |
| `TOOL_RESULT_MAX_CHARS` | `24000` | — |
| `MAX_TOOLS_PER_USER` | `12` | — |
| `TOOL_CALL_DEADLINE_S` / `MCP_CALL_TIMEOUT_S` | `12` / `10` | — |
| `APP_MAX_CONCURRENCY` | `50` | — |
| `RATE_TOOL_CALLS_PER_MIN` / `RATE_CONNECTS_PER_HOUR` | `30` / `10` | — |
| `MCP_SESSION_POOL` | `false` | — |
| `AUDIT_RETENTION_MONTHS` | `3` | — |
| `SENTRY_DSN`, `OTEL_EXPORTER_OTLP_ENDPOINT` | empty | Recommended |

---

## 17. Testing

| Level | Location | What | Speed |
| --- | --- | --- | --- |
| Unit: domain | `tests/unit/domain` | State machines, naming, schema trim, arg validation, truncation, host checks, PKCE vectors (RFC 7636 appendix B) | < 2 s |
| Unit: app | `tests/unit/app` | Every use case with `tests/fakes/ports.py` (in-memory repos, frozen clock, fake cipher, fake adapter) | < 10 s |
| Property | `tests/property` | Hypothesis: random connection events never break the invariants; truncation never exceeds the limit and never splits a UTF-8 character; `split_name(expose_name(x)) == x` | < 20 s |
| Integration | `tests/integration` | Testcontainers Postgres + Valkey + Kafka; `fake_oauth_server` and `fake_mcp_server` on local ports; full connect, call, refresh race (two tasks, one refresh), purge, outbox, partitions | `make test-int` |
| Contract | `tests/contract` | API models vs `contracts/internal-api.openapi.json`; event models vs `contracts/events.schema.json`; consumed `user.deleted` sample from auth-service | fast |
| Security | in integration | Logs contain no fake token; a callback with a reused state fails; a discovery response pointing to `169.254.169.254` is refused; a missing gateway secret writes nothing | — |
| Load | `loadtest/locustfile.py` | 50 users, mixed list and call against the fake MCP server | Phase 10 |
| Live | `tests/live` | `@pytest.mark.live`, real Notion and GitHub accounts from env; skipped by default | By hand |

**Fakes worth building well:**
- `fake_mcp_server.py` is a FastMCP app over Streamable HTTP, with tools `search`, `fetch`, `create_page` and `explode` (returns `isError`). It checks the bearer token, can return 401 / 429 / slow responses on demand, and counts calls.
- `fake_oauth_server.py` provides protected-resource metadata, auth-server metadata, DCR, authorize (auto-approve), token (rotating single-use refresh tokens, so double-refresh bugs show up), revoke, and a switch that makes refresh return `invalid_grant`.

Makefile targets mirror billing: `test-fast` (unit + property), `test-file`, `test-int`, `test-all`, `test-full-bg`; one integration run at a time.

---

## 18. Build, run and deploy

- **Dockerfile:** `python:3.12-slim` builder with `uv sync --frozen --no-dev`; runtime copies `.venv` and `src`, user `10001`, `ENTRYPOINT ["python", "-m"]`, `CMD ["connector.main_api"]` (worker uses `connector.main_worker`). Multi-arch for the m7g (arm64) server.
- **Local:** `make -C .. infra` (shared Postgres and Kafka) → `make up` (Valkey, roles) → `make migrate` → `make run-api` / `make run-worker`.
- **Compose (granthan-platform):** `connector-api` (port 8011 internal only), `connector-worker`, both `depends_on` Postgres, Valkey, Kafka; health checks on `/readyz`; memory limit 256 MB each.
- **Migrations:** run by a one-off `connector-migrate` container as `connector_migrator` before the API starts; `connector_app` has no DDL rights.
- **CI** (copy billing's GitHub Actions): ruff, mypy `--strict`, import-linter, unit + property, integration with Testcontainers, contract generation check (`git diff --exit-code contracts/`), `pip-audit`, image build for arm64.

---

## 19. Adding a new app

Short form: a new folder under `connectors/` plus two env vars. The one-page version with the request flows is `docs/ARCHITECTURE.md`.

1. Check it has a hosted MCP server and what sign-in it uses. If it has neither, plan a `native` adapter (`mcp.adapter: native:<module>:<Class>`).
2. `cp -r connectors/_template connectors/<id>` and edit `connector.yaml`: `auth` (kind, URLs, scopes), `account`, `revoke`, `mcp` (`url`, `allowed_hosts`) and `tools` with their risk; start with `enabled: false`.
3. Write `tools.md`: a `## <tool name>` section per tool with `description`, `when_to_use`, `when_not_to_use`, `user_description`.
4. Static OAuth: register the app at the provider with the callback `{PUBLIC_BASE_URL}/api/v1/connectors/oauth/callback`; put the client in the two env vars the yaml names (`CONNECTOR_<ID>_CLIENT_ID/SECRET` by default) and run `uv run python -m scripts.gen_env_example`. The production guard checks them for every enabled `oauth_static` connector.
5. Only if the app needs a brand-new kind of sign-in, account lookup, revoke or adapter: one class and one dict entry in `src/connector/connectors/` (`auth_kinds.py`, `account_sources.py`, `revoke_kinds.py`, `adapters.py`). Nothing else changes.
6. Add a live test in `tests/live/test_{app}.py`; run it; fix tool names from the real `tools/list`.
7. Turn on `enabled: true` in dev, then staging, then production. No other repo changes are needed; llm-service picks up the tools automatically.

`tests/integration/test_add_connector_by_folder.py` proves the folder-only path: it adds an app `acme` in a temporary folder and runs connect, tools/list, tools/call and disconnect against the fake servers with no code change.

---

## Changes since 30 Nov

The design changes made while building Phases 4 to 10 (from `reports/P4-report.md` to `reports/P9-report.md`, `PHASES.md` and the git log).

**OAuth and connections**
- `oauth_clients` is keyed by `(app_id, client_id)` with `is_current`, `redirect_uris`, `issuer` and `broken_at`; a dynamically registered client (Notion) is registered once and never re-registered automatically (migration `0004`).
- `connections` store `oauth_client_id` and `first_authorized_at`; a grant is refreshed with the client it was issued to; `proactive_refresh` runs every 5 minutes.
- The OAuth start routes use a 600 s sealed idempotency response; `OAUTH_CALLBACK_URL` defaults to `{PUBLIC_BASE_URL}/api/v1/connectors/oauth/callback`; Notion has `revoke_kind: none`.

**Connectors as folders (R3)**
- `config/catalog.yaml` is gone. Each app is `connectors/<id>/connector.yaml` + `tools.md`; sign-in, account lookup, revoke and adapter are strategy kinds named in the yaml and registered in `src/connector/connectors/`. `catalog_version` is a hash of the folders. App client ids and secrets are read from the env names the yaml declares (`CONNECTOR_<ID>_CLIENT_ID/SECRET`); the old names remain as fallbacks for one release. No app is named in `src/` (a test keeps it so).

**Catalogue and MCP**
- Catalogue versions `2026-12-01-v2`, `v3`, `2026-12-03-v4` and `2026-12-04-v5`: `user_description`, `description`, `icon`, `manage_url`, `mcp_headers`, per-purpose headers (`mcp_write_headers`, sent only for the one approved write call; reads and listing stay read-only) and `forced_args` per write tool.
- One MCP session per call; the adapter records whether the `tools/call` request left (`call_sent`) so a write whose answer was lost is `OUTCOME_UNKNOWN`.

**Deletion and tombstones**
- `deleted_users` tombstones (migration `0005`): connect, reconnect, the callback, `tools/list` and `tools/call` refuse a deleted user with `USER_DELETED`; `GET /apps` and `/connections` show nothing connected; the answer is cached in Valkey with a table fallback.
- `PurgeUser` order: tombstone first, one `Disconnect` per connection, labels and idempotency keys, `tool_calls.user_id` nulled in batches of 1,000, the user's actions, then `purged_at` and the inbox row together; `purge_sweep` runs it again with one event id per user and day.

**Messaging and worker**
- Consumer framework with the `connector.dlq` JSON envelope (original topic, partition, offset, key, base64 payload, short error, attempts); worker health port 8012 (`/healthz`, `/readyz`, `/metrics`) and `consumer_lag{topic,partition,group}`.
- Housekeeping jobs: `partitions`, `purge_sweep`, `rekey`, `idempotency_gc`, `table_counts`, `expire_actions`, `stuck_actions`; the `connector_connections` gauge.

**Process and runtime**
- A boot smoke test (real uvicorn and worker processes) was added after `GET /apps` returned 500 under uvicorn: the billing gRPC channel is now created on first use, inside the serving event loop.
- `BILLING_GRPC_TLS` and `BILLING_GRPC_CA_FILE`: plain text on a private network by default.
- Production guard for the URLs: https, no localhost, ngrok or `*.local`, the callback on the `PUBLIC_BASE_URL` host with the exact path.
- Latency assertions carry the `perf` marker and run alone (`make test-perf`).
- CI workflow, `deploy/compose.snippet.yml`, `scripts/oauth_env.py`, the load test (`loadtest/`) and the Prometheus rules (`deploy/prometheus/`, `docs/alerts.md`).

**Write actions (Phase 9)**
- The approval card does not go through conversation-service: llm-service appends a ` ```connectoraction ` fence with only `{"action_id"}`; the frontend loads everything from `GET /connectors/v1/actions/{id}`; conversation-service is unchanged.
- `pending_actions` (migration `0006`), one pending action per request message, the daily write count by IST day with a Valkey reservation and a database fallback, `ACTION_NOT_FOUND`, `ACTION_ALREADY_PENDING`, `ACTION_STALE` and `OUTCOME_UNKNOWN`; the card's `result_excerpt` is the first 300 characters of the reply.
- Stuck approvals (migration `0007`, `call_started_at`): `NOT_RUN` when the request was never sent (not counted), `OUTCOME_UNKNOWN` when it may have been (counted).
- Accepted: after a plan change the tool list follows the 5-minute cache, while approval re-checks the plan live.
- `contracts/` gained `public-api.openapi.json`; `CallToolConfirm` joined the internal contract.

### Measured numbers (P10a)

Three processes on one 12-core machine (fake MCP server with a 300 ms tool time, the service over real HTTP, the driver), 50 users with 1-2 s think time, 80% `tools/list` / 20% `tools/call`, 10 approvers, 60 s, 0 errors, every write ran exactly once, no audit row dropped in any run.

| Replicas | list p50 / p95 / p99 (ms) | call p50 / p95 (ms) | call p95 minus 300 ms | approve p95 (ms) |
| --- | --- | --- | --- | --- |
| 1 | 51.5 / 298 / 456 | 556 / 2121 | 1821 | 1721 |
| 2 | 29.4 / 62.1 / 95.4 | 453 / 573.5 | 273.5 | 1004 |
| 3 | 41.9 / 131 / 253 | 519 / 705 | 405 | 1557 |

One replica is CPU-bound (about 41 ms of client-side CPU per call; one process saturates near 30 requests/s of this mix). Two replicas meet the call target; the 30 ms list p95 target is not met in this harness. Three replicas are worse only because the load generator, the fake server, Postgres and Valkey share the same machine: not a service result. Session pool (P10b): not needed by the 400 ms rule at 2 replicas; owner decision, see reports/P10-report.md.
