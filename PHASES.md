# connector-service: coding phases

This is the build plan for `GranthanAI/connector-service`, for a Claude Code agent working **one phase per session**.
The design is in `docs/hld.md` (connector-service HLD, 30 Nov 2026) and `docs/lld.md` (connector-service LLD, 30 Nov 2026).
The contracts were checked against the `main` branches of `llm-service` (`42b5c5b`), `billing-service` (`bf1e4b1`),
`auth-service`, `api-gateway` and `organisation-service` as of 29 Nov 2026.

**Which document wins:** this file, then the LLD's Decisions section, then the rest of the LLD, then the HLD. This file
changes three things in the LLD:
- **Tests use the shared dev services with throwaway names, not Testcontainers.** This is the same rule as organisation-service.
- **Phases are regrouped** so every phase works only inside this repo. Other repos' work is listed at the end.
- **Dev addresses use `127.0.0.1`**, and the gateway is on 8080, so the dev `PUBLIC_BASE_URL` is `http://127.0.0.1:8080`.

**Release mapping:**
- Phases 0–3 build the base: tooling, rules, storage, encryption and request plumbing.
- Phases 4–6 make connectors usable: GitHub and Notion sign-in, then read tools for llm-service.
- Phases 7–8 cover lifecycle and platform hand-off: account deletion, jobs, and the end-to-end check through the gateway and llm-service.
- Phase 9 adds write actions with user approval.
- Phase 10 is hardening and launch checks.

**What connector-service owns:**
- the app catalogue;
- OAuth sign-in to other apps;
- encrypted tokens;
- MCP calls to the apps' servers;
- the tool allow-list;
- pending write actions;
- the audit of tool calls (metadata only).

**What it does not own:**
- choosing tools and arguments (llm-service);
- plan limits (billing-service decides; this service enforces);
- GranthanAI login (auth-service);
- the UI (granthan-frontend);
- notifications (notification-service, later).

---

## Rules for the agent (every phase)

1. **Work only in this repo.** If a phase needs a change in another repo, write it under "Not done" in the phase report and do not edit that repo.
2. **Commits.**
   - Commit one sub-step at a time, with the message `P<n><letter>: <what>` (for example `P4c: OAuth callback`).
   - Never push. The owner pushes.
   - End every commit message with the trailer the session gives you.
3. **Tests.**
   - Run tests **one file at a time** with `uv run python -m pytest tests/<dir>/<file>.py -q`. On Windows use `.venv\Scripts\python -m pytest …`.
   - Do **not** run the full suite. The owner runs it overnight.
   - Do **not** use Testcontainers. Database, Valkey and Kafka tests use the shared dev services from `../docker-compose.yml` with throwaway names:
     - Postgres database `conn_test_<8 hex>`;
     - Valkey key prefix `conn_test_<8 hex>:` on db 15;
     - Kafka topics `conn_test_<8 hex>.*`.

     Drop them in teardown, and check afterwards that none are left.
   - **No live calls** to Notion, GitHub, billing or any other service in tests. Use `tests/fakes/` (fake ports, fake MCP server, fake OAuth server, fake billing gRPC server). The only exception is `tests/live/`, which is marked `@pytest.mark.live`, skipped by default and run by the owner.
4. **Addresses.** Always `127.0.0.1`, never `localhost`: Windows resolves `localhost` to IPv6 first.
5. **Shared dev ports.**

   | Service | Address |
   | --- | --- |
   | api-gateway | 8080 |
   | auth-service | 8001 |
   | conversation-service | 8002 |
   | llm-service | 8003 |
   | billing-service REST / gRPC | 8090 / 50061 |
   | organisation-service | 8010 |
   | Postgres (graphgpt-postgres) | 5433 |
   | Kafka | 9092 |
   | Valkey / Redis | 6379 |
   | **connector-service** | **8011** |

   Before Phase 0 is done, confirm 8011 is free on the owner's machine.
6. **Layers** (LLD section 2). `domain` imports only the standard library. `app` imports only `domain` and its own ports. `api` reaches adapters only through `wiring.py`. `lint-imports` must pass at the end of every phase.
7. **Data.**
   - Times are timezone-aware UTC. "Now" comes from the injected `Clock` (`FrozenClock` in tests), never from `datetime.now()` inside `domain` or `app`.
   - New ids are UUIDv7, from `adapters/ids.py`.
   - Tokens, client secrets and action arguments are stored only encrypted (`SecretCipher`).
8. **Secrets never appear in logs, errors, reprs or test output.** Every phase that touches tokens adds a check that captured logs don't contain the fake token values.
9. **Database.**
   - Schema changes go only through Alembic migrations (`make db-migrate`), never at startup.
   - The runtime role has DML rights only.
   - SQLAlchemy Core, not ORM.
10. **Configuration.** Never commit `.env`. Every setting has a placeholder in `.env.example`. In production the service refuses to start with a dev default (`validate_production()`).
11. **Phase reports.** End each phase with `reports/P<n>-report.md`, in organisation-service's shape:
    - commits;
    - contracts touched;
    - a table of the test files run, with results;
    - the exit check (DONE, or why not);
    - decisions needed;
    - not done.
12. **When stuck,** stop and write the question in the report. Do not guess a contract. Don't edit `docs/hld.md`; list any errors you find in it in the report. Update `docs/lld.md` only where a phase says so.

---

## Folder layout

As in LLD section 3. The short version:

```
connector-service/
├── AGENTS.md  PHASES.md  README.md  Makefile  Dockerfile  docker-compose.yml  pyproject.toml  alembic.ini  .env.example
├── config/catalog.yaml  config/catalog.schema.json
├── contracts/internal-api.openapi.json  contracts/events.schema.json
├── deploy/sql/roles.sql  deploy/compose.snippet.yml
├── docs/hld.md  docs/lld.md  docs/runbook.md  docs/alerts.md
├── migrations/versions/0001_core.py 0002_plumbing.py 0003_tool_calls_partitioned.py 0004_oauth_client_grants.py 0005_deleted_users.py 0006_pending_actions.py
├── proto/granthan/billing/v1/billing.proto
├── reports/
├── scripts/gen_proto.py  gen_contracts.py  create_db.py  dev_connect.py  topics.txt
├── src/connector/
│   ├── settings.py  wiring.py  main_api.py  main_worker.py  observability.py  redaction.py
│   ├── domain/     ids errors catalog connection tokens oauth tool_names schemas results limits actions policy
│   ├── app/        ports records events context catalog_service connect connections token_service tool_service
│   │               actions purge revoke plan_gate rekey
│   ├── adapters/   clock ids catalog/ crypto/ db/ valkey/ http/ oauth/ mcp/ native/ resilience/ billing/ kafka/ audit/
│   ├── api/        app_factory deps errors idempotency health middleware/ public/ internal/
│   ├── jobs/       runner scheduler handlers/
│   └── gen/
└── tests/
    ├── unit/domain  unit/app  property/  integration/  contract/  live/
    ├── fakes/      ports.py fake_mcp_server.py fake_oauth_server.py fake_billing_grpc.py
    └── support/    clock.py factories.py infra.py (throwaway db, prefix, topics)
```

---

## Contracts this service must match

### 1. llm-service calls connector-service (internal, Bearer)

- `POST /internal/v1/tools/list {user_id}` → `{catalog_version, tools: [{name, app_id, description, parameters, when_to_use, when_not_to_use, user_description, user_selectable, risk}]}`.
- `POST /internal/v1/tools/call {user_id, tool, args, request_message_id?, conversation_id?, trace_id?}` → `{status: "ok", app_id, tool, content, truncated, result_chars}` or `{status: "confirmation_required", action_id, app_id, summary, expires_at}` (phase 9), or `application/problem+json` with a `code`.
- Token: `Authorization: Bearer <token>`, where the token is the `llm:` entry of `INTERNAL_SERVICE_TOKENS`. llm-service's timeouts are 1.5 s for list and 15 s for call.
- The shapes must match the `ToolSchema` fields in llm-service `app/models/tool.py` (`name`, `description`, `parameters`, `when_to_use`, `when_not_to_use`, `user_description`, `user_selectable`). Names match `^[a-z0-9_-]{3,64}$`.

### 2. api-gateway calls connector-service (public)

- Public paths are `/api/v1/connectors/<rest>` (the gateway serves everything under `/api/v1`) → `/connectors/v1/<rest>`, with `X-Gateway-Secret` and `X-User-Id` (from the JWT `sub`), the same as billing's public routes. The gateway strips any client-sent `X-User-Id` and `X-Gateway-Secret`.
- Exactly `GET /api/v1/connectors/oauth/callback` is public (no JWT, no `X-User-Id`).
- `/internal/*` is never routed.

### 3. connector-service calls billing-service (gRPC)

- `granthan.billing.v1.BillingInternal/GetEntitlements(GetEntitlementsRequest{user_id})` → `Entitlements{…, limits: map<string,int64>}`.
- Keys: `connectors` and `connector_writes_per_day`, where `-1` means unlimited and `0` means not in the plan. If a key is missing, treat the user as Free (1 and 0) and log a warning once.
- Metadata `authorization: Bearer <CONN_BILLING_TOKEN>`, which must be listed in billing's `SERVICE_TOKEN_KEYS`; also `x-correlation-id`. Deadline 1 s, one retry on `UNAVAILABLE`.
- Copy `proto/granthan/billing/v1/billing.proto` from billing-service unchanged. `make proto-check` diffs it against `../billing-service/proto/...` when that folder exists.

### 4. Kafka topics connector-service consumes

- `user.deleted` (auth-service, schema 1.0, key = user id): `{event_type: "user.deleted", schema_version, event_id, occurred_at, user_id, …}`. Read it leniently (`extra="ignore"`). De-duplicate on `event_id`.

### 5. Kafka topics connector-service publishes (JSON, billing's envelope, key = `user_id`)

| Topic | Extra fields | Through |
| --- | --- | --- |
| `connector.connected` | `user_id, app_id, connection_id, reconnect` | Outbox |
| `connector.disconnected` | `user_id, app_id, connection_id, reason: user\|purge\|limit` | Outbox |
| `connector.needs_reauth` | `user_id, app_id, connection_id, reason` | Outbox |
| `connector.action.decided` | `user_id, action_id, app_id, tool, status` (phase 9) | Outbox |
| `connector.tool.called` | `user_id, app_id, tool, risk, status, latency_ms, request_message_id` | Audit writer, best effort |
| `connector.dlq` | Failed consumed messages | Consumer |

Envelope: `event_type`, `schema_version: "1.0"`, `event_id` (UUIDv7), `occurred_at`, `correlation_id`, `producer: "connector-service"`. Produced models are `extra="forbid"`.

### 6. Apps (from the catalogue; confirm real tool names in Phase 6)

| App | Server | Sign-in |
| --- | --- | --- |
| GitHub | `https://api.githubcopilot.com/mcp/` | `oauth_static`: GitHub OAuth app, scopes `read:user repo`, callback `{PUBLIC_BASE_URL}/api/v1/connectors/oauth/callback` |
| Notion | `https://mcp.notion.com/mcp` | `oauth_discovery`: protected-resource metadata → auth-server metadata → dynamic client registration; `resource` parameter |

### Defaults this file assumes (owner can change before Phase 1)

| Decision | Default |
| --- | --- |
| Read-only tools until phase 9 | Yes |
| Plan limits | Free 1 connector / 0 writes; Pro 5 / 20; Max 10 / 100; org plans as their individual equivalents |
| GitHub sign-in | OAuth app (not a GitHub App) |
| Notion client | Dynamic client registration; manual Notion integration only as a fallback |
| Approved action results | Shown on the card only; no second model turn |
| User-selectable tools | Each app's search tool only |
| MCP sessions | One per call until phase 10 measures latency |
| Max tools per user per request | 12 |
| Tool result cap | 24,000 characters |

---

## Phase 0: Skeleton and tooling

**Goal:** an empty service that installs, boots, answers health checks, passes lint and import rules, and has every setting in place.

- **P0a: Project setup.**
  - `pyproject.toml` (uv, Python ≥ 3.12), `src/` layout, package `connector`.
  - Dependencies: `fastapi`, `uvicorn[standard]`, `sqlalchemy[asyncio]>=2.0`, `asyncpg`, `alembic`, `pydantic`, `pydantic-settings`, `redis>=5` (works with Valkey), `aiokafka`, `httpx`, `mcp` (pin an exact version), `cryptography`, `grpcio`, `protobuf`, `pyyaml`, `jsonschema`, `structlog`, `prometheus-client`, `opentelemetry-api`, `opentelemetry-sdk`, `sentry-sdk`.
  - Dev dependencies: `pytest`, `pytest-asyncio`, `hypothesis`, `grpcio-tools`, `ruff`, `mypy`, `import-linter`, `pip-audit`, `locust` (optional group).
  - `.gitignore`, plus `.gitleaks.toml` and `.pre-commit-config.yaml` copied from organisation-service.
- **P0b: Layers.**
  - Create every package from the folder layout, each with an `__init__.py` and a one-line docstring.
  - Add the five import-linter contracts from LLD section 2 to `pyproject.toml`.
  - mypy `--strict` for `src/connector`, except `connector.gen.*`.
- **P0c: Settings, logging, clock and ids.**
  - `settings.py`: every setting in LLD section 16, with these dev values: `SERVICE_PORT=8011`, `DATABASE_URL=postgresql+asyncpg://postgres:1234@127.0.0.1:5433/connector_db` (confirm the port against `../docker-compose.yml`), `VALKEY_URL=redis://127.0.0.1:6379/3`, `KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:9092`, `PUBLIC_BASE_URL=http://127.0.0.1:8080`, `FRONTEND_URL=http://127.0.0.1:3000`, `BILLING_GRPC_TARGET=127.0.0.1:50061`.
  - `validate_production()` collects every problem and refuses to start when `ENV=prod` (rules in LLD section 16).
  - `observability.py`: structlog JSON with `correlation_id`; Prometheus registry. Define the metrics from LLD section 15 now, so later phases only use them.
  - `redaction.py`: the log processor from LLD section 14.
  - `adapters/clock.py` (`SystemClock`) and `tests/support/clock.py` (`FrozenClock`).
  - `adapters/ids.py`: UUIDv7 (Python 3.12 has none built in), with a time-ordering test.
- **P0d: The app.**
  - `main_api.py` → `api/app_factory.py:create_app(container)`.
  - `wiring.py` with a `Container` dataclass that only holds settings and clock for now.
  - `GET /healthz` (process up), `GET /readyz` (Postgres, Valkey and Kafka probed, each with a timeout; only Postgres is required: down gives 503; Valkey or Kafka down gives 200 `DEGRADED`), `GET /metrics`.
  - `CorrelationMiddleware`: accept `X-Correlation-ID` or generate one, and echo it back.
- **P0e: Build and run.**
  - `Dockerfile`: multi-stage, `python:3.12-slim`, `uv sync --frozen --no-dev`, user `10001`, arm64 and amd64. The same image runs `connector.main_api` and `connector.main_worker`.
  - `docker-compose.yml` for this service only.
  - `Makefile` targets: `help`, `setup`, `infra-up`, `infra-down`, `db-create`, `db-migrate`, `dev` (port 8011), `worker`, `test FILE=…`, `lint` (ruff + mypy + lint-imports), `fmt`, `proto`, `proto-check`, `contracts`, `clean`.
  - `scripts/create_db.py` creates `connector_db`; safe to run twice.
  - `deploy/sql/roles.sql` creates `connector_migrator` and `connector_app` (for production).
- **P0f: Docs.**
  - `.env.example` lists every setting with a comment.
  - `README.md` covers running, ports, layers and the contracts summary.
  - `AGENTS.md` copies the "Rules for the agent" above.
  - `docs/hld.md` and `docs/lld.md`: paste the two design documents unchanged.

**Tests:**
- `tests/unit/test_settings.py`: the production guard rejects each dev default and each missing secret.
- `tests/unit/test_ids.py`.
- `tests/unit/test_redaction.py`: bearer strings and token-like keys are masked.
- `tests/integration/test_health.py`: `/healthz` 200; `/readyz` 503 when the Postgres probe fails, 200 `DEGRADED` when only Valkey or Kafka fails, and a hanging probe is cut at the timeout (fake probes).

**Exit check:**
- `make setup && make db-create && make dev` boots on 8011;
- `/healthz` returns 200 and `/readyz` returns 200 with the shared infra up;
- `make lint` is clean, including `lint-imports`;
- the four test files pass.

---

## Phase 1: Domain rules and the catalogue (pure Python, no I/O)

**Goal:** every rule from LLD section 4, plus a validated catalogue, unit-tested before any database exists.

- **P1a: Errors and ids.**
  - `domain/errors.py`: `ConnectorError` and every subclass in LLD section 4.8, each with a unique `code` and `http_status`, plus `retryable` where marked.
  - `domain/ids.py`: `NewType`s.
- **P1b: Catalogue types.**
  - `domain/catalog.py`: `Risk`, `AuthKind`, `AdapterKind`, `ToolSpec`, `AppSpec` and `Catalog`, with the reverse-name map, `app()` and `split()`.
- **P1c: Connection state machine.**
  - `domain/connection.py`: `ConnStatus`, `ConnEvent` (`CONNECTED`, `REFRESH_FAILED`, `SECOND_401`, `REAUTH_OK`, `DISCONNECT`, `PURGE`) and `Connection.transition(event, now)`, exactly as the diagram in LLD 4.2. Raises `InvalidTransition` otherwise.
- **P1d: Tokens and OAuth helpers.**
  - `domain/tokens.py`: `TokenSet` (masked `__repr__`), `needs_refresh` and `merge_refresh`.
  - `domain/oauth.py`: `PkcePair.new`, `OAuthState.new`, `parse_www_authenticate`, `host_allowed` and `safe_return_to`.
- **P1e: Tool names, schemas and results.**
  - `domain/tool_names.py`: `expose_name` and `NAME_RE`.
  - `domain/schemas.py`: `trim_schema` and `validate_args` (the subset in LLD 4.5).
  - `domain/results.py`: `ContentPart`, `flatten_content` and `truncate_text`.
- **P1f: Limits and policy.**
  - `domain/limits.py`: `PlanLimits`, `can_connect` and `pick_usable_connections`.
  - `domain/policy.py`: `Decision` and `decide_call`.
- **P1g: Actions.**
  - `domain/actions.py`: the `PendingAction` state machine and `render_summary`. This is pure code, built now so the rules are tested early; it's used in phase 9.
- **P1h: Catalogue loader.**
  - `config/catalog.schema.json` and `config/catalog.yaml` with GitHub and Notion, following HLD "Catalogue". Tool names are placeholders until Phase 6. Write tools are present but are only listed once phase 9 is done (they carry `risk: write` and a `summary_template`).
  - `adapters/catalog/yaml_loader.py` validates the YAML against the schema, builds `Catalog`, checks every name with `expose_name` and checks that `allowed_hosts` cover every URL. It applies `CONNECTOR_DISABLED_APPS`. Any problem stops the service at start.
  - Wire the catalogue into `Container`.

**Tests:**
- `tests/unit/domain/test_errors.py`: codes are unique, and every code in the HLD error table exists.
- `tests/unit/domain/test_connection.py`: every allowed and forbidden transition.
- `tests/unit/domain/test_tokens.py`: refresh skew, `merge_refresh` keeps the old refresh token, and `repr` is masked.
- `tests/unit/domain/test_oauth.py`: PKCE against the RFC 7636 appendix B vector; `host_allowed` refuses http, IP literals, userinfo, other ports and look-alike hosts (`notion.com.evil.io`); `safe_return_to`.
- `tests/unit/domain/test_tool_names.py`, `test_schemas.py`, `test_results.py`.
- `tests/unit/domain/test_limits_policy.py`: downgrade picks the oldest connections; `-1` means unlimited; writes need a non-zero limit.
- `tests/unit/domain/test_actions.py`: transitions, and summaries never include fields the template doesn't name.
- `tests/property/test_domain_properties.py`: random event sequences keep the connection invariants; truncation never exceeds the limit and never splits a character; `split(expose(x)) == x`.
- `tests/unit/test_catalog_loader.py`: the real catalogue loads; a too-long name, a host outside `allowed_hosts`, and a write tool without a template each fail.

**Exit check:** all P1 test files pass, `make lint` is clean, and `connector.domain` imports only the standard library (import-linter).

---

## Phase 2: Storage, encryption and Valkey primitives

**Goal:** the database, the token vault and the shared Valkey building blocks, all behind the ports from LLD 5.1.

- **P2a: Ports and records.**
  - `app/ports.py` with every Protocol in LLD 5.1. `ConnectorAdapter`, `TokenEndpoint` and similar ones can be stubs, but their final signatures go in now.
  - `app/records.py` with the frozen DTOs from LLD 5.2.
  - `tests/fakes/ports.py` with an in-memory implementation of every repository, cache, lock and limiter port.
- **P2b: Migrations.**
  - `0001_core`, `0002_plumbing` (copy billing's `outbox`, `processed_events`, `idempotency_keys` and `jobs` DDL; add `jobs.payload_sealed`) and `0003_tool_calls_partitioned`, exactly as LLD 8.1.
  - The first three monthly partitions are created in the migration.
  - Insert-only grants on `tool_calls` for the runtime role.
- **P2c: Database adapters.**
  - `adapters/db/engine.py` (pool sizes from settings), `tables.py` (Core) and `uow.py` (`SqlUnitOfWork`).
  - Repositories for connections, credentials, OAuth clients, connection events, outbox, inbox, idempotency and jobs.
  - Map the partial unique index violation to `AlreadyConnected`.
- **P2d: Encryption.**
  - `adapters/crypto/keyring.py` and `aesgcm_cipher.py` (LLD 6.2).
  - The AAD builders live in `app/` as constants (`aad_credentials(conn_id, user_id, field)` and the others).
- **P2e: Valkey.**
  - `adapters/valkey/client.py`, `keys.py` (every key in LLD 9), `locks.py` + `unlock.lua`, `rate_limit.py` + `token_bucket.lua`, `semaphore_*.lua`, `oauth_state.py` (`GETDEL`) and `tool_cache.py` with generation counters.
  - Lua scripts are loaded once with `SCRIPT LOAD`, with `NOSCRIPT` handled.
  - Failure behaviour from LLD 9: limits fail open, OAuth state fails closed, caches are skipped.
- **P2f: Partitions helper.**
  - `adapters/db/partitions.py`: `ensure_partitions(months_ahead)` and `drop_older_than(months)`. The job that calls them comes in phase 7.
- **P2g: Support.**
  - `tests/support/infra.py`: create and drop a throwaway database, run migrations into it, give a Valkey prefix on db 15, give a Kafka topic prefix, and clean up all of them.

**Tests:**
- `tests/integration/test_migrations.py`: upgrade, downgrade, upgrade on a throwaway database; the unique index allows one live connection per app per user; `UPDATE tool_calls` fails as `connector_app`; the `CHECK` constraints hold.
- `tests/integration/test_repos.py`: every repository method, including `for_update` and `iter_by_key`.
- `tests/unit/test_cipher.py`: round trip; a changed AAD, a wrong key or a tampered blob fails; rotation decrypts old keys and encrypts with the new one; bad key config fails at start.
- `tests/integration/test_valkey_primitives.py`:
  - only one holder of a lock, and release is token-checked;
  - the token bucket allows N and refuses N+1 with `retry_after`;
  - a semaphore slot expires when its holder dies;
  - `GETDEL` state is single use;
  - a generation bump makes the old list unreachable;
  - with Valkey stopped (fake client), limits allow and state refuses.
- `tests/integration/test_partitions.py`.

**Exit check:** all P2 test files pass; `make db-migrate` works on `connector_db`; no throwaway databases or keys are left after the run.

---

## Phase 3: Request plumbing, plan limits, the outbox and the read routes

**Goal:** the public and internal API skeleton with real authentication, errors and idempotency; plan limits from billing; events leaving through the outbox; the job runner.

- **P3a: Middleware.**
  - `BodyLimitMiddleware` (64 KiB).
  - `GatewayAuthMiddleware` on `/connectors/v1/*`, except the callback: constant-time compare, comma-separated secrets for rotation, fails closed. It reads `X-User-Id` as a UUID into `RequestContext`.
  - `ServiceAuthMiddleware` on `/internal/*` with `require_caller(...)`.
  - Order as in LLD 7.1.
- **P3b: Errors.** `api/errors.py`: `ConnectorError` → problem+json `{type, title, status, code, detail, correlation_id, retry_after?}` (also sets a `Retry-After` header); validation → 422 `INVALID_REQUEST`; anything else → 500 `INTERNAL` with no detail.
- **P3c: Idempotency.** `api/idempotency.py`: `IdempotentRoute`, as in organisation-service (LLD 7.4).
- **P3d: Billing.**
  - Copy the proto; `scripts/gen_proto.py` → `src/connector/gen/`.
  - `adapters/billing/grpc_client.py` implements `EntitlementsPort` (LLD 6.7).
  - `app/plan_gate.py`: 60 s cache, a 24 h last-known value, and the fallback rules from LLD 5.3.
  - `tests/fakes/fake_billing_grpc.py`: an in-process `grpc.aio` server whose limits and outages the test sets.
- **P3e: Outbox and job runner.**
  - `adapters/kafka/producer.py`, `outbox_relay.py`, `schemas.py` (envelope and produced events, `extra="forbid"`).
  - `jobs/runner.py` (`SKIP LOCKED`, retries with backoff) and `jobs/scheduler.py` (unique `(kind, run_key)`).
  - `main_worker.py` starts the relay, runner and scheduler, with graceful shutdown.
- **P3f: Read routes and disconnect.**
  - `app/catalog_service.py` (`ListApps`) and `app/connections.py` (`ListConnections`, `Disconnect`), with Disconnect writing a `revoke` job (sealed payload), the event row and `connector.disconnected`, and bumping the generation.
  - `jobs/handlers/revoke.py` as a stub that only deletes the payload; Phase 4 adds the real revoke.
  - Routes `GET /connectors/v1/apps`, `GET /connectors/v1/connections`, `DELETE /connectors/v1/connections/{id}` and `GET /internal/ping`.
- **P3g: Contracts.**
  - `scripts/gen_contracts.py` writes `contracts/internal-api.openapi.json` and `contracts/events.schema.json`; `make contracts`.
  - `scripts/topics.txt` lists every produced and consumed topic.

**Tests:**
- `tests/integration/test_auth_middleware.py`: no secret or a wrong one → 401 and nothing written; a bad `X-User-Id` → 401; a wrong bearer on `/internal` → 401; the right caller passes; rotation accepts both secrets.
- `tests/integration/test_errors.py`: each error class renders its code and status; a 500 leaks nothing.
- `tests/integration/test_idempotency.py`.
- `tests/integration/test_plan_gate.py` (with the fake billing server): cache hit, billing down with and without a last-known value, missing keys treated as Free.
- `tests/integration/test_outbox_relay.py`: an event row reaches a throwaway topic exactly once, even with two relays.
- `tests/integration/test_jobs_runner.py`: two runners never take the same job; backoff; give up after the maximum attempts.
- `tests/integration/test_read_routes.py`: apps with statuses and counts; the connection list never contains token fields; disconnect is idempotent, removes credentials, queues the revoke job and emits the event.
- `tests/contract/test_contract_files.py`: generated contracts equal the committed files.

**Exit check:**
- all P3 test files pass;
- through `curl` with the dev gateway secret, `GET /connectors/v1/apps` lists GitHub and Notion as `not_connected` for a random user id;
- `contracts/` is committed.

---

## Phase 4: GitHub sign-in end to end

**Goal:** a user connects and disconnects GitHub; tokens are stored encrypted and revoked at GitHub on disconnect.

- **P4a: Outbound HTTP.** `adapters/http/outbound.py`: a shared client per app, a host allow-list check before every request, no redirects, timeouts, a `User-Agent`, and log lines without bodies (LLD 6.3).
- **P4b: OAuth for static apps.**
  - `adapters/oauth/client_store.py` (static clients from `{APP}_CLIENT_ID/SECRET`; an app with no client configured is reported `enabled: false` in `GET /apps`).
  - `token_client.py`: exchange; GitHub revoke via `DELETE /applications/{client_id}/grant`; error mapping.
  - `account_info.py` for GitHub (`GET /user`).
  - Discovery for `oauth_static` simply returns the catalogue's URLs.
- **P4c: Connect use cases.**
  - `app/connect.py`: `StartConnect` and `CompleteConnect`, exactly as LLD 5.3. Reconnect support comes in Phase 5.
  - The warm-up `list_tools` is a no-op until Phase 6.
- **P4d: Routes.**
  - `POST /connectors/v1/apps/{app_id}/connect` (idempotent).
  - `GET /connectors/v1/oauth/callback`: no gateway secret; `302` to `FRONTEND_URL` with `?connected=` or `?error=<code>`; `Cache-Control: no-store`; `Referrer-Policy: no-referrer`.
- **P4e: Revoke.** `jobs/handlers/revoke.py` does the real revoke, with backoff over 24 h, 6 attempts, and deletes the payload either way.
- **P4f: Fake OAuth server.** `tests/fakes/fake_oauth_server.py` (Starlette, run on a random local port inside the test): authorize (auto-approve, or `access_denied` on request), token (code + PKCE check), a GitHub-style grant revoke, a `/user` endpoint, and counters. Point the GitHub app's URLs at it through a test catalogue.
- **P4g: Dev helper.** `scripts/dev_connect.py --user <uuid> --app github` prints the authorize URL through the local service, for the owner's live check.

**Tests:**
- `tests/integration/test_connect_github.py`:
  - full happy path;
  - a reused state fails;
  - an expired state fails;
  - `access_denied` → `?error=OAUTH_DENIED`;
  - an exchange failure → `?error=OAUTH_EXCHANGE_FAILED`;
  - a plan limit → `CONNECTOR_LIMIT`;
  - an existing live connection → `ALREADY_CONNECTED`;
  - two callbacks racing for one user and app end in one connection;
  - `return_to` outside settings is ignored;
  - captured logs contain no fake token.
- `tests/integration/test_disconnect_revoke.py`: disconnect → the job revokes at the fake server → the payload is gone; a revoke failing 6 times stops and logs.
- `tests/unit/app/test_connect.py`: the use case with fake ports.
- `tests/live/test_github_live.py` (owner only): connect a real account through `dev_connect.py`, then disconnect.

**Exit check:**
- all P4 test files pass;
- **owner live check:** with a real GitHub OAuth app whose callback is `http://127.0.0.1:8080/api/v1/connectors/oauth/callback` (needs the gateway change, other-repos #2). If that isn't done yet, register the callback as `http://127.0.0.1:8011/connectors/v1/oauth/callback` for this check only. Connect a real account, see it in `GET /connections`, disconnect, and confirm the grant is gone under GitHub → Settings → Applications.

---

## Phase 5: Notion sign-in, token refresh and reconnect

**Goal:** Notion connects through discovery and dynamic client registration; tokens refresh safely; failed refreshes turn into "needs reconnect".

- **P5a: Discovery.** `adapters/oauth/discovery.py` (LLD 6.4): a 401 + `WWW-Authenticate` → resource metadata → auth-server metadata (falls back to `openid-configuration`). Every URL checked with `host_allowed`; cached for 1 h.
- **P5b: Registration.** `registration.py`: DCR under `conn:lock:dcr:{app_id}`, stored in `oauth_clients` (secret sealed if one is returned). If the metadata has no `registration_endpoint`, use `NOTION_CLIENT_ID/SECRET` from settings; if those are empty too, raise `AppMisconfigured`.
- **P5c: Resource parameter.** Authorize and token requests send `resource=<mcp_url>` for discovery apps. Notion account label comes from the token response's `workspace_name` when present.
- **P5d: Token service.** `app/token_service.py`: `get_fresh_token` with the double-checked lock, `merge_refresh`, the `NEEDS_REAUTH` transition, events and the generation bump, exactly as LLD 5.3. RFC 7009 revoke for apps that publish `revocation_endpoint`.
- **P5e: Reconnect.** `StartReconnect` + `POST /connectors/v1/connections/{id}/reconnect` (idempotent). `CompleteConnect` handles `connection_id` in the state payload by updating the existing row.
- **P5f: Proactive refresh.** `jobs/handlers/proactive_refresh.py` (every 5 min, connections used in the last 7 days, expiring within 10 min, at most 200 per run).
- **P5g: Fake OAuth server, extended.**
  - Protected-resource and auth-server metadata, DCR, `resource` checking, refresh with **rotating single-use refresh tokens** (reusing one returns `invalid_grant`), RFC 7009 revoke.
  - Switches for "refresh always fails" and "metadata points to another host".

**Tests:**
- `tests/integration/test_connect_notion.py`:
  - full happy path through discovery and DCR;
  - two first connects at once register only one client;
  - metadata pointing outside `allowed_hosts` → `APP_MISCONFIGURED`;
  - no registration endpoint and no manual client → `APP_MISCONFIGURED`;
  - `resource` is sent.
- `tests/integration/test_refresh_race.py`: 20 concurrent `get_fresh_token` calls on an expiring token make **one** refresh call, and all callers get the new token; with rotating refresh tokens nobody is signed out.
- `tests/integration/test_needs_reauth.py`: `invalid_grant` → status `needs_reauth`, an event row, `connector.needs_reauth` in the outbox, and the generation bumped; reconnect brings it back to `active` on the same row.
- `tests/integration/test_proactive_refresh.py`.
- `tests/unit/app/test_token_service.py`.
- `tests/live/test_notion_live.py` (owner only).

**Exit check:**
- all P5 test files pass;
- **owner live check:** connect a real Notion workspace on the local stack. Note in the report whether Notion accepted dynamic registration with our callback URL (HLD open question 1), and whether its access tokens expire and its refresh tokens rotate (open question 2). Update `docs/lld.md` section 6.4 with the answers.

---

## Phase 6: MCP read tools and the internal API for llm-service

**Goal:** llm-service can list a user's tools and call them; results are trimmed, rate-limited, protected by circuit breakers and audited.

- **P6a: MCP adapter.**
  - `adapters/mcp/session_factory.py` (`PerCallSessionFactory`, the only file that imports the SDK's transport), `remote_adapter.py` and `mapping.py` (LLD 6.5): pagination for `list_tools`, `call_tool` under a timeout, the content mapping, `isError`, and the HTTP error mapping (`AppAuthError`, `AppRateLimited`, `AppUnavailable`, `CallTimeout`).
- **P6b: Resilience.** `adapters/resilience/breaker.py` and `bulkhead.py` (LLD 6.6), with the `connector_breaker_state` and `connector_bulkhead_rejected_total` metrics.
- **P6c: Use cases.** `app/tool_service.py`: `ListUserTools` (generation cache, singleflight, per-app parallel fetch with a 4 s timeout, one app failing drops only its tools, ordering, the 12-tool cap; write tools hidden until phase 9) and `CallTool` (steps 1–10 of LLD 5.3, with the 12 s deadline passed down as time left).
- **P6d: Audit writer.** `adapters/audit/batch_writer.py` (LLD 6.8) started in the API lifespan and flushed on shutdown; `connector.tool.called` produced in batches; `last_used_at` updated in batches.
- **P6e: Internal routes.** `POST /internal/v1/tools/list`, `POST /internal/v1/tools/call` (caller `llm`), and `GET /internal/v1/users/{user_id}/summary` (caller `admin`), with the models in LLD 7.3. Regenerate `contracts/internal-api.openapi.json`.
- **P6f: Fake MCP server.** `tests/fakes/fake_mcp_server.py`: a FastMCP app over Streamable HTTP on a random local port. Tools `search`, `fetch`, `create_page` and `explode` (returns `isError`). It checks the bearer token and can return 401 once, 401 always, 429 with `Retry-After`, slow responses or a 5xx on request. It counts calls.
- **P6g: Real tool names.**
  - The owner runs `tests/live/test_list_tools_live.py` against real Notion and GitHub connections; it prints each server's tools.
  - Fix `config/catalog.yaml` to the real names, choose the read tools (search and read for each app), and write `when_to_use` / `when_not_to_use` for each.
  - Bump `catalog_version`.
- **P6h: Warm-up.** Turn on the warm-up `list_tools` call after connect (P4c).

**Tests:**
- `tests/integration/test_tools_list.py`:
  - empty for users without connections;
  - only catalogue tools are shown, and an extra server tool stays hidden;
  - names are prefixed;
  - schemas are trimmed;
  - a cache hit makes no MCP call;
  - a generation bump rebuilds the list;
  - one app down still returns the other app's tools;
  - a downgraded plan only lists the usable connections;
  - singleflight: 50 concurrent misses make one MCP call.
- `tests/integration/test_tools_call.py`:
  - happy path;
  - unknown tool → `TOOL_NOT_ALLOWED`;
  - bad args → `INVALID_ARGS`;
  - `isError` → `TOOL_ERROR`;
  - 401 once → a forced refresh and success;
  - 401 twice → `NEEDS_REAUTH` and the status changes;
  - 429 → `APP_RATE_LIMITED` with `retry_after`;
  - slow → `TIMEOUT` inside 12 s;
  - the 11th call in a burst, then 30 per minute → `RATE_LIMITED`;
  - a 4th concurrent call → `RATE_LIMITED`;
  - a long result is cut to the limit with `truncated: true`.
- `tests/integration/test_breaker.py`: 5 failures open the breaker and the next call fails at once without reaching the fake server; after 30 s (frozen clock) one probe goes through.
- `tests/integration/test_audit_writer.py`: rows arrive in batches; a full queue drops and counts; shutdown flushes.
- `tests/contract/test_internal_api_contract.py`: response models match `contracts/internal-api.openapi.json`, and the tool fields match llm-service's `ToolSchema` field names (a fixture copied from `app/models/tool.py`).
- `tests/integration/test_no_secrets_in_logs.py`: a full connect → list → call → refresh → disconnect run; the captured logs contain neither fake token nor any argument value.

**Exit check:**
- all P6 test files pass;
- **owner live check:** with a real Notion connection, `curl` `POST /internal/v1/tools/call` with the `llm` token for `notion__<search tool>` and a real query returns text from the workspace; the same for a GitHub repository search;
- p95 of `tools/list` on a cache hit is under 30 ms locally (a quick loop of 200 calls in the report).

---

## Phase 7: Account deletion, background jobs and the dead-letter queue

**Goal:** deleted users are fully purged; housekeeping runs on its own; failed messages are parked.

- **P7a: Consumer framework.** `adapters/kafka/consumer.py` (decode, inbox check on `event_id`, handler inside a UoW, commit offset; after 5 attempts with backoff of 1, 5, 30, 120 and 600 s → `connector.dlq`) and `dlq.py`.
- **P7b: Purge.** `adapters/kafka/user_consumer.py` → `app/purge.py:PurgeUser`, exactly as LLD 5.3. `tool_calls.user_id` is set to `NULL` through a `SECURITY DEFINER` function in batches of 1,000 (migration `0002` gets a follow-up migration if needed; don't edit an applied migration).
- **P7c: Jobs.** `partitions` (daily: create 3 months ahead, drop older than `AUDIT_RETENTION_MONTHS`), `purge_sweep` (daily), `rekey` (daily and on demand: re-encrypt old-key rows 500 at a time), `idempotency_gc` (hourly), all in the scheduler with times from LLD 11 (IST).
- **P7d: Connection gauge.** The worker refreshes `connector_connections{app,status}` every 5 minutes.
- **P7e: Runbook start.** `docs/runbook.md`: rotate encryption keys (add the new key first, wait for `rekey`, then remove the old one), re-register a DCR client, replay the DLQ, a Notion or GitHub outage.

**Tests:**
- `tests/integration/test_purge.py`: a `user.deleted` on a throwaway topic removes credentials, revokes at both fake apps, deletes pending actions, nulls `tool_calls.user_id`, strips the account labels and bumps the generation; replaying the same event does nothing; a user with no connections is a no-op.
- `tests/integration/test_consumer_dlq.py`: a handler that always fails ends in `connector.dlq` after 5 attempts and the offset moves on.
- `tests/integration/test_jobs_housekeeping.py`: partitions created and dropped; `rekey` moves every row to the new key and they still decrypt; idempotency GC.

**Exit check:**
- all P7 test files pass;
- on the local stack, deleting a test account in auth-service purges its connections within one worker cycle (owner live check; if auth-service isn't running, publish a hand-made `user.deleted` with `scripts/` and say so in the report).

---

## Phase 8: Platform integration check and deployment files

**Goal:** prove the whole path works with the real gateway, llm-service and frontend, once those repos have their changes, and ship the deployment pieces. Code in this repo is small; most of this phase is checking and fixing contract mismatches found end to end.

- **P8a: Deployment.** `deploy/compose.snippet.yml` for granthan-platform: `connector-migrate` (one-off, migrator role), `connector-api`, `connector-worker`; health checks on `/readyz`; 256 MB memory limit each; internal port 8011 only. `README.md` deployment section.
- **P8b: CI.** `.github/workflows/ci.yml` copied from billing-service and adapted:
  - ruff, mypy, import-linter;
  - unit and property tests;
  - integration tests against service containers declared in the workflow (CI is the one place where containers are started, because it has no shared dev services);
  - `make contracts && git diff --exit-code contracts/`;
  - `pip-audit`;
  - an arm64 image build.
- **P8c: Contract check against llm-service.** Read `../llm-service/app/tools/connector*.py` and its contract test if they exist (read only). Compare field names, error codes and timeouts with section 1 of this file, and list every mismatch in the report. Fix this repo only if this repo is wrong.
- **P8d: Frontend support.** If the frontend needs anything this repo doesn't return yet (for example the plan's `connections_allowed` on `GET /apps`, or the app icons as catalogue fields), add it here with tests, and regenerate contracts.
- **P8e: End-to-end script.** `scripts/e2e_check.py` (owner runs it):
  - through the gateway at 8080 with a real JWT: list apps;
  - start a connect and print the URL; wait while the owner approves;
  - list connections;
  - send a chat message through conversation-service that should use `notion__…`;
  - check `tool_calls` has a row with that `request_message_id`;
  - disconnect.

**Tests:**
- `tests/contract/test_gateway_shapes.py`: the exact paths the gateway rewrites to exist, with the expected auth.
- Re-run `tests/contract/test_internal_api_contract.py`.

**Exit check:**
- all P8 test files pass; the CI workflow passes on a branch (owner pushes);
- **owner live check:** `scripts/e2e_check.py` passes on the local stack with other-repos rows 1–4 done. If any of them aren't done, the report lists which, and this phase stays open until they are.

---

## Phase 9: Write actions with user approval

**Goal:** paid users can let the assistant change things in their apps, but only after pressing **Allow** on a card showing the exact action.

- **P9a: Migration.** `0006_pending_actions` as LLD 8.1, plus `forced_args_applied` and `result_url`, a unique index so one message has at most one pending action, and `connector_delete_user_actions` (the runtime role has no DELETE).
- **P9b: Repository and use cases.**
  - `adapters/db/repos/actions.py`.
  - `app/actions.py`: `CreatePendingAction` (called from `CallTool` when `decide_call` returns `CONFIRM`; args plus the catalogue's `forced_args` sealed, summary from `render_summary` with dotted paths such as `{pages.0.properties.title}`, 10-minute expiry, one pending action per request message: `ACTION_ALREADY_PENDING`), `ApproveAction` (checks again without a lock: user not deleted, connection active, plan allows writes, tool still a write tool, frozen args still valid for the app's current schema (`ACTION_STALE`); then under `FOR UPDATE`: still `pending` and not expired, takes one of the day's slots (`conn:writes:{user}:{yyyymmdd}`, IST day, `WRITE_LIMIT_REACHED` with `retry_after` to IST midnight); runs the **stored** args once through the same call path as `CallTool` with the **write** headers; `done` or `failed`; a timeout or lost connection after the request was sent is `OUTCOME_UNKNOWN`, never retried; outbox `connector.action.decided`), `DenyAction`, `GetAction` and `ExpireActions`.
- **P9c: Limits and catalogue.** `connector_writes_per_day` enforced: `0` → `WRITE_NOT_IN_PLAN` at planning time (`CallTool`) **and** again at approval; the counter counts only actions that ran (`done`) or may have run (`OUTCOME_UNKNOWN`). The catalogue gets write tools (placeholders until P6g), `forced_args` per write tool (Notion `allow_async: false`) and `mcp_write_headers`: GitHub's `X-MCP-Readonly: false` and `X-MCP-Tools` = the one write tool are sent **only** for the approved call; listing and reads stay read-only.
- **P9d: Listing.** `ListUserTools` includes write tools only when the plan allows writes; bump the catalogue version.
- **P9e: Routes.** `GET /connectors/v1/actions/{id}` (the card: status, app, summary, times, `error_code`, `result_url` on the app's own hosts, `result_excerpt`; never the arguments), `POST .../approve` and `.../deny` (idempotent, 24 h, responses not sealed). `tools/call` can now return `CallToolConfirm`. New codes `ACTION_NOT_FOUND` (404, also for another user's id), `ACTION_ALREADY_PENDING`, `ACTION_STALE`, `OUTCOME_UNKNOWN`. Regenerate contracts, including the new `contracts/public-api.openapi.json`.
- **P9f: Jobs, purge and rekey.** `expire_actions` every minute; sealed args and results are emptied 30 days after the action ends (in `purge_sweep`; the row, summary and status stay); `PurgeUser` deletes the user's actions; `rekey` covers action args and results.

**Tests:**
- `tests/integration/test_write_actions.py`:
  - a write tool call returns `confirmation_required` and makes no MCP call;
  - approve runs it once, with the stored args (the test changes nothing after creation, and a second approve → `ACTION_NOT_PENDING`);
  - deny runs nothing;
  - after 10 minutes (frozen clock) approve → `ACTION_EXPIRED`;
  - another user's action → 404;
  - a Free user → `WRITE_NOT_IN_PLAN`;
  - the 21st approval of the day on Pro is refused;
  - a failing MCP call → `failed` with an error code;
  - an idempotent approve replays the same response.
- `tests/unit/domain/test_actions.py` (extended): summaries escape control characters and cut long values.
- `tests/contract/test_internal_api_contract.py` (re-run) includes `CallToolConfirm`.

**Exit check:**
- all P9 test files pass;
- **owner live check:** on Pro, asking "create a GitHub issue in <test repo> titled 'connector test'" shows the card, **Allow** creates exactly one issue, and **Deny** on a second try creates none. Needs other-repos rows 6–7.

---

## Phase 10: Hardening and launch checks

**Goal:** measured performance, alerts and a runbook, so the service can go to production.

- **P10a: Load test.** `loadtest/locustfile.py`: 50 users, 80% `tools/list` and 20% `tools/call` against the fake MCP server with 300 ms responses. Record p50, p95 and p99 and the error rate in the report.
- **P10b: Session pool (only if needed).** If p95 of `tools/call` minus the fake server's 300 ms is above 400 ms, build `PooledSessionFactory` (LLD 6.5) behind `MCP_SESSION_POOL=true`, re-run, and record both numbers. Otherwise write "not needed" with the numbers.
- **P10c: Alerts.** `docs/alerts.md` with Prometheus rules for every alert in LLD 15, each with what it means and the first thing to check. Add a `make alerts-check` that runs `promtool check rules` if `promtool` is installed.
- **P10d: Security pass.**
  - `tests/integration/test_security.py`:
    - a discovery response pointing at `169.254.169.254` or `127.0.0.1` is refused before any request;
    - redirects aren't followed;
    - a callback with someone else's state can't attach a connection to the wrong user;
    - `/internal` with a gateway secret but no bearer is refused;
    - problem+json never contains a token, code or argument value.
  - `pip-audit` clean, or each finding explained.
- **P10e: Production config.** Walk through `validate_production()` against `.env.example` for production values; the container runs read-only as user `10001`.
- **P10f: Launch checklist.** `docs/launch-checklist.md`:
  - GitHub OAuth app with the production callback;
  - Notion registration confirmed in production;
  - encryption keys generated and backed up with the database credentials;
  - service tokens set in llm-service and billing;
  - billing's `plans.yaml` has the two limit keys;
  - gateway routes and public callback;
  - `ENABLE_CONNECTORS=true` in llm-service;
  - privacy policy mentions connected apps;
  - alerts routed;
  - the DLQ is empty.
- **P10g: Docs.** Finish `docs/runbook.md`; update `docs/lld.md` with the measured numbers and any design changes made during phases 4–10.

**Tests:**
- `tests/integration/test_security.py`.
- The load test, recorded in the report (not part of the test suite).

**Exit check:**
- with 50 load-test users, p95 of `tools/list` (cache hit) is under 30 ms, p95 of `tools/call` is under 300 ms plus the fake server's delay, there are no errors, and no audit rows are dropped;
- `test_security.py` passes;
- the launch checklist is filled in, with every item ticked or marked with an owner.

---

## Changes needed in other repos (do not edit them; list them in reports)

Each row is a separate prompt for that repo's agent. The status is updated in every phase report.

| # | Repo | Change | Needed by phase | Status |
| --- | --- | --- | --- | --- |
| 1 | billing-service | Add `connectors` and `connector_writes_per_day` to `base_limits` and every plan in `config/plans.yaml` (Free 1/0, Pro 5/20, Max 10/100, org plans as their individual equivalents); bump `catalog_version`; add `CONN_BILLING_TOKEN` to `SERVICE_TOKEN_KEYS` and `.env.example` | 3 (fallback works without it), 8 | not done |
| 2 | api-gateway | `CONNECTOR_SERVICE_URL=http://127.0.0.1:8011`, registry name `connector`; route `/api/v1/connectors/<rest>` → `/connectors/v1/<rest>` with `X-Gateway-Secret` and `X-User-Id`; exactly `GET /api/v1/connectors/oauth/callback` public with a method check (forward the query string unchanged, no `X-User-Id`); `/internal` stays blocked; rate-limit rule `connector_connect` 10 per hour per user; production guard | 4 (live check), 8 | not done |
| 3 | llm-service | `ConnectorTool(BaseTool)` and `connector_client.py`; `ToolRegistry.overlay()`; per-request registry in `request_pipeline.py` for selection, analyzer schemas and dispatch; pass `user_id`, `conversation_id` and `trace_id` to every `ToolDispatcher.dispatch` call (`mode_handlers/*`, `smart/nodes.py`, `deep_research/nodes.py`); untrusted `<connector_result>` wrapping and the system rule in `prompts/builder.py`; sources with `app_id`; settings `ENABLE_CONNECTORS`, `CONNECTOR_SERVICE_URL`, `CONNECTOR_SERVICE_TOKEN`; contract test against `contracts/internal-api.openapi.json` (HLD "llm-service in detail") | 8 | not done |
| 4 | granthan-frontend | Settings → Connectors (cards, connect, disconnect, reconnect, plan-limit message); landing on `?connected=` / `?error=`; a "Used Notion" chip on answers with connector sources | 8 | not done |
| 5 | granthan-platform | Compose services from `deploy/compose.snippet.yml`; `connector_db` and roles; secrets `CONNECTOR_ENCRYPTION_KEYS`, `GITHUB_CLIENT_SECRET`, `GATEWAY_SHARED_SECRET`, service tokens; backups include the encryption keys | 8, 10 | not done |
| 6 | llm-service | Phase 9 (prompt L2): on `confirmation_required`, append a fenced block ` ```connectoraction ` holding only `{"action_id": "<uuid>"}` as the last thing of the answer text (so it is stored with the answer); remove any such fence the model wrote itself; keep it out of history prompts | 9 | not done |
| 7 | granthan-frontend | Phase 9 (prompt F2): render the `connectoraction` fence as a card that loads everything from `GET /api/v1/connectors/actions/{id}` (it trusts only the id from the fence), with Allow and Deny calling `/approve` and `/deny`. **conversation-service is unchanged**: answers already travel as text with fenced blocks | 9 | not done |
| 8 | auth-service | Keep the `user.deleted` shape stable (schema 1.0) | 7 | done (exists) |
| 9 | notification-service (later) | Template for `connector.needs_reauth` ("Reconnect Notion") | After launch | not built |
| 10 | billing-service | List `connector.*` topics in `scripts/topics.txt` if billing's script creates every platform topic | 3 | not done |
