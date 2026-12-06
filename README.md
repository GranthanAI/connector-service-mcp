# connector-service

GranthanAI's MCP gateway. It holds users' OAuth tokens for other apps (GitHub, Notion) and makes MCP tool calls on
behalf of llm-service. Where things are: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) (one page: folder map, the three request flows, add an app in 5 steps). Design: [docs/hld.md](docs/hld.md) and [docs/lld.md](docs/lld.md). Build plan: [PHASES.md](PHASES.md).
Rules for agents: [AGENTS.md](AGENTS.md).

Status: Phase 0 (skeleton and tooling). The service boots and answers health checks; it has no business logic yet.

## Ports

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
| Valkey / Redis (graphgpt-redis) | 6379 (this service: db 3; tests: db 15) |
| **connector-service** | **8011** |

Always use `127.0.0.1`, never `localhost` (Windows resolves `localhost` to IPv6 first).

## Run on the host

This service creates no containers of its own for Postgres, Valkey or Kafka. It uses the shared ones from
`../docker-compose.yml`.

```
make infra-up      # shared Postgres, Redis, Kafka (skip if already running)
make setup         # .env from .env.example, uv sync
make db-create     # connector_db (safe to run twice)
make topics        # Kafka topics this service produces (safe to run twice)
make dev           # API on http://127.0.0.1:8011
make worker        # worker (Phase 0: starts and waits for a signal)
```

Check it:

```
curl http://127.0.0.1:8011/healthz    # process is up
curl http://127.0.0.1:8011/readyz     # postgres required (503 when down); valkey or kafka down = 200 "degraded"
curl http://127.0.0.1:8011/metrics    # Prometheus
```

## Run in Docker (network `graphgpt-net`)

```
make docker-build
make docker-up     # connector-api (127.0.0.1:8011) and connector-worker
make docker-down
```

Inside the network the infra is reached by container name (`graphgpt-postgres:5432`, `graphgpt-redis:6379`,
`graphgpt-kafka:9092`); `docker-compose.yml` overrides those URLs. billing-service runs on the host in dev, so the
container reaches it at `host.docker.internal:50061`. One image runs both processes: the API (default command) and
`python -m connector.main_worker`.

## Tests and lint

One test file at a time (the owner runs the full suite):

```
make test FILE=tests/unit/test_settings.py
make lint          # ruff, mypy --strict, import-linter
```

Tests use the shared dev services with throwaway names (never Testcontainers) and never call real apps.

## Layers (LLD section 2)

```
api  ->  app (use cases + ports)  ->  domain (standard library only)
jobs ->  app
adapters implement the ports; platform/wiring.py is the only place that knows which adapter fills which port
```

| Layer | May import | Must not import |
| --- | --- | --- |
| `domain` | standard library | everything else |
| `app` | `domain`, its own ports | adapters, api, jobs, fastapi, sqlalchemy, httpx, mcp |
| `adapters` | `domain`, `app`, third-party libraries | api, jobs |
| `api` | `app`, `domain`, `wiring` | adapters (only through `wiring`) |
| `jobs` | `app`, `domain`, `wiring` | api |

`make lint` enforces these with five import-linter contracts.

## Contracts (summary; details in PHASES.md "Contracts")

- **llm-service -> connector-service** (Bearer): `POST /internal/v1/tools/list` and `/internal/v1/tools/call`.
- **api-gateway -> connector-service**: `/connectors/<rest>` becomes `/connectors/v1/<rest>` with `X-Gateway-Secret` and
  `X-User-Id`; only `GET /connectors/oauth/callback` is public; `/internal/*` is never routed.
- **connector-service -> billing-service** (gRPC): `GetEntitlements`, limit keys `connectors` and `connector_writes_per_day`.
- **Kafka**: consumes `user.deleted`; produces `connector.connected`, `.disconnected`, `.needs_reauth`, `.tool.called`,
  `.action.decided` and `connector.dlq`.

## Adding an app

An app is one folder under `connectors/` plus two env vars; no Python changes.

```
cp -r connectors/_template connectors/<id>      # edit connector.yaml and tools.md (comments say what each field does)
uv run python -m scripts.gen_env_example         # lists the app's two OAuth env vars in .env.example
# set CONNECTOR_<ID>_CLIENT_ID / CONNECTOR_<ID>_CLIENT_SECRET, then restart connector-service
```

A mistake in the folder stops the start with a message that names the file and the field. A brand-new kind of sign-in,
account lookup, revoke or adapter is one class and one dict entry in `src/connector/connectors/`. Details:
[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md). The old env names (`GITHUB_CLIENT_ID`, `NOTION_CLIENT_ID`, ...) still work for
one more release and log a warning at start.

## Running through the ngrok tunnel

The frontend has a tunnel mode (`npm run dev:tunnel` and `npm run tunnel` in granthan-frontend): the browser uses
`https://<your-ngrok-domain>` and the dev server forwards `/api` to the gateway on 8080. Claim a free static ngrok domain and
always start the tunnel with it, so the Google and GitHub settings do not change on every restart.

`uv run python -m scripts.oauth_env tunnel <ngrok-domain>` prints the connector `.env` lines (`FRONTEND_URL`, `PUBLIC_BASE_URL`,
`OAUTH_CALLBACK_URL`, `OAUTH_EXTRA_REDIRECT_URIS`) and, as comments, the GitHub callback, the Google origin to add, and a
warning if Notion's registered client lacks one of the redirect URIs. `local` and `prod <domain> [--api-domain <d>]` print the
other two sets. It prints URLs only and changes nothing: copy the lines into `.env` yourself.

- **A GitHub OAuth app has one callback.** Local, tunnel and production each need their own GitHub app; swap
  `CONNECTOR_GITHUB_CLIENT_ID`, `CONNECTOR_GITHUB_CLIENT_SECRET` and `OAUTH_CALLBACK_URL` together.
- **Decide the ngrok domain before registering Notion.** A registered client keeps the redirect URIs it was registered with;
  adding one later means registering a new client (old connections keep the old one). `oauth_env local --tunnel-domain <d>`
  lists every URL to register once.
- Through the tunnel, connect from the Settings page (through the gateway), not `dev_connect` (which calls 8011 directly).
- Stop the tunnel when you are not testing, and never use it or dev secrets in production (`ENV=prod` refuses http, localhost,
  ngrok and `*.local` URLs).

## Deployment

`deploy/compose.snippet.yml` holds the three services for the platform's compose file (`granthan-platform`, a separate
repo): `connector-migrate` (one-off `alembic upgrade head` as the DDL role; the API and worker wait for it),
`connector-api` (port 8011, internal only) and `connector-worker` (health port 8012, internal only). Each has a health
check on `/readyz`, 256 MB of memory, user 10001 and a read-only root filesystem with a tmpfs on `/tmp`. The same image
runs all three (`docker build .`); CI builds it for amd64 and arm64.

What the platform has to provide:

| What | Detail |
| --- | --- |
| Postgres | The database `connector_db` and two roles from `deploy/sql/roles.sql`, with **real passwords**: `connector_migrator` (DDL, used only by `connector-migrate`) and `connector_app` (DML only, used by the API and worker) |
| Valkey / Redis, Kafka | Valkey for caches, locks and rate limits; Kafka with the topics in `scripts/topics.txt` (`make topics`); the worker consumes `user.deleted` and produces the `connector.*` topics |
| billing-service | `BILLING_GRPC_TARGET` and a token listed in billing's `SERVICE_TOKEN_KEYS` as `CONN_BILLING_TOKEN` |
| api-gateway | The route `/api/v1/connectors/*` to `connector-api:8011/connectors/v1/*`, **including the public OAuth callback** (no session; the service trusts only its one-time `state`) |
| llm-service | `CONNECTOR_SERVICE_TOKEN` = the `llm:` entry of `INTERNAL_SERVICE_TOKENS` |
| Secrets in `connector.env` | `DATABASE_URL`, `MIGRATION_DATABASE_URL`, `VALKEY_URL`, `KAFKA_BOOTSTRAP_SERVERS`, `CONNECTOR_ENCRYPTION_KEYS` (see `docs/runbook.md` to rotate), `GATEWAY_SHARED_SECRET`, `INTERNAL_SERVICE_TOKENS`, `CONN_BILLING_TOKEN`, `CONNECTOR_GITHUB_CLIENT_ID` / `CONNECTOR_GITHUB_CLIENT_SECRET` (one pair per `oauth_static` connector, named in its `connector.yaml`), `PUBLIC_BASE_URL`, `FRONTEND_URL`, `OAUTH_CALLBACK_URL` (and `OAUTH_EXTRA_REDIRECT_URIS`), `ENV=prod`, optionally `SENTRY_DSN` |
| GitHub OAuth app | One **per environment**, with the callback `{PUBLIC_BASE_URL}/api/v1/connectors/oauth/callback` |
| Notion | No app to create: the service registers itself once (dynamic client registration). Run `uv run python -m scripts.oauth_client register --app notion` once per environment, and again when a redirect URI changes (`docs/runbook.md`) |

With `ENV=prod` the service refuses to start while any setting still has a development value. `GET /readyz` on the API
needs Postgres; on the worker (8012) it needs Postgres, an assigned Kafka consumer and a recent outbox-relay loop.

## Configuration

Every setting is in `.env.example` with a comment. With `ENV=prod` the service refuses to start if any setting still
has a development value or a secret is missing (`Settings.validate_production()` lists every problem).
