# connector-service

GranthanAI's MCP gateway. It holds users' OAuth tokens for other apps (GitHub, Notion) and makes MCP tool calls on
behalf of llm-service. Design: [docs/hld.md](docs/hld.md) and [docs/lld.md](docs/lld.md). Build plan: [PHASES.md](PHASES.md).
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
adapters implement the ports; wiring.py is the only place that knows which adapter fills which port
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

## Configuration

Every setting is in `.env.example` with a comment. With `ENV=prod` the service refuses to start if any setting still
has a development value or a secret is missing (`Settings.validate_production()` lists every problem).
