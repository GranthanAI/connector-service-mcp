# P10: connector-service, report (hardening, load test, production readiness)

## Start here
- Phase 10 is built in this repo only. Nothing was pushed (origin/main is `3261d00`). No `.env` and no other repo was edited.
- Real GitHub/Notion connects and every live check are still blocked by billing (prompt B1) and the gateway route (prompt G).
- Decisions for the owner are in "Decisions needed". What is left before launch is at the end.

## What was built
| Step | What |
| --- | --- |
| P10-fix1 | Stuck approvals. Migration `0007` adds `pending_actions.call_started_at` and a partial index. `ApproveAction` marks the call started in its own short transaction right before sending. Job `stuck_actions` (every minute) closes actions `approved` for over 2 minutes: no `call_started_at` -> `failed` / `NOT_RUN` (slot given back, not a write); with it -> `failed` / `OUTCOME_UNKNOWN` (stays counted). Event `connector.action.decided` and metric `connector_stuck_actions_total{outcome}`. |
| P10-fix2 | `perf` pytest marker, excluded by default (`-m 'not live and not perf'`); `make test-perf`; the `tools/list` p95 test moved there; own CI step. |
| P10-fix3 | Production URL guard: PUBLIC_BASE_URL, FRONTEND_URL, OAUTH_CALLBACK_URL must be https and not localhost/loopback/`.local`/ngrok; callback host equals PUBLIC_BASE_URL host; callback path exactly `/api/v1/connectors/oauth/callback`; every extra redirect URI https and not a dev host. |
| P10-fix4 | `scripts/oauth_env.py` (`local`, `tunnel <domain>`, `prod <domain>`) prints `.env` lines and the GitHub/Google/Notion notes, never a secret. README section "Running through the ngrok tunnel". |
| P10a | Load test: `loadtest/run.py` (fake MCP, N service replicas and the driver as separate processes), `loadtest/service.py`, `loadtest/locustfile.py`. Fake MCP got `--tool-delay`, async tools and `/__stats`. |
| P10b | Session pool: **not built**, see the decision below. |
| P10c | `deploy/prometheus/connector-alerts.yml` (14 rules), `docs/alerts.md`, `make alerts-check` (runs promtool when installed; it is not installed here, so the rule file was not machine-checked). |
| P10d | Security tests (SSRF through discovery, redirects not followed, callback connects only the user who started it, another user's action id is 404, header injection refused at catalogue load, error bodies never carry args or tokens). EXPLAIN tests for the hot queries. Catalogue now refuses control characters in MCP header values. |
| P10e | `BILLING_GRPC_TLS` and `BILLING_GRPC_CA_FILE` (plain text stays default; guard requires a readable CA file when set). `scripts/prod_check.py` + `deploy/connector.env.example`: the example passes the guard, `.env.example` is refused with 10 named problems. Real bug fixed: the metrics directory is now created at import, so a read-only container (fresh tmpfs) starts. Verified with `docker run --read-only --user 10001`. |
| P10f, P10g | `docs/launch-checklist.md`, runbook sections (stuck actions, unknown outcome, secret rotation, switching modes, load test), LLD "Changes since 30 Nov". |

## Commits (not pushed; no trailer)
`63ebb17` P10fix1; `0bbccde` P10fix2, P10fix3; `f37a59a` P10fix4; `4f58ebb` P10a; `77a3611` P10c; `d127ecc` P10d; `6120ae1` P10e (TLS); `ebc6f67` P10e/P10f/P10g; one more commit with the `--replicas` flag fix, the LLD numbers and this report.

## Contracts touched
- Error code `NOT_RUN` (an action that never reached the app, `failed`). It appears in the action card's `error_code`; frontend text: "This didn't run. Ask again to retry."
- Migration `0007_action_call_started`. No change to events schema or the public/internal OpenAPI shapes.

## Tests (one file at a time; fake MCP server and throwaway names; no real app calls)
| File | Result |
| --- | --- |
| integration/test_stuck_actions | 4 passed |
| integration/test_security | 20 passed |
| integration/test_query_plans | 10 passed |
| unit/test_settings | 49 passed |
| unit/test_oauth_env | 13 passed |
| unit/test_prod_check | 4 passed |
| unit/test_billing_tls | 3 passed |
| regression: test_write_actions 16, test_actions_routes 7, test_tools_call 18, test_boot_smoke 1 | all passed |

`make lint`: ruff, mypy --strict and import-linter clean (5 contracts kept, 0 broken). `make db-migrate` reaches `0007_action_call_started (head)`. One leftover `conn_test_33617b8b` database (from a killed load run) was found and dropped; none remain. `make test-perf` was not re-run after the final changes. CI: CAN'T CHECK (`gh` is not installed); open GitHub Actions to see it.

## Load test numbers (P10a)
Three processes on one 12-core machine: fake MCP with a 300 ms tool time, the service over real HTTP, the driver. 50 users (1-2 s think time, 80% `tools/list`, 20% `tools/call`) plus 10 approvers, 60 s. Every run: 0 errors, every write ran exactly once at the app, audit rows equal calls and none dropped.

| Replicas | list p50 / p95 / p99 (ms) | call p50 / p95 (ms) | call p95 minus 300 ms | plan p95 | approve p50 / p95 (ms) |
| --- | --- | --- | --- | --- | --- |
| 1 | 51.5 / 298 / 456 | 556 / 2121 | 1821 | 669 | 1564 / 1721 |
| 2 | 29.4 / 62.1 / 95.4 | 453 / 573.5 | 273.5 | 386 | 962 / 1004 |
| 3 | 41.9 / 131 / 253 | 519 / 705 | 405 | 815 | 1497 / 1557 |

Targets: list cache-hit p95 < 30 ms: **fails** at every replica count in this harness (62 ms at best). Call p95 < 300 ms over the tool time: passes at 2 replicas (273.5), fails at 1 and 3. The 3-replica run is worse because the driver, fake server, Postgres and Valkey compete for the same CPUs; it measures the machine, not the service. One process costs about 41 ms of client-side CPU per call and saturates near 30 requests/s of this mix. Capacity comes from replicas (`WEB_CONCURRENCY=1` per container).

## P10b decision: session pool
The rule was to build it only if call p95 minus tool time exceeds 400 ms. At 2 replicas it is 273.5 ms; at 3 (a saturated machine) 405 ms, at 1 replica 1821 ms. Both bad numbers are CPU saturation, not session setup cost alone, so I did not build the pool. **Owner decision:** accept "no pool, scale replicas", or ask for the pool and a re-measure on a machine where the load generator has its own cores.

## oauth_env output
`uv run python -m scripts.oauth_env local`
```
# connector-service .env for: local
FRONTEND_URL=http://127.0.0.1:3000
PUBLIC_BASE_URL=http://127.0.0.1:8080
OAUTH_CALLBACK_URL=http://127.0.0.1:8011/connectors/v1/oauth/callback
OAUTH_EXTRA_REDIRECT_URIS=http://127.0.0.1:8080/api/v1/connectors/oauth/callback

# GitHub: GranthanAI Connector (dev); set its callback to http://127.0.0.1:8011/connectors/v1/oauth/callback
#   (a GitHub OAuth app has ONE callback; GITHUB_CLIENT_ID and GITHUB_CLIENT_SECRET in .env must be that app's)
# Google console, Authorized JavaScript origins: http://localhost, http://localhost:3000, http://127.0.0.1:3000
# Notion registration: no client yet. Register ONCE after these URLs are final: uv run python -m scripts.oauth_client register --app notion
# note: Notion registers once with every callback you will use: pass --tunnel-domain so the tunnel's is included.
```
`uv run python -m scripts.oauth_env tunnel example.ngrok-free.app`
```
# connector-service .env for: tunnel
FRONTEND_URL=https://example.ngrok-free.app
PUBLIC_BASE_URL=https://example.ngrok-free.app
OAUTH_CALLBACK_URL=https://example.ngrok-free.app/api/v1/connectors/oauth/callback
OAUTH_EXTRA_REDIRECT_URIS=http://127.0.0.1:8011/connectors/v1/oauth/callback,http://127.0.0.1:8080/api/v1/connectors/oauth/callback

# GitHub: GranthanAI Connector (tunnel): a second GitHub app; set its callback to https://example.ngrok-free.app/api/v1/connectors/oauth/callback
#   (a GitHub OAuth app has ONE callback; GITHUB_CLIENT_ID and GITHUB_CLIENT_SECRET in .env must be that app's)
# Google console, Authorized JavaScript origins: http://localhost, http://localhost:3000, http://127.0.0.1:3000, https://example.ngrok-free.app
# Notion registration: no client yet. Register ONCE after these URLs are final: uv run python -m scripts.oauth_client register --app notion
# note: The tunnel only forwards /api to the gateway, so connecting works only once the gateway route exists (Prompt G).
# note: Stop the tunnel when you are not testing: it makes your dev stack reachable from the internet.
```

## Decisions needed
1. P10b: no session pool, scale replicas (see above).
2. The list p95 target of 30 ms: keep it, or restate it (the harness shows 62 ms at 2 replicas on a shared machine).
3. Notion: pick the ngrok static domain before registering the Notion client (it registers once with every redirect URI).

## What is left before launch
In this repo:
- Run `make test-perf` on a quiet machine; confirm CI is green (I could not read it).
- Install promtool and run `make alerts-check`.
- Fill the launch checklist (`docs/launch-checklist.md`) with production values; run `scripts/prod_check.py` against the real production env.

Other repos and owner actions:
- **B1 billing (blocker):** `connectors` and `connector_writes_per_day` in `plans.yaml`, the CONN token in `SERVICE_TOKEN_KEYS`, the gRPC server on the port the connector uses. Nothing live works until this is done.
- **G gateway:** route `/api/v1/connectors/*` to the connector service (the tunnel and the frontend need it).
- **L1/L2 llm-service:** tool listing/calls through the connector, the `connectoraction` fence.
- **F1/F2 frontend:** Settings -> Connectors and the approval card. The frontend has none of this yet (no `connectors` folder, HEAD `0fc9685` is only tunnel mode).
- auth-service `ALLOWED_CORS_ORIGINS` needs `http://localhost:3000`; Google console origins; move the Google client JSON out of `Granthan/docs/`; reset the GitHub client secret that was pasted in chat; fix the Gmail SMTP login (auth-service and billing share it).
- Shared Kafka listener edit in `../docker-compose.yml`.
- Live checks never run for real apps: P4/P5/P6g/P7/P9 (connect GitHub and Notion, a read call, a write approval, account deletion).
