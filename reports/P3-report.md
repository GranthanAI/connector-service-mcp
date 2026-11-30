# P3: connector-service, report (request plumbing, plan limits, outbox, jobs, read routes)

## Owner answers applied (from the P1 and P2 decision lists)
- `WriteLimitReached` (`WRITE_LIMIT_REACHED`, 429, retryable) added and listed in `docs/lld.md` 4.8; the write day is the IST calendar day (`domain/calendar.py`: `ist_day`, `seconds_until_ist_midnight`). Not used before Phase 9.
- `DecryptError` (and `CatalogError`, `ToolSchemaTooLarge`) render as `500 INTERNAL` with no detail; the log line and `connector_decrypt_failures_total` carry the cause.
- `RATE_TOOL_LISTS_PER_MIN=120` is a setting (settings.py, `.env.example`, the `list_user` bucket).

## Commits (not pushed; no trailer)
P3a-P3c middleware, problem+json errors, idempotent routes; P3d billing client, PlanGate; P3e outbox, relay, runner, scheduler; P3e-P3g worker, routes, Disconnect, ListApps, contracts, topics; three test commits; `keep grpc_code visible in logs`; this report.

## Contracts touched
- `contracts/internal-api.openapi.json`: `GET /internal/ping` -> `{caller}` (tool routes arrive in Phase 6).
- `contracts/events.schema.json`: the five produced events (strict, `additionalProperties: false`) and consumed `user.deleted` (lenient).
- Public routes added: `GET /connectors/v1/apps`, `GET /connectors/v1/connections`, `DELETE /connectors/v1/connections/{id}` (204).
- `proto/granthan/billing/v1/billing.proto` copied unchanged; `make proto` generates `src/connector/gen/`; `make proto-check` now diffs it (matches).
- `scripts/topics.txt` updated; `make topics` is safe twice (all six `connector.*` topics exist).

## Tests (one file at a time, shared Postgres, graphgpt-redis, Kafka, throwaway names)
| File | Result |
| --- | --- |
| tests/integration/test_auth_middleware.py | 10 passed |
| tests/integration/test_errors.py | 71 passed (every error class, retry-after, validation, raw 500) |
| tests/integration/test_body_limit.py | 4 passed |
| tests/integration/test_idempotency.py | 9 passed |
| tests/integration/test_plan_gate.py | 12 passed (real gRPC client against the fake billing server) |
| tests/integration/test_outbox_relay.py | 5 passed (two relays, 45 rows, exactly once; closed-port broker) |
| tests/integration/test_jobs_runner.py | 10 passed |
| tests/integration/test_read_routes.py | 11 passed |
| tests/unit/app/test_connections.py | 7 passed |
| tests/unit/app/test_plan_gate_unit.py | 5 passed |
| tests/unit/test_calendar.py | 2 passed |
| tests/contract/test_contract_files.py | 3 passed |
| Regression: test_health.py 9, test_repos.py 19 (2 new), test_valkey_primitives.py 13, test_fakes_parity.py 10, test_keys_single_place.py 1, test_redaction.py 7 | passed |

## Exit check
1. DONE: every Phase 3 test file passes.
2. DONE: `make lint` clean (ruff, mypy --strict on 100 files, 5 import contracts; `app/` imports no grpc, aiokafka, sqlalchemy or redis).
3. DONE on the host, with `make dev` and `make worker` both running:
   - `GET /connectors/v1/apps` with the dev gateway secret lists **notion** and **github**, both `not_connected`; without the secret: **401** `UNAUTHENTICATED`.
   - `GET /internal/ping` with the dev `llm` token: `{"caller":"llm"}`; without a token: 401.
   - **Billing was running on 50061 and refused us**: `GetEntitlements` answered `UNAUTHENTICATED` for our dev `CONN_BILLING_TOKEN` (and for billing's example `dev-service-token`; its real `.env` value is not ours to read). So PlanGate used the fallback and `connections_allowed` was `null` (unlimited), not the Free value 1. Fix is other-repos row 1: add our token to billing's `SERVICE_TOKEN_KEYS` and put the same value in our `.env` as `CONN_BILLING_TOKEN`.
4. DONE: `make topics`: `connector.connected`, `.disconnected`, `.needs_reauth`, `.tool.called`, `.action.decided`, `.dlq` all exist (6 found, 0 created: made earlier in Phase 0). `contracts/` committed.
5. DONE: after the runs, no `conn_test_*` databases (empty), no `conn_test_*` keys on redis db 15 (empty), no `conn_test_*` Kafka topics (0).
6. Extra, in Docker: `make docker-up` gives `/readyz` all "ok"; `docker stop connector-worker` ends in 2 s with exit code 0 and logs `job_runner_stopped`, `outbox_relay_stopped`, `worker stopped` (SIGTERM path). Windows host runs were stopped by killing the processes, so the graceful path was verified only in Docker.

## Decisions needed
1. **Billing token** (above): billing's `SERVICE_TOKEN_KEYS` needs our token (row 1). Until then listing shows "unlimited" and **connect would be refused** (`for_connect` with nothing known raises `AppUnavailable("billing")`), as the LLD says. Should a missing token in dev instead fall back to Free? I kept the LLD behaviour.
2. **Idempotency rows older than 24 h** are treated as a new request inside `begin()` (not just by the hourly GC), and `IdempotencyRepo` gained `release(scope, key)`, used for 5xx so the client can retry with the same key. 4xx answers are stored and replayed.
3. **Job claims take `kinds`**: a runner claims only kinds it has a handler for, so a worker from an older release never burns attempts on a newer job kind. A job with no handler anywhere just waits.
4. **Job retry timing**: after failed attempt n the wait is 1 minute x 2^(n-1) (60 s, 120 s, ...), capped at 6 h; `revoke` has 6 attempts.
5. **Outbox relay** uses `FOR UPDATE SKIP LOCKED` row locks (as the prompt says) rather than billing's advisory lock, so two relays share the work. Delivery is at-least-once; the exact-once check holds when no process crashes between the broker ack and the commit.
6. **Middleware**: the 500 safety net lives in `CorrelationMiddleware` (so the correlation header is on every 500). `BodyLimitMiddleware` buffers up to 64 KiB before the app runs, so a chunked oversize body gets the same 413 (FastAPI would otherwise turn a mid-read failure into a 400).
7. `Container` fields are now required (no `None` defaults); tests build one with `tests/support/containers.py`.
8. `connector_valkey_errors_total` also counts `limits_cache` failures; `grpc_code` is kept visible by the log redactor.
9. New error classes for the HTTP layer: `Unauthenticated`, `ForbiddenCaller`, `RequestTooLarge`, `InvalidRequest`, `IdempotencyMismatch`, `IdempotencyInProgress` (409, retryable), `IdempotencyKeyRequired`, `Internal`.
10. gRPC channel is insecure (internal network); revisit for TLS before production.

## Not done
- Real `revoke` at the apps (Phase 4); the handler only proves the sealed payload is readable and deletes it.
- Tool routes and models (Phase 6), the OAuth callback and connect routes (Phase 4). `GET /connectors/v1/oauth/callback` currently answers 404 without the secret, so it already bypasses the secret check.
- The `connector.dlq` consumer and `user.deleted` handling (Phase 7). `UserDeleted` is defined only.
- Other repos untouched. Row 1 (billing token and plan keys) is still needed; row 2 (gateway route and public callback) is needed in Phase 4.

## Summary
1. Middleware (correlation, body limit, gateway secret, service bearer), problem+json errors and idempotent routes built.
2. Billing gRPC client, PlanGate with cache and fallbacks, outbox with relay, job runner and scheduler built; the worker runs all three and stops cleanly.
3. Apps, connections and disconnect routes work, with sealed revoke jobs and `connector.disconnected` events; contracts generated and checked by a test.
4. All Phase 3 tests pass (about 150 new), lint is clean, nothing is left in the shared services.
5. Live billing refused our dev token, so limits fell back; nothing pushed after `593aa79`; stopped after Phase 3.
