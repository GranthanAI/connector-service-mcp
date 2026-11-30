# P0: connector-service, report

## STEP 0: machine check
- Containers up: graphgpt-postgres (host 5433->5432, also 5432), graphgpt-redis (6379), graphgpt-kafka (9092). `graphgpt-net` exists.
- Port 8011 free. Redis db 3 `DBSIZE` = 0 before. No new infra containers, volumes or networks were created (`docker ps` after: same 11 names; only the Kafka topics `connector.*` were added to the shared broker).
- **Finding:** `graphgpt-redis` is attached only to `conversation-service_default`, NOT `graphgpt-net` (postgres, kafka and billing-valkey are on `graphgpt-net`). See exit check 5.
- Repo folder is `connector-service-mcp`; docs arrived as `docs/GranthanAI_Connector_Service_*.md` and `docs/PHASES.md`. I copied PHASES.md to the root and renamed the docs to `docs/hld.md`, `docs/lld.md` (committed in P0a).

## Commits (not pushed; no Co-Authored-By trailer, per the owner's saved preference, which conflicts with PHASES.md rule 2)
P0a project setup + docs; P0b layers/contracts; P0c settings, observability, redaction, clock, ids; P0d app, health, correlation, worker; P0e Dockerfile, compose, Makefile, scripts, roles.sql, alembic, plus README, AGENTS.md, .env.example (P0f content landed in this commit).

## Pinned `mcp`: 2.3.0

## Contracts touched: none (only /healthz, /readyz, /metrics).

## Tests (one file at a time)
| File | Result |
| --- | --- |
| tests/unit/test_settings.py | 34 passed |
| tests/unit/test_ids.py | 5 passed |
| tests/unit/test_redaction.py | 7 passed |
| tests/integration/test_health.py | 9 passed |

## Exit check
1. DONE: `make setup && make db-create && make dev` booted on 127.0.0.1:8011; `/healthz` 200; `/readyz` 200 with postgres, valkey, kafka "ok".
2. DONE: `make db-create` twice: "created", then "already exists".
3. DONE: `make lint` clean (ruff, mypy --strict, 5 import-linter contracts kept).
4. DONE: four test files pass.
5. **DONE after follow-up (see reports/P2-report.md):** originally partial. `make docker-build` and `docker-up` work; connector-api and connector-worker stay up; Postgres and Kafka reach "ok" by container name. **Valkey times out** (`graphgpt-redis` not resolvable from `graphgpt-net`), so `/readyz` is 200 `degraded`, not all ok. I did not change the shared infra. Then `make docker-down` ran.
6. DONE: no new infra containers.
7. This report.

## Decisions needed
1. Redis network: attach `graphgpt-redis` to `graphgpt-net` (fix in `../docker-compose.yml` / recreate), or let me add `conversation-service_default` as a second network in this compose?
2. Trailer: PHASES.md says add the session trailer; your memory says none. I followed memory. AGENTS.md keeps the PHASES.md text verbatim.
3. Redaction keeps `error_code`, `status_code`, `content_type`, `content_length` visible (the LLD regex would drop them).
4. import-linter: `allow_indirect_imports = true` on the "api via wiring" and "gen" contracts (wiring is the bridge).
5. Dockerfile: `rm -rf` of the Prometheus dir replaced by `find -delete`; the dir is created at build time so the worker (which skips the API CMD) can write metrics.

## Not done
Anything after Phase 0. `make db-migrate`, `proto`, `contracts` are stubs until Phase 2-3. Prompt 2 not started.

## Summary
1. Skeleton, settings with prod guard, metrics, redaction, UUIDv7, health routes built.
2. Host run works against shared Postgres, Redis, Kafka.
3. Lint and the four test files pass.
4. Docker image builds and runs; Valkey unreachable because graphgpt-redis is on another network.
5. Nothing pushed; waiting on the Redis network decision.


## Follow-up (added in Phase 2)
The owner ran `docker network connect graphgpt-net graphgpt-redis`. Re-checked twice (after P0 and during P2): `make docker-up` gives `/readyz` 200 `{"status":"ok","details":{"postgres":"ok","valkey":"ok","kafka":"ok"}}`, connector-worker stays up, `make docker-down` clean. The attachment does not survive recreating the redis container, so add `graphgpt-net` to that container's compose file.
