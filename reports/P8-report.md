# P8: connector-service, report (platform integration check and deployment files)

## Start here
- `reports/P7-report.md` exit checks were done. P7 decisions 1-4 accepted as built; 5 built now (P8-worker).
- **Other repos (read only, checked 3 Dec): nothing has changed in any of them since 29 Nov.**

| Repo | Commit | What this phase needs | State |
| --- | --- | --- | --- |
| billing-service | `bf1e4b1` | `connectors` and `connector_writes_per_day` in `config/plans.yaml`; `CONN_BILLING_TOKEN` in `.env.example` | **Not there** (Prompt B1) |
| api-gateway | `0079f02` | a `/api/v1/connectors/*` route | **Not there** (Prompt G) |
| llm-service | `42b5c5b` | `app/tools/connector*.py` | **Not there** (Prompt L1) |
| granthan-frontend | `18f711f` | `src/features/connectors` | **Not there** (Prompt F1) |

## What was built
| Step | What |
| --- | --- |
| P8-worker | `worker_health.py`: a small uvicorn server inside the worker on `WORKER_HEALTH_PORT` (8012, checked free; host `127.0.0.1`, `0.0.0.0` in a container): `/healthz`, `/readyz`, `/metrics`. `/readyz` is 503 unless Postgres answers, every Kafka consumer has partitions assigned and no loop error, and the outbox relay finished a loop in the last 60 s; the body names the failing part and never an exception text. `consumer_lag{topic,partition,group}` is filled every 30 s (end offset minus committed offset); `outbox_lag_seconds` was already filled. The worker also stops on Ctrl+Break (Windows). |
| P8-smoke | `tests/integration/test_boot_smoke.py` (marker `smoke`): starts the **real** `uvicorn connector.main_api:app` and `python -m connector.main_worker` as subprocesses on random ports, against a throwaway database, the shared Valkey, a throwaway Kafka topic (new settings `KAFKA_USER_DELETED_TOPIC` and `KAFKA_DLQ_TOPIC`) and the fake billing gRPC server. Checks `/readyz` on both, `GET /connectors/v1/apps` (the call that returned 500 under uvicorn in P7), `POST /internal/v1/tools/list`, the worker's `/healthz`, `/readyz`, `/metrics`, then stops both within 20 s. |
| P8a | `deploy/compose.snippet.yml` (`connector-migrate` one-off as the DDL role, `connector-api`, `connector-worker`; `/readyz` checks; 256 MB; user 10001; read-only root with a tmpfs on `/tmp`; ports only exposed on the platform network). `docker-compose.yml` now has the same health checks. README "Deployment" section: what the platform must provide (database and roles, Valkey and Kafka, billing, the gateway route including the public callback, the secrets list, a GitHub OAuth app per environment, the Notion registration step). |
| P8b | `.github/workflows/ci.yml`: **check** (`make lint`, unit + contract tests, `make contracts` + `git diff --exit-code`, `make proto-check`, `pip-audit` report-only, amd64 + arm64 image build) and **integration** (service containers postgres:16 on 5433 with the dev password, redis:7, single-node KRaft Kafka; runs every integration file one at a time, including the smoke test). No code changes were needed for CI: the tests' defaults already match. |
| P8c | **L1 not done**: `llm-service/app/tools/connector*.py` does not exist, so there is nothing to compare. Skipped. |
| P8d | Catalogue and `GET /apps`: `description`, `icon` (a plain key) and `manage_url` (null for Notion) per app; schema, loader, models; catalogue `2026-12-03-v4`. Public models are not in `contracts/`; `contracts/` is unchanged and current. |
| P8e | `scripts/e2e_check.py --jwt <token>`: lists apps, starts a connect and prints the URL, waits for Enter, lists connections, creates a conversation and sends one message through the gateway, looks in `tool_calls` for a row (by the message id, or any row from this user since the run began), disconnects. Prints PASS/FAIL/SKIP per step; stops and names the missing prerequisite (gateway route, billing limits, enabled app, llm tool use). |

## Commits (not pushed; no trailer)
`P8-worker, P8d`; `P8-smoke, P8a, P8b` (smoke test, deploy snippet, CI, README, gateway shapes test, configurable topic names); `P8a, P8e` (compose health checks, e2e script); this report.

## Contracts touched
- `GET /apps` gains `description`, `icon`, `manage_url` per app (additive). Metric `consumer_lag` now has labels `topic, partition, group`. New settings `WORKER_HEALTH_PORT`, `WORKER_HEALTH_HOST`, `KAFKA_USER_DELETED_TOPIC`, `KAFKA_DLQ_TOPIC` (all in `.env.example`). `contracts/` regenerated: no change.

## Tests (one file at a time on the shared services; fakes and throwaway names)
| File | Result |
| --- | --- |
| integration/test_worker_health | 6 passed |
| integration/test_boot_smoke (`smoke`) | 1 passed (about 25 s) |
| contract/test_gateway_shapes | 6 passed |
| unit/test_catalog_loader | 14 passed (2 new) |
| contract/test_contract_files | 3 passed |
| regression: test_read_routes 11, test_tools_list 17, test_purge 5, test_connect_github 21, unit/app/test_connect 22 | all passed |

The CI **check** job's commands, run locally: `make lint` clean (ruff, mypy strict, 5 import contracts), 294 unit and contract tests passed, `make contracts` leaves no diff, `make proto-check` matches billing-service, `pip-audit` found no known vulnerabilities (it audited an isolated environment, not this project's venv, because another venv was active: re-check in CI). The arm64 build and the **integration** job need CI; I built the amd64 image locally.

## Exit checks
1. Every P8 test file passes; lint clean; contracts committed: **done**.
2. `make docker-build && make docker-up`: **partly**. The image builds; `connector-api` is **healthy** and `/readyz` returns 200 on 127.0.0.1:8011. The worker is **unhealthy** here, and its health check says why: `consumer:connector-user: not_assigned`. The shared dev Kafka (`../docker-compose.yml`, `graphgpt-kafka`) advertises only `PLAINTEXT://127.0.0.1:9092`, so a container on `graphgpt-net` gets the broker's address and then cannot reach it ("Unable connect to node with id 1 ... 127.0.0.1:9092"). Postgres and the outbox relay report `ok`. This is the shared infra's listener setup, not this service. Fix (your decision, shared file, not mine): add a second listener to that Kafka, for example `INTERNAL://graphgpt-kafka:9094` advertised next to the existing one, and set `DOCKER_KAFKA_BOOTSTRAP_SERVERS=graphgpt-kafka:9094`. The check also caught a mistake of mine (a compose `environment:` block replaced the container-network URLs); fixed. `make docker-down` done.
3. CI check-job commands pass locally: **done** (the real CI run needs a pushed branch).
4. No `conn_test_*` databases, Valkey keys or Kafka topics left: **checked, none**.
5. Owner end-to-end check: **waiting for other repos** (table above). When B1, G, L1, F1 and the P6g tool names are done: `uv run python -m scripts.e2e_check --jwt <token>`. I ran it against the stopped gateway: it reports `FAIL gateway reachable` and stops, as designed.

## Problems found and fixed
1. The compose change that gave the worker a `WORKER_HEALTH_HOST` replaced the whole `environment` block of the shared anchor, so the container fell back to `127.0.0.1` URLs. Found by the new worker health check; fixed by moving the variable into the anchor.
2. uvicorn exits with the stopping signal's status after a clean shutdown (3 after Ctrl+Break on Windows, -15 after SIGTERM). The smoke test accepts those codes and checks the log for "Application shutdown complete".

## Decisions needed
1. The shared dev Kafka's listener (above): add the internal listener to `../docker-compose.yml`? Until then the containerised worker stays unhealthy in dev; running the worker on the host (`make worker`) works.
2. The compose snippet uses `WEB_CONCURRENCY=1` for the 256 MB limit. OK, or raise the limit?
3. The integration CI job runs files one at a time (as locally), which takes longer but avoids interference between files that share one migrated database.

## Not done
- P8c (L1 not done), exit check 5, the real CI run, the arm64 build.
- Everything in other repos: Prompts B1, G, L1, F1.
- Not pushed.

## Summary
1. The worker has a health port with real readiness (Postgres, Kafka assignment, relay liveness) and fills `consumer_lag`.
2. A smoke test boots the real API and worker as processes; it would have caught the P7 `GET /apps` bug.
3. Deployment snippet, CI workflow, README deployment section and an e2e script are in place; the CI check commands pass locally.
4. `GET /apps` carries description, icon and manage_url for the Settings page (catalogue `2026-12-03-v4`).
5. Waiting on you: B1, G, L1, F1, the P6g tool names, a shared-Kafka listener decision, and a pushed branch to run CI.
