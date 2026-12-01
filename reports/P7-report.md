# P7: connector-service, report (account deletion, background jobs, dead-letter queue)

## Start-here steps
- `reports/P6-report.md` exit checks 1-5 were all done.
- **P7-pre** (done): PHASES.md Phase 6 wording is now "the 11th call in a burst, then 30 per minute". `tests/contract/test_internal_api_contract.py` was rewritten for llm-service's real `ToolSchema` (commit `42b5c5b`: nine fields; required `name`, `description`, `parameters`; we always send `when_to_use`, `when_not_to_use`, `user_description`, `user_selectable`; we may omit `version` and `examples`; our only extra fields are `app_id` and `risk`). `isError` -> 422 `TOOL_ERROR`, never a breaker failure: already so, test kept.

## What was built
| Step | What |
| --- | --- |
| P7a | `adapters/kafka/consumer.py` (`KafkaEventConsumer`, copied from billing and adapted): decode, handler, commit; backoff 1, 5, 30, 120, 600 s (constructor argument for tests), interruptible on shutdown (the message is left uncommitted); after 5 attempts a JSON `DlqMessage` (original topic, partition, offset, key, `payload_b64`, error type, error text <= 300 chars, failed_at, attempts) goes to `connector.dlq` and the offset moves on; undecodable messages are parked at once. `dlq.py` builds and replays messages. Pydantic errors are reduced to field names and kinds so payload values never reach the DLQ. `UserDeleted` accepts auth-service's exact shape (`Z` timestamp, no `correlation_id`, no `producer`). Setting `KAFKA_USER_CONSUMER_GROUP=connector-user`. |
| P7b | `app/purge.py: PurgeUser`, `adapters/kafka/user_consumer.py`. Tombstone first, then one `Disconnect` per live connection (actor `system`, reason `purge`, event kind `purged`, label/ref/scopes stripped, revoke job for apps that revoke), then labels stripped from other connections and `connection_events`, the user's `idempotency_keys` deleted, `tool_calls.user_id` set to NULL in batches of 1,000, and in the **last** unit of work `purged_at` + the `processed_events` row, so a redelivery repeats only what is left. A marked hook for `pending_actions` (Phase 9). |
| P7c | Jobs in `jobs/handlers/housekeeping.py`: `partitions` (02:10 IST), `purge_sweep` (02:30), `rekey` (03:00; `app/rekey.py`, `scripts/rekey.py`), `idempotency_gc` (hourly, 10 min for connect/reconnect, 24 h otherwise), `table_counts` (weekly, logs counts, no DDL). New `Maintenance` and `DeletedUserRepo` ports with SQL adapters and fakes. |
| P7d | `connector_connections{app,status}` gauge refreshed every 5 minutes by the worker (`jobs/gauge.py`, one GROUP BY; vanished groups go to 0). |
| P7e | `docs/runbook.md` (key rotation, DLQ replay/drop, Notion client re-registration, app outage, mass `needs_reauth`, "deleted but still connected"); `scripts/dlq.py list|replay|drop`, `scripts/rekey.py`. |
| P7f | Migration `0005_deleted_users` (the Phase 9 migration is now `0006_pending_actions`; LLD 8.1 and PHASES P9a updated). `DeletedUsers` gate with a Valkey cache (`conn:deleted:{user}`, 1 h / 60 s, table fallback). `USER_DELETED` (403, `AccountDeleted`) at connect start, reconnect, the callback (redirect `?error=USER_DELETED`), `tools/call`; `tools/list` returns `[]`; `GET /apps` and `GET /connections` show nothing connected. LLD 4.8, 5.3 and the HLD error table updated. |

## Commits (not pushed; no trailer)
`P7-pre`; `P7a`; `P7b-P7d, P7f` (code); `P7b` (purge tests); `P7f` (tombstone tests); `P7a, P7c` (consumer and housekeeping tests); `P7e` (runbook, scripts, unit tests, docs); then the gRPC fix, sweep and this report.

## Contracts touched
- `contracts/events.schema.json`: new `connector.dlq` (strict, no envelope) and `user.deleted` gains optional `correlation_id`/`producer`. `contracts/internal-api.openapi.json` unchanged. New error code `USER_DELETED` (public and internal routes; HLD table updated).
- New consumer group `connector-user`; the worker now consumes the real `user.deleted` topic.

## Tests (one file at a time on the shared services; throwaway DB, Valkey namespace and Kafka topics)
| File | Result |
| --- | --- |
| integration/test_purge | 5 passed |
| integration/test_tombstone | 4 passed |
| integration/test_consumer_dlq | 5 passed |
| integration/test_jobs_housekeeping | 6 passed |
| unit/app/test_purge | 9 passed |
| contract/test_internal_api_contract | 3 passed |
| contract/test_contract_files | 3 passed |
| regression: test_connect_github 21, test_connect_notion 13, test_tools_list 17, test_tools_call 18, test_disconnect_revoke 7, test_outbox_relay 5, test_jobs_runner 10 | all passed |

Full sweep: all 55 test files, one at a time, no failures (test_errors 79, test_migrations 8, test_repos 20, ...). `make lint` (ruff, mypy strict, 5 import contracts) clean. `make db-migrate` reached `0005_deleted_users` on `connector_db`. No `conn_test_*` databases, Valkey keys or Kafka topics are left.

## Live check on the dev stack (`make dev` + `make worker`, billing not running)
`scripts/dev_seed.py` created a Notion-style connection (no revoke call) plus 3 audit rows for a fresh random user; `scripts/publish_user_deleted.py` published auth-service's exact message to the **real** `user.deleted` topic. Within seconds: connection `revoked`, no credentials, label and reference NULL, one `purged` event, outbox `connector.disconnected` (reason `purge`) published, the 3 audit rows kept with `user_id` NULL, `deleted_users` row with `purged_at`, `processed_events` row. Publishing the **same event id** again changed nothing. `GET /apps` shows `notion` and `github` as `not_connected`, `GET /connections` is empty. I did not run auth-service, so no throwaway account was deleted through its real API (owner step below). The worker also ran its housekeeping jobs once on start (partitions created 1, purge_sweep 0 candidates, rekey 0, gc 0, table counts).

## Problems found and fixed
1. **`GET /apps` returned 500 under `uvicorn` (pre-existing, found by the live check).** The billing gRPC channel was created when the app was imported, before uvicorn's event loop existed, and a `grpc.aio` channel is tied to its loop. It is now created on first use. No test could see it (they use fakes or an in-loop client). The P4/P5 live checks would have hit this.
2. **P6h warm-up was not wired in production** (`build_container` never passed `warm_up`); it was only active in the test container. Fixed.
3. `purge_sweep` with the event id `sweep:<date>` would have swept only the first user of a day (the inbox row is per event id). The id is now `sweep:<date>:<user_id>`.
4. A structlog keyword clash (`event=`) in the purge log line, found by the first test run.

## Decisions needed
1. **First worker start reads `user.deleted` from the beginning** (new group, `auto_offset_reset=earliest`), so every historically deleted user gets a tombstone and a purge (a no-op if we hold nothing). I think that is what you want; say if the group should start at the end instead.
2. `purge_sweep` event id is `sweep:<date>:<user_id>`, not `sweep:<date>` as the prompt wrote (reason in problem 3).
3. `dev_seed` seeds a **Notion**-style connection by default (GitHub's catalogue entry revokes at GitHub, so a purge would send a dummy token to api.github.com; refused unless `--allow-revoke-call`).
4. `scripts/dlq.py` keeps its own place in the topic (group `connector-dlq-tool`): replay and drop move it past the offset, so messages are handled oldest first.
5. The `consumer_lag` gauge is declared but nothing fills it; the worker has no HTTP port, so no `/readyz`. Both are noted in the runbook; say if you want them in Phase 8.

## Not done
- The owner live check with a **real auth-service account deletion** (auth-service was not running).
- Prompts B1 and G, the P4/P5/P6g live checks: still the owner's.
- `pending_actions` deletion in the purge (marked hook; the table arrives in Phase 9).
- Not pushed.

## Owner steps
1. Start auth-service, `make dev`, `make worker`; connect a test app (or `uv run python -m scripts.dev_seed --user <uuid>` for a test user), delete that account through auth-service's API, and within one worker cycle check `deleted_users`, the connection `revoked`, no credentials.
2. Re-run the P4/P5 live checks now that `GET /apps` works under uvicorn.

## Summary
1. Deleting a user now purges everything we hold, safely re-runnable after a crash, and a tombstone refuses a deleted user's still-valid token everywhere.
2. Consumers retry 5 times, then park messages in `connector.dlq` with the original payload; `scripts/dlq.py` replays or drops them.
3. Housekeeping jobs (partitions, sweep, rekey, GC, counts) and the connections gauge run in the worker.
4. Live check on the dev stack passed, and it exposed a real `uvicorn` bug (gRPC channel loop) plus an unwired warm-up, both fixed.
5. Waiting on you: first-start offset decision, a real auth-service deletion, B1/G and the earlier live checks.
