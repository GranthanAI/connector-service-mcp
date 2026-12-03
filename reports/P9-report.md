# P9: connector-service, report (write actions with user approval)

## Start here
- `reports/P8-report.md`: exit checks 1, 3 and 4 were done; 2 (Kafka listener, the owner's edit of `../docker-compose.yml`) and 5 (end to end, waiting for other repos) are known. I did not touch the shared compose file.
- Owner answers to the P8 decisions applied: `WEB_CONCURRENCY=1`; CI integration one file at a time.
- Design change applied: the approval card does **not** go through conversation-service. llm-service appends a ` ```connectoraction ` fence with only `{"action_id"}`; the frontend loads everything from `GET /connectors/v1/actions/{id}`. This service trusts only the id and the caller's identity, and never returns the arguments.

## What was built
| Step | What |
| --- | --- |
| P9a | Migration `0006_pending_actions` (the LLD table, plus `forced_args_applied`, `result_url`, a unique index so one message has at most one pending action, and `connector_delete_user_actions`: the runtime role has SELECT, INSERT, UPDATE and no DELETE). `SqlActions` repository; `uow.actions` works. |
| P9b | `render_summary` follows dotted paths with list indexes (`{pages.0.properties.title}`), `(not set)` for a missing path, values cut to 80 characters and escaped. New errors: `ACTION_NOT_FOUND` (404), `ACTION_ALREADY_PENDING` (409, the body carries the first `action_id`), `ACTION_STALE` (409), `OUTCOME_UNKNOWN`. One pending action per request message. |
| P9c | Catalogue `2026-12-04-v5`: write tools (GitHub `create_issue`, Notion `notion-create-pages`) with `when_to_use` limited to explicit requests; `forced_args` (Notion `allow_async: false`), merged into the frozen args so the user approves exactly what runs; `mcp_write_headers` for GitHub (`X-MCP-Readonly: false`, `X-MCP-Tools` = the one write tool), sent **only** for the approved call. The adapter records whether the `tools/call` request itself left (`call_sent`) and turns a timeout or lost connection after that into `OutcomeUnknown`. |
| P9d | `app/actions.py`: `CreatePendingAction`, `ApproveAction`, `DenyAction`, `GetAction`, `ExpireActions`, `WriteCounter`. `CallTool` now answers `confirmation_required` for a write (plan must allow writes: `WRITE_NOT_IN_PLAN` at planning and again at approval). Approval re-checks without a lock (user not deleted, connection active, plan, tool still a write tool, frozen args valid for the app's current schema: `ACTION_STALE`), then under `FOR UPDATE` takes one of the IST day's write slots (`conn:writes:{user}:{yyyymmdd}`, INCR with reservation, seeded from the database when the key is missing, database count when Valkey is down; `WRITE_LIMIT_REACHED` with `retry_after` to IST midnight), then runs the stored args **once** through the same rate limit, bulkhead, breaker, fresh token and deadline as reads. A 401 before sending refreshes once and retries; a write that was sent and not answered is `failed` / `OUTCOME_UNKNOWN`, never retried, and counts as a write; a plain failure gives its slot back. `result_url` is the first https link on one of the app's own hosts. Outbox `connector.action.decided`; audit row with risk `write`. Listings include write tools only for plans that allow writes. |
| P9e | `GET /connectors/v1/actions/{id}` (the card; never the arguments), `POST .../approve`, `POST .../deny` (idempotent, 24 h, not sealed). `tools/call` answers `CallToolOk` or `CallToolConfirm`. New `contracts/public-api.openapi.json` (the `/connectors/v1` routes the frontend reads); `internal-api.openapi.json` has `CallToolConfirm`. |
| P9f | `PurgeUser` deletes the user's actions; `purge_sweep` empties the sealed args and results of actions that ended over 30 days ago (the row, summary and status stay); `rekey` covers action blobs; job `expire_actions` runs every minute. |
| P9-docs | PHASES.md (Phase 9 text, other-repos rows 6-7), LLD 4.7, 4.8, 8.1 and HLD flow 7 and error table updated to the fence design and the new codes. |

## Commits (not pushed; no trailer)
`P9a, P9b (domain)`; `P9c`; `P9d, P9e, P9f` (use cases, routes, purge, retention, rekey, tests); `P9e` (test fix); `P9-docs`. Separate from Phase 9: `fix: dev frontend URL is 127.0.0.1:3000` and the OAuth setup check report.

## Contracts touched
- New `contracts/public-api.openapi.json`; `internal-api.openapi.json` gains `CallToolConfirm` (the `tools/call` 200 is now one of two shapes). `events.schema.json` unchanged (`connector.action.decided` already existed).
- Public `GET /apps` unchanged; new action card shape `ActionOut`: `id, status, app_id, app_name, icon, tool, summary, created_at, expires_at, decided_at, error_code, result_url, result_excerpt` (a contract test asserts no field can carry arguments).
- Migration `0006`; catalogue `2026-12-04-v5`; new codes `ACTION_NOT_FOUND`, `ACTION_ALREADY_PENDING`, `ACTION_STALE`, `OUTCOME_UNKNOWN`.

## Tests (one file at a time; fake MCP server and throwaway names; no real app calls)
| File | Result |
| --- | --- |
| integration/test_write_actions | 16 passed |
| integration/test_actions_routes | 7 passed |
| unit/app/test_actions | 14 passed |
| unit/domain/test_actions | 32 passed (4 new: dotted paths) |
| integration/test_repos | 22 passed (3 new for actions) |
| integration/test_purge | 6 passed (1 new) |
| integration/test_jobs_housekeeping | 8 passed (2 new: 30-day retention, rekey of action blobs) |
| contract/test_contract_files | 5 passed; contract/test_gateway_shapes 6 + test_internal_api_contract 3 |
| integration/test_migrations | 8 passed (up, down, up with 0006) |
| regression: test_tools_call 18, test_tools_list 17, test_errors 87, test_boot_smoke 1 | all passed |

Full sweep, every unit, contract and integration file one at a time: 61 files, all passed. One flake: `test_tools_list`'s p95 latency test failed once while I ran other tests in parallel; it passed on the re-run. `make lint` clean (ruff, mypy strict, 5 import contracts). No `conn_test_*` databases, keys or topics left (checked earlier in the phase; the sweep uses throwaway names).

What the tests prove (from the Phase 9 list): a write call returns `confirmation_required` and makes **no** request to the app; approve runs it once with the stored args (a second approve is `ACTION_NOT_PENDING`, still one call); deny runs nothing; after 10 minutes approve is `ACTION_EXPIRED` and the job expires the rest; another user's action is a 404; Free is `WRITE_NOT_IN_PLAN` (also at approval after a downgrade); the 21st approval of the IST day on Pro (clock at 23:59 IST) is `WRITE_LIMIT_REACHED` with a retry-after of about a minute; a failing write is `failed` with a code and gives its slot back; a timeout after sending is `OUTCOME_UNKNOWN` with exactly one call at the fake and the write counted; a 401 before sending makes one refresh and one call; the write headers appear only on the approved call (the fake sees `X-MCP-Readonly: true` for listing, planning and reads); `result_url` skips a link off the app's hosts; two approvals at once run once; an approve replay with the same Idempotency-Key returns the same answer without a second call; the arguments never appear in any response.

## Exit checks
1. Every Phase 9 test file passes; `make lint` clean; `make db-migrate` reached `0006_pending_actions` on `connector_db`; contracts committed: **done**.
2. No `conn_test_*` leftovers: **done**.
3. Owner live check: **waiting for owner** (needs billing with Prompt B1 and a Pro test user, the real write tool names, and a throwaway GitHub repo). Exactly what to run, with the dev gateway secret and a Pro user id:
   a. `curl -X POST http://127.0.0.1:8011/internal/v1/tools/call -H "Authorization: Bearer <llm token>" -H "Content-Type: application/json" -d '{"user_id":"<uuid>","tool":"github__create_issue","args":{"owner":"<you>","repo":"<throwaway>","title":"connector test"},"request_message_id":"live-1"}'` -> `confirmation_required` with a readable summary; no issue exists yet.
   b. `curl -X POST http://127.0.0.1:8011/connectors/v1/actions/<action_id>/approve -H "X-Gateway-Secret: <dev secret>" -H "X-User-Id: <uuid>" -H "Idempotency-Key: live-approve-1"` -> `done` with a `result_url`; exactly one issue exists.
   c. Repeat (a) with a new `request_message_id`, then `.../deny` -> nothing created. Repeat (a) again and wait 10 minutes -> `GET .../actions/<id>` shows `expired`.
   d. The same for Notion `notion__notion-create-pages` into a test page: `done` with a notion.so / notion.com link.
   The tool names and summary-template paths in `config/catalog.yaml` are **placeholders** until the owner confirms the real schemas with `tests/live/test_list_tools_live.py` (P6g). The headers follow the catalogue by themselves (`{tool}`, `{tools}`).
4. This report: **done**.

## Decisions needed
1. **A process that dies after approval leaves the action `approved` with no outcome.** The approval is committed before the call runs; if the API process is killed in between, nothing moves it on. I did not build a recovery. Suggested: let `expire_actions` mark an `approved` action older than a few minutes `failed` with `OUTCOME_UNKNOWN` (it counts as a write). Say yes and I add it.
2. The plan's write allowance is read from billing's limits (5-minute user tool-list cache): a Free to Pro change shows or hides write tools after the cache expires, not instantly. Acceptable?
3. A write slot is taken at **approval** (not at planning), as the PHASES text says; planning only refuses when the day is already used up.
4. The result excerpt on the card is the first 300 characters of the app's reply. If a reply could contain private text you do not want on the card, shorten or drop it.

## Not done
- The owner live check (above) and the real write tool names (P6g).
- Recovery of an `approved` action whose process died (decision 1).
- Prompts B1, G, L1, L2, F1, F2 are other repos' work and were not run. L2 and F2 extend L1 and F1.
- Not pushed.

## Summary
1. A write tool call now stores a pending action (arguments sealed, shown exactly as approved) and runs only after the user presses Allow.
2. Approval re-checks everything, takes one of the day's slots, runs once with the write headers, and never retries a write whose answer was lost (`OUTCOME_UNKNOWN`).
3. `GET /actions/{id}` gives the card its data and never the arguments; `contracts/` now includes the public routes.
4. Purge, 30-day retention and rekey cover actions; every test file and the full sweep pass.
5. Waiting on you: the live check with real tool names and a Pro test user, and the three decisions above (especially the stuck `approved` case).
