# P6: connector-service, report (MCP read tools and the internal API for llm-service)

## Start-here steps
- P5 sweep results committed ("P5: sweep results"); all 8 P5 decisions accepted.
- `user_description` added to ToolSpec and the catalogue schema; the "[cut: N more characters]" note follows `truncate_text`; warm-up `list_tools` after connect and reconnect (P6h).

## What was built
| Step | What |
| --- | --- |
| P6a | `PerCallSessionFactory` (one MCP session per call, httpx2 client with headers, host re-check on every request, response hook recording the first failed status and Retry-After), `RemoteMcpAdapter` (list: max 5 pages, 4 s; call: total timeout), `mapping.py` (`map_tool`, `map_result`, `translate`). |
| P6b | `CircuitBreaker` (5 failures, 30 s, one half-open probe, gauge), `Bulkhead` (`RATE_LIMITED` when full), `ResilienceGuard`. Only `AppUnavailable` and `CallTimeout` count as failures. |
| P6c | `ListUserTools` and `CallTool`: catalogue-only tools named `{app}__{tool}`, our descriptions replace the server's, write tools hidden until Phase 9, singleflight per user, generation cache, 4 s per-app fetch, 12 s total, one forced refresh and retry on 401 then `needs_reauth` (`second_401`), 3 concurrent calls per user. Catalogue `2026-12-01-v3`: `user_description`, `mcp_headers` (`{tools}` expands to the read tools), description overrides. |
| P6d | `AuditBatchWriter`: queue 10,000, flush each second or 100 rows, one multi-row INSERT into `tool_calls`, `last_used_at` per connection, best-effort `connector.tool.called`. Metadata only, never arguments or content. |
| P6e | `POST /internal/v1/tools/list` (llm token, per-user rate bucket), `POST /internal/v1/tools/call` (llm), `GET /internal/v1/users/{id}/summary` (admin). |
| P6f | `tests/fakes/fake_mcp_server.py`: a real Streamable-HTTP MCP server (SDK server side) with token check, failure queue, delays, header recording. |
| P6g | **Waiting for owner**: real GitHub tool names. The catalogue keeps placeholders; `X-MCP-Tools` follows the catalogue by itself. |
| P6h | Fire-and-forget warm-up list after connect and reconnect. |

## Commits (not pushed; no trailer)
`P5: sweep results`; `P6a-P6f ...`; `P6: tool list, call, breaker and audit writer tests ...`; then the commit with the contract, remaining tests and this report.

## Contracts touched
- `contracts/internal-api.openapi.json` regenerated: now `/internal/ping`, `/internal/v1/tools/list`, `/internal/v1/tools/call`, `/internal/v1/users/{user_id}/summary`. `scripts/gen_contracts.py` includes the new routers.
- `ToolOut` fields: name, description, parameters, when_to_use, when_not_to_use, risk, app_id, user_selectable, plus the optional `user_description`.
- Catalogue schema: `user_description`, `mcp_headers`; version `2026-12-01-v3`.
- **Assumption to confirm:** the llm-service ToolSchema field list in `tests/contract/test_internal_api_contract.py` is my reading of commit `42b5c5b`, not a copy of that repo. Please check it.

## Tests (one file at a time, shared dev services, throwaway names, fakes only)
| File | Result |
| --- | --- |
| integration/test_tools_list | 17 passed |
| integration/test_tools_call | 18 passed |
| integration/test_breaker | 8 passed |
| integration/test_audit_writer | 6 passed |
| integration/test_no_secrets_in_logs | 1 passed |
| contract/test_internal_api_contract | 3 passed |
| contract/test_contract_files | 3 passed |
| unit/test_mcp_mapping | 6 passed |
| live/test_list_tools_live | not run (needs the owner) |

Full sweep: every unit, contract and integration file one at a time. All pass (test_proactive_refresh 5, test_connect_notion 13, test_refresh_race 6, test_needs_reauth 10 re-run after the fix below; the rest as in P5: test_errors 77, test_connect_github 21, test_repos 20, ...).

**Problems the tests found, fixed:**
1. `AuditBatchWriter.stop()` could lose a half-full batch: the loop waited for the full flush interval and was cancelled after 5 s. It now waits in 0.1 s slices and writes the batch on stop.
2. Test helper `make_container` ignored injected `clients` and `token_endpoint` fakes (tests silently used real ones). Fixed.
3. The P6h warm-up caused an extra refresh inside `test_proactive_refresh`; `make_container(warm_up=False)` for the OAuth-only Notion env.

## Timing check
Warm `tools/list` (cache hit, two connected apps, 200 calls through the real stack): p50 ~ 8 ms, **p95 13.7 ms** (< 30 ms). Includes rate limiter, Valkey generation read and plan check.

## SDK findings (mcp 2.3.0, uses `httpx2`)
- Use `Client(streamable_http_client(url, http_client=...), mode="legacy")`; the default `auto` probes `server/discover` first.
- 401/403/429/5xx do not arrive with their status: they are `MCPError(-32603, "Server returned an error response")` inside nested `ExceptionGroup`s. A response hook is needed; the adapter maps by the recorded status.
- Redirects are followed only within the same origin and method; we re-check every URL against the allowed hosts.
- A server-side exception in a tool becomes an `isError` result, not a JSON-RPC error, so the JSON-RPC path is covered by unit tests of `translate`, not the fake server.
- `httpx`, `httpx2`, `httpcore2` and `mcp` INFO/DEBUG lines carry URLs; they are kept at WARNING.

## Exit checks
1. All P6 tests pass: yes (counts above). 2. `make lint` (ruff, mypy strict, 5 import contracts): clean. 3. `contracts/` regenerated and committed: yes. 4. p95 < 30 ms: yes (13.7 ms). 5. No leftover `conn_test_*` DBs, Valkey keys or Kafka topics: checked, none. 6. Owner live-check steps: below.

## Decisions needed
1. PHASES.md says "31st call" is rate limited, the LLD says burst 10. With burst 10 the tests assert 10 calls then 429. Keep the LLD?
2. Confirm the llm-service ToolSchema fields (contract test fixture).
3. A tool-call failure the app reports (`isError`) is HTTP 422 `TOOL_ERROR`; OK for llm-service?

## Not done
- P6g real GitHub tool names (waiting for owner).
- Prompts B1 (billing-service) and G (api-gateway) belong to other repos and were not run.
- Phase 4 and 5 live checks are still the owner's.

## Owner live checks (waiting for owner)
1. `make dev`, connect GitHub and Notion with `uv run python -m scripts.dev_connect` (note the user id).
2. `LIVE_USER_ID=<uuid> uv run python -m pytest tests/live/test_list_tools_live.py -m live -s -q` prints the real tool names of each app next to the catalogue.
3. Replace the placeholder GitHub names in `config/catalog.yaml`, bump the catalogue version, re-run step 2; check GitHub still receives `X-MCP-Toolsets`, `X-MCP-Tools`, `X-MCP-Readonly`.
4. Call one read tool per app through `POST /internal/v1/tools/call` with the llm token and confirm an audit row appears in `tool_calls`.

## Summary
1. MCP read tools work end to end against a fake MCP server: list, call, 401 retry, timeouts, breaker, bulkhead, audit.
2. Internal routes for llm-service are live and in `contracts/`.
3. Warm `tools/list` p95 is 13.7 ms.
4. Two real bugs found and fixed (audit stop, test container ignoring fakes).
5. Waiting on the owner: real GitHub tool names, live checks, confirmation of the llm-service field list.
