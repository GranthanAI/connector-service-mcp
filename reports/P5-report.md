# P5: connector-service, report (gap fixes, then Notion sign-in, refresh and reconnect)

## Step 0
- `reports/P4-report.md`: exit checks 1, 2 and 4 are DONE (3 is the owner's live GitHub check, not a blocker). All 10 P4 decisions accepted.
- `uv run python -m scripts.check_billing`: **billing-service is not running** (no listener on 127.0.0.1:50061), so the call ended `DEADLINE_EXCEEDED`. Prompt B1 is therefore still unverified. Not a blocker.
- Prompt G (api-gateway) is for that repo and was not run here; connector-service's callback default and docs now assume its routes (`/api/v1/connectors/...`).

## Gap fixes
| Fix | What changed |
| --- | --- |
| P5fix1 | `idempotent_route(ttl_seconds, seal_response)` replaces the fixed route class (`IdempotentRoute` is the 24 h plain default). Connect and reconnect use **600 s and sealed** responses: the stored body is `{"sealed", "key_id"}` (AES-GCM, AAD = user, route and key via `aad_idempotency`), so the raw OAuth state never sits in Postgres in plain text and a replay never hands back an expired state. `IdempotencyRepo.begin` takes the TTL; `release(force=True)` removes a finished row. A tampered or foreign sealed row -> `500 INTERNAL` and the key is released. |
| P5fix2 | `OAUTH_CALLBACK_URL` defaults to `{PUBLIC_BASE_URL}/api/v1/connectors/oauth/callback`. `.env.example`, PHASES.md contract 2 and Phase 4/9 mentions, and docs/lld.md 7.2 and 16 updated. |
| P5fix3 | Notion `revoke_kind: none` (schema allows it; catalogue version `2026-12-01-v2`); disconnecting such an app deletes the tokens and queues **no** revoke job; `GET /apps` and `GET /connections` carry `revoke_at_app` so the UI can say "also remove GranthanAI in Notion -> Settings -> Connections". |

## Phase 5
- **P5a** migration `0004_oauth_client_grants` (renumbered pending_actions to 0005 in LLD and PHASES): `oauth_clients` keyed `(app_id, client_id)` with `redirect_uris`, `issuer`, `is_current` (one per app), `broken_at`; `source` may be `manual`. `connections.oauth_client_id` and `first_authorized_at`. New `OAUTH_EXTRA_REDIRECT_URIS`; `scripts/oauth_client.py list|register`. A client is **never re-registered automatically**; if the current client lacks `OAUTH_CALLBACK_URL`, connect is `APP_MISCONFIGURED` and a log line names the command to run.
- **P5b** discovery in the order header `resource_metadata` -> RFC 9728 path-inserted -> host root; then the authorization-server document; every URL (also those the server returns) is host-checked before any request; cached 1 h in Valkey.
- **P5c** `ClientResolver`: dynamic registration once under the `dcr` lock with every redirect URI; fallback to `NOTION_CLIENT_ID/SECRET` as a `manual` client; neither -> `APP_MISCONFIGURED`. Notion is `enabled: true` without any configured client.
- **P5d** `TokenClient`: refresh, `resource`, `prompt=consent` (catalogue `authorize_extra_params`), scope only if `scopes_supported` lists some, workspace label from the token response; `invalid_grant` -> `RefreshRejected`, `invalid_client` -> `ClientRejected` (broken client, metric `connector_oauth_client_broken_total`, critical log), temporary errors retryable.
- **P5e** `TokenService.get_fresh_token` with the lock, double check, rotation committed inside the lock (one retry, then `refresh_commit_failed` at critical level and `AppUnavailable`), refresh with the connection's own client, `needs_reauth` reasons `invalid_grant`, `expired` (older than 179 days), `client_gone`.
- **P5f** `StartReconnect` + `POST /connections/{id}/reconnect` (sealed, 600 s); `CompleteConnect` reconnect branch updates the same row; `proactive_refresh` every 5 minutes (soon-expiring used connections and 21-day-idle ones, cap 200, oldest first).
- **P5g** fake server extended: all three metadata routes, AS metadata, `/register`, `/authorize`, `/token` with rotating refresh tokens (current + previous valid, an older one revokes the grant), switches for every error.

## Commits (not pushed; no trailer)
`P5fix1-3`; `P5a`; `P5b-P5g` (adapters, services, jobs, fake server); then test commits and this report.

## Contracts touched
- New public route `POST /connectors/v1/connections/{id}/reconnect`; `GET /apps` apps and `GET /connections` rows gain `revoke_at_app`. Public models are not in `contracts/`; the contract test still passes.
- Catalogue: new optional `send_resource`, `authorize_extra_params`; `revoke_kind` may be `none`; version `2026-12-01-v2`.
- `TokenSet.identity` (account fields from a token response; not stored with the tokens).

## Tests (one file at a time on the shared services; fake servers, no notion.com or github.com)
The full sweep (every test file, one at a time) is in the next section. New files: `test_idempotency_sealed` 6, `test_connect_notion` 13, `test_refresh_race` 6, `test_needs_reauth` 10, `test_proactive_refresh` 5, `test_oauth_clients` 6, unit `test_token_service` 16, unit `test_connect` 22 (3 new reconnect tests), `test_repos` 21 (new client and grant methods), live `test_notion_live.py` (skipped by default).

**A real bug the race test found:** the first version detected "someone else already refreshed" by comparing `credentials.updated_at`. With two refreshes in the same instant that is not enough (and the frozen clock made it visible), so 10 concurrent forced callers made 10 refresh calls. The marker is now the sealed access-token blob (a fresh nonce every time). With rotating refresh tokens a second refresh would have used an old token and could have revoked the grant.

## Sweep results (all test files, one at a time; no failures)
| File | Result |
| --- | --- |
| tests/contract/test_contract_files.py | 3 passed |
| tests/integration/test_auth_middleware.py | 10 passed |
| tests/integration/test_body_limit.py | 4 passed |
| tests/integration/test_connect_github.py | 21 passed |
| tests/integration/test_connect_notion.py | 13 passed |
| tests/integration/test_disconnect_revoke.py | 7 passed |
| tests/integration/test_errors.py | 75 passed |
| tests/integration/test_health.py | 9 passed |
| tests/integration/test_idempotency.py | 9 passed |
| tests/integration/test_idempotency_sealed.py | 6 passed |
| tests/integration/test_jobs_runner.py | 10 passed |
| tests/integration/test_migrations.py | 8 passed |
| tests/integration/test_needs_reauth.py | 10 passed |
| tests/integration/test_oauth_clients.py | 6 passed |
| tests/integration/test_outbound_http.py | 13 passed |
| tests/integration/test_outbox_relay.py | 5 passed |
| tests/integration/test_partitions.py | 4 passed |
| tests/integration/test_plan_gate.py | 12 passed |
| tests/integration/test_proactive_refresh.py | 5 passed |
| tests/integration/test_read_routes.py | 11 passed |
| tests/integration/test_refresh_race.py | 6 passed |
| tests/integration/test_repos.py | 20 passed |
| tests/integration/test_valkey_primitives.py | 13 passed |
| tests/property/test_domain_properties.py | 5 passed |
| tests/unit/app/test_connect.py | 22 passed |
| tests/unit/app/test_connections.py | 7 passed |
| tests/unit/app/test_fakes_parity.py | 10 passed |
| tests/unit/app/test_plan_gate_unit.py | 5 passed |
| tests/unit/app/test_token_service.py | 16 passed |
| tests/unit/domain/test_actions.py | 28 passed |
| tests/unit/domain/test_connection.py | 22 passed |
| tests/unit/domain/test_errors.py | 5 passed |
| tests/unit/domain/test_limits_policy.py | 10 passed |
| tests/unit/domain/test_oauth.py | 35 passed |
| tests/unit/domain/test_results.py | 10 passed |
| tests/unit/domain/test_schemas.py | 12 passed |
| tests/unit/domain/test_tokens.py | 6 passed |
| tests/unit/domain/test_tool_names.py | 10 passed |
| tests/unit/test_calendar.py | 2 passed |
| tests/unit/test_catalog_loader.py | 12 passed |
| tests/unit/test_cipher.py | 6 passed |
| tests/unit/test_ids.py | 5 passed |
| tests/unit/test_keys_single_place.py | 1 passed |
| tests/unit/test_redaction.py | 7 passed |
| tests/unit/test_settings.py | 34 passed |

Total: 550 tests in 45 files, all passed.

## Exit check
1. DONE (sweep above); `make lint` clean (ruff, mypy --strict on 114 files, 5 import contracts); `make db-migrate` reaches `0004_oauth_client_grants` on `connector_db`.
2. DONE: after the sweep `pg_database LIKE 'conn_test_%'` is empty, no `conn_test_*` keys on Valkey db 15, and 0 `conn_test_*` Kafka topics.
3. **Waiting for owner (Notion live check).** Steps:
   a. billing answers (Prompt B1 done, `uv run python -m scripts.check_billing` prints `connectors=...`) and the test user is Pro (billing admin override), or disconnect GitHub first (Free = 1 connector).
   b. In `.env`: `OAUTH_CALLBACK_URL=http://127.0.0.1:8011/connectors/v1/oauth/callback` and `OAUTH_EXTRA_REDIRECT_URIS=http://127.0.0.1:8080/api/v1/connectors/oauth/callback`. Then, once: `uv run python -m scripts.oauth_client register --app notion` (prints the client id; both dev callbacks are registered). Start `make dev` and `make worker`. Then `uv run python -m scripts.dev_connect --user <uuid> --app notion`, open the URL and approve in Notion.
   c. `uv run python -m scripts.dev_connect --user <uuid> --list` shows notion `active` with the workspace name; `docker exec graphgpt-postgres psql -U postgres -d connector_db -Atc "SELECT oauth_client_id, first_authorized_at FROM connections WHERE app_id='notion'"`.
   d. `uv run python -m scripts.dev_connect --user <uuid> --refresh <id>` twice: `credentials.updated_at` changes both times (the second proves the rotated refresh token was stored and works).
   e. Disconnect: `--disconnect <id>`; no revoke job is queued (`SELECT count(*) FROM jobs WHERE dedupe_key = 'revoke:<id>'` is 0). Then remove GranthanAI in Notion -> Settings -> Connections.
   f. Record the answers to HLD open questions 1 (does Notion accept our registration with these redirect URIs) and 2 (do tokens expire at about 8 h and refresh tokens rotate) and update docs/lld.md 6.4 (it currently states the documented behaviour, marked "confirm with the live check").
   `tests/live/test_notion_live.py` runs c to e interactively.
4. This report.

## Decisions needed
1. `revoke_at_app` is true when WE revoke at the app on disconnect (GitHub), false when the user has to remove the app by hand (Notion). Rename if the frontend prefers the opposite.
2. Discovery's first request is `GET mcp_url`; a server that answers a GET with something other than 401 simply falls through to the well-known URLs.
3. `NeedsReauth` is raised to callers for every final refresh failure; the reason (`invalid_grant`, `expired`, `client_gone`) is in `connection_events` and the `connector.needs_reauth` event, not in the error.
4. An app's own `invalid_client` marks the client broken for every grant under it; the next sign-in is refused (`APP_MISCONFIGURED`) until the owner runs `scripts/oauth_client.py register` on purpose.
5. Existing GitHub connections made before this migration have `oauth_client_id` NULL, meaning "the current static client".
6. Reconnect does not re-check the plan limit (the connection already exists).
7. The proactive refresh job has `max_attempts: 1` (it runs again in 5 minutes anyway).
8. `sleep`-free tests: the refresh-race test wraps the unit of work to force commit failures; the production code has no test hooks.

## Not done
- Live Notion check (owner). `send_resource: false` fallback is built (catalogue flag) but untested against real Notion.
- `GET /apps` still hard-codes nothing about gateway paths; the api-gateway route (Prompt G) and billing token (Prompt B1) are other repos' work.
- Warm-up `list_tools` after connect (Phase 6), `user.deleted` (Phase 7).
