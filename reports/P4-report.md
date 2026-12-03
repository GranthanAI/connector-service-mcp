# P4: connector-service, report (GitHub sign-in end to end)

## Step 0
- `reports/P3-report.md` exit check is DONE (the billing token item is an other-repos item).
- **Billing check** (`uv run python -m scripts.check_billing`, a one-off read-only `GetEntitlements`): today **nothing listens on 127.0.0.1:50061** (billing-service is not running), so the call ended `DEADLINE_EXCEEDED` and our client reported "billing refused or did not answer". Prompt B1 (connector limits and our token) therefore could not be verified. It is a prompt for the billing-service repo and was not run here.
- `.env` has no `GITHUB_CLIENT_ID`/`GITHUB_CLIENT_SECRET` yet, so the GitHub app is reported `enabled: false` on the host. The live check waits for the owner (below).

## Commits (not pushed; no trailer)
`P4a-P4h` (outbound HTTP, static client, token client, discovery, account label, StartConnect/CompleteConnect, connect and callback routes, real revoke job, `limits_known`), then `P4: connect, disconnect/revoke, outbound HTTP, unit tests; fake OAuth server; dev_connect and live check scripts`, then this report.

## Contracts touched
- New public routes: `POST /connectors/v1/apps/{app_id}/connect` (idempotent; body `{return_to?}`; returns `{authorize_url}`) and `GET /connectors/v1/oauth/callback` (public, always 302).
- `GET /apps` gains `limits_known` (false when billing was unreachable and nothing was cached; `connections_allowed` is then null). Public models are not in `contracts/`, so the contract files are unchanged (the contract test passes).
- Catalogue: new optional `api_base_url` (GitHub: `https://api.github.com`) in the schema, loader, domain and `config/catalog.yaml`.
- New setting `OAUTH_CALLBACK_URL` (empty = `{PUBLIC_BASE_URL}/connectors/oauth/callback`; production requires https) and `OUTBOUND_TIMEOUT_S`; both in `.env.example`.

## Tests (one file at a time, on the shared services; fake OAuth server, no github.com)
| File | Result |
| --- | --- |
| tests/integration/test_connect_github.py | 21 passed |
| tests/integration/test_disconnect_revoke.py | 7 passed |
| tests/integration/test_outbound_http.py | 13 passed |
| tests/unit/app/test_connect.py | 19 passed |
| tests/live/test_github_live.py | skipped by default (marker `live`) |
| Regression: test_read_routes 10, test_auth_middleware 10, test_errors 71, test_idempotency 9, test_plan_gate 12, test_jobs_runner 10, test_body_limit 4, test_health 9, test_repos 19, test_connections 7, test_plan_gate_unit 5, test_catalog_loader 12, test_settings 34, test_fakes_parity 10, test_contract_files 3, test_redaction 7 | all passed |

What the connect tests cover: full happy path (authorize URL parameters, PKCE verifier and `redirect_uri` in the token exchange, encrypted credentials, label `octocat`, event, outbox row, generation bump); reused, unknown, missing and expired state; `access_denied`; a 200-with-`error` token answer, 400, 500 and 429 from the app; a tampered PKCE challenge; the plan limit at start and at completion (tokens queued for revocation); `ALREADY_CONNECTED`; two callbacks racing (one connection, the loser's token revoked at the app); `return_to` handling; the 11th start in an hour (`RATE_LIMITED` with `Retry-After`); no client configured; an authorize URL outside `allowed_hosts` (`APP_MISCONFIGURED`, fake server saw 0 requests); redirect `Location` never holds the code, state or a token; captured logs hold no token, code, verifier or client secret.

## Exit check
1. DONE: every Phase 4 test file passes.
2. DONE: `make lint` clean (ruff, mypy --strict on 110 files, 5 import contracts).
3. **Waiting for owner** (no GitHub OAuth app credentials in `.env`, and billing is not running). To run it:
   a. Register the OAuth app "GranthanAI Connector (dev)" (callback `http://127.0.0.1:8011/connectors/v1/oauth/callback`). In `.env` set `GITHUB_CLIENT_ID=...`, `GITHUB_CLIENT_SECRET=...`, `OAUTH_CALLBACK_URL=http://127.0.0.1:8011/connectors/v1/oauth/callback`. Run Prompt B1 in billing-service, `make catalog-sync` there, start billing, and confirm `uv run python -m scripts.check_billing` prints `connectors=1`. Start `make dev` and `make worker` here.
   b. `uv run python -m scripts.dev_connect --user <uuid>` prints the authorize URL; open it and approve on GitHub.
   c. The browser lands on `http://127.0.0.1:3000/settings/connectors?connected=github` (a frontend 404 page is fine; the query string is what matters).
   d. `uv run python -m scripts.dev_connect --user <uuid> --list` shows github `active` with your GitHub login. Then, without printing the value: `docker exec graphgpt-postgres psql -U postgres -d connector_db -Atc "SELECT length(access_token), key_id FROM credentials"`.
   e. `uv run python -m scripts.dev_connect --user <uuid> --disconnect <id>`; within a minute the worker revokes. GitHub -> Settings -> Applications -> Authorized OAuth Apps should no longer list "GranthanAI Connector (dev)". (`tests/live/test_github_live.py` does b to e interactively: `uv run python -m pytest tests/live/test_github_live.py -m live -s`.)
4. DONE: no `conn_test_*` databases, no such Redis keys on db 15, no such Kafka topics.
5. Smoke on the host with the current `.env`: `GET /apps` -> both apps `enabled: false`, `limits_known: false`, `connections_allowed: null`; the callback with a bad state -> 302 to `.../settings/connectors?error=OAUTH_STATE_INVALID` with `Cache-Control: no-store` and `Referrer-Policy: no-referrer`.

## Decisions needed
1. **Reconnect** (a state that carries a connection id) is refused with `APP_NOT_SUPPORTED`; Phase 5 builds it.
2. **A GitHub account label failure** (e.g. `/user` is down) does not fail the connect: the connection is stored with no label.
3. **Dead jobs lose their payload**: the runner clears a job's sealed payload when its last attempt fails (so tokens never linger), and the revoke handler logs `revoke_gave_up` with only `app_id` and `connection_id`. A 404 or 422 from the app counts as revoked.
4. **Revoke for a lost race or full plan**: the tokens CompleteConnect must not keep go into a revoke job whose `connection_id` is null (job key `revoke:<fresh id>`).
5. **Notion is `enabled: false`** until Phase 5 (a discovery app counts as configured only with manual `NOTION_CLIENT_ID/SECRET`; its connect path still needs Phase 5 discovery).
6. **Loopback http** is allowed only through `OutboundHttp(allow_loopback_http=True)` (a constructor argument used by tests; not a setting and not reachable from production wiring).
7. **Dev callback**: with the gateway route not built yet, `OAUTH_CALLBACK_URL` points straight at this service; when other-repos row 2 exists, change the GitHub app and `.env` to `http://127.0.0.1:8080/connectors/oauth/callback`.
8. `grpc_code` stays visible in logs (added in Phase 3); `httpx`/`httpcore` loggers are set to WARNING because their INFO lines carry full URLs including query strings.
9. The 401-from-`/user` and other label errors are logged by status/type only.
10. The connect route returns the redirect on **any** unexpected exception as `?error=INTERNAL` (logged), so a user never sees a raw 500 mid-sign-in.

## Not done
- Live check with real GitHub (owner, above). Notion (Phase 5). Token refresh and RFC 7009 revoke (Phase 5). Warm-up `list_tools` after connect (marked TODO(P6h)).
- Other repos untouched. Prompt B1 (billing: `connectors` and `connector_writes_per_day` keys, our token in `SERVICE_TOKEN_KEYS`) still has to be run in billing-service; gateway route and public callback (row 2) still pending.

## Summary
1. Outbound HTTP with an allow-list, a static OAuth client, GitHub code exchange, account label and grant revoke are built.
2. StartConnect and CompleteConnect work end to end (PKCE, single-use state, limit checks, race handling), with the `connect` and `callback` routes and `limits_known` on `/apps`.
3. The revoke job now really revokes at the app, with 6 attempts and payload deletion; `dev_connect.py` and a live test are ready.
4. 60 new Phase 4 tests plus all regression files pass; lint clean; nothing left in the shared services.
5. Live GitHub check waits for the owner (OAuth app credentials, billing prompt B1); nothing pushed after `8ff2573`; stopped after Phase 4.
