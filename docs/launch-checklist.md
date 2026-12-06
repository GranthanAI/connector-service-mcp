# Launch checklist

Each item has an owner and the repo it belongs to. `[x]` means it is true now, with the evidence; `[ ]` is still to do.
"owner" is the person (you, the platform owner) or the agent run that does it; "repo" is where the change or setting lives.
This session could not read GitHub Actions (`gh` is not installed), so CI status is an open item.

## 1. Sign-in and URLs (OAuth across services)

- [ ] **GitHub production OAuth app** "GranthanAI Connector" with the production callback
  `https://<api-domain>/api/v1/connectors/oauth/callback`. A GitHub OAuth app has ONE callback, so this is a third app,
  separate from the dev and tunnel apps. `CONNECTOR_GITHUB_CLIENT_ID` and `CONNECTOR_GITHUB_CLIENT_SECRET` go in the secret store.
  owner: you · repo: github.com + platform secrets
- [ ] **Notion production registration**, once, after the production URLs are final:
  `uv run python -m scripts.oauth_client register --app notion` (a registered client keeps the redirect URIs it was
  registered with; adding one later means a new client). `uv run python -m scripts.oauth_env prod <domain> [--api-domain <d>]`
  prints the exact values. A separate registration from dev. owner: you · repo: connector-service-mcp (run against the prod database)
- [ ] **Google production client**: its own client id in the frontend `VITE_GOOGLE_CLIENT_ID` and auth-service
  `GOOGLE_CLIENT_IDS`, with Authorized JavaScript origins = `https://<app-domain>` only. owner: you · repo: granthan-frontend, auth-service
- [ ] **Google client JSON kept out of every repo** (it holds a secret that nothing here uses). It was found in the shared
  `Granthan/docs/` folder (outside every repo, `reports/oauth-setup-check.md` B3a): move it to a secrets location.
  owner: you · repo: none (the shared docs folder)
- [x] **`FRONTEND_URL`, `PUBLIC_BASE_URL`, `OAUTH_CALLBACK_URL` and every `OAUTH_EXTRA_REDIRECT_URIS` entry are https, agree and
  point at no dev host**: the `ENV=prod` guard refuses startup otherwise (https only; no localhost, 127.0.0.1, ngrok or `*.local`;
  the callback is on the same host as `PUBLIC_BASE_URL` with the path exactly `/api/v1/connectors/oauth/callback`).
  Evidence: `tests/unit/test_settings.py` (P10-fix3 cases). owner: agent · repo: connector-service-mcp
- [ ] **The ngrok tunnel is stopped and never used for production**; no development secret or `localhost` URL in any
  production setting (the guard above refuses the URLs; secrets are the next section). owner: you · repo: none

## 2. Secrets and configuration

- [x] **`ENV=prod` refuses every development default** (database URL and password, encryption keys, gateway secret, service
  tokens, billing token, missing GitHub credentials, short secrets). Evidence: `tests/unit/test_settings.py`
  (`test_every_dev_default_is_refused_in_production` and the per-setting cases). owner: agent · repo: connector-service-mcp
- [ ] **Production `.env` walked** against `.env.example` with real values (the guard prints every problem at once).
  owner: you · repo: platform secrets
- [ ] **Encryption keys generated and backed up together with the database credentials.** Losing a key makes every secret
  sealed with it unreadable (connections then need reconnecting). Rotation procedure: `docs/runbook.md`
  "Rotate the encryption keys". owner: you · repo: platform secrets
- [ ] **Postgres**: database `connector_db` and the two roles from `deploy/sql/roles.sql` with REAL passwords
  (`connector_migrator` for `connector-migrate` only, `connector_app` DML-only for the API and worker); `make db-migrate`
  (migration `0007`) run by `connector-migrate`. owner: you · repo: granthan-platform
- [ ] **Kafka topics created** (`scripts/topics.txt`, `make topics`) and the **shared Kafka gives containers a listener**
  they can reach (the shared dev broker only advertises `127.0.0.1:9092`; add an internal listener, then set
  `KAFKA_BOOTSTRAP_SERVERS` for containers). Without it the containerised worker stays unready (`consumer:connector-user not_assigned`).
  owner: you · repo: ../docker-compose.yml / granthan-platform
- [ ] **Service tokens**: llm-service `CONNECTOR_SERVICE_TOKEN` equals the `llm:` entry of connector-service
  `INTERNAL_SERVICE_TOKENS`; billing's `SERVICE_TOKEN_KEYS` lists connector-service's `CONN_BILLING_TOKEN`
  (billing-service Prompt B1). owner: you · repo: llm-service, billing-service
- [ ] **`BILLING_GRPC_TLS` decision.** Default: plain text on a private network, as the other services do. When billing is on
  another host set `BILLING_GRPC_TLS=true` (and `BILLING_GRPC_CA_FILE` if billing's certificate is not from a system root); the
  guard refuses an unreadable CA file. Evidence for the option: `tests/unit/test_billing_tls.py`. owner: you · repo: connector-service-mcp config

## 3. Other repos (prompts)

- [ ] **billing `plans.yaml` has `connectors` and `connector_writes_per_day` live in production** (Free 1/0, Pro 5/20, Max 10/100,
  organisation plans as their individual equivalents), then `make catalog-sync`. Prompt B1. owner: you · repo: billing-service
- [ ] **Gateway routes** `/api/v1/connectors/*` to `connector-api` and the **public** `GET /api/v1/connectors/oauth/callback`
  (`/internal` stays blocked). Prompt G. The shapes the gateway relies on are pinned by `tests/contract/test_gateway_shapes.py`.
  owner: you · repo: api-gateway
- [ ] **llm-service `ENABLE_CONNECTORS=true`** with the connector client (Prompt L1) and, for write actions, the approval fence (Prompt L2).
  owner: you · repo: llm-service
- [ ] **Frontend**: Settings → Connectors page (Prompt F1) and the approval card (Prompt F2) live. owner: you · repo: granthan-frontend
- [ ] **Privacy policy mentions connected apps**: what is stored (encrypted access and refresh tokens, the account label, audit
  metadata of each tool call: tool, status, timing; never message or page content), that deleting the account purges it all
  (`user.deleted`), that disconnecting removes the tokens (and revokes the grant at GitHub; for Notion the user also removes
  GranthanAI in Notion's own settings). owner: you · repo: granthan-frontend (legal text)

## 4. Deployment and operations

- [ ] **`connector-migrate`, `connector-api` and `connector-worker` deployed** from `deploy/compose.snippet.yml` with the three
  health checks (`connector-api` `/readyz`, `connector-worker` `/readyz` on 8012, `connector-migrate` completing first).
  Evidence in this repo: `tests/integration/test_boot_smoke.py`, `tests/integration/test_worker_health.py`. owner: you · repo: granthan-platform
- [ ] **Alerts routed**: load `deploy/prometheus/connector-alerts.yml`, route the severities, and add blackbox probes labelled
  `connector-api-readyz` and `connector-worker-readyz` (`docs/alerts.md`). `make alerts-check` needs promtool (not installed here).
  owner: you · repo: granthan-platform
- [ ] **The DLQ is empty**: `uv run python -m scripts.dlq list` shows nothing before launch. owner: you · repo: connector-service-mcp
- [x] **Runbook finished** (`docs/runbook.md`: keys, DLQ, Notion client, outage, mass `needs_reauth`, deleted-but-connected, stuck
  actions, OUTCOME_UNKNOWN support answer, GitHub secret, switching modes, capacity, write actions). owner: agent · repo: connector-service-mcp
- [x] **The container runs as user 10001, read-only root**, `/tmp` tmpfs (`deploy/compose.snippet.yml`, `Dockerfile`). owner: agent · repo: connector-service-mcp
- [ ] **CI green on a pushed branch**, including the arm64 image build and the integration job. This session could not read
  GitHub Actions (`gh` is not installed): open the Actions tab. owner: you · repo: connector-service-mcp

## 5. Live checks (only you can run them; all need billing from Prompt B1 first)

- [ ] **P4 GitHub**: connect, list, disconnect with the real GitHub OAuth app (`scripts/dev_connect.py`, steps in `reports/P4-report.md`).
- [ ] **P6g real tool names, read AND write**: `tests/live/test_list_tools_live.py` prints what GitHub and Notion offer; fix the
  placeholder names and the `summary_template` paths in `connectors/*/connector.yaml` and `tools.md` (the catalogue version follows by itself).
- [ ] **P5 Notion**: connect, refresh, reconnect, disconnect (`reports/P5-report.md`).
- [ ] **P9 approve, deny, expire**: the curl steps in `reports/P9-report.md` (GitHub issue in a throwaway repo, Notion page,
  `allow_async` false).
- [ ] **P7 real auth-service deletion**: delete a throwaway account through auth-service and see its connections purged
  (`reports/P7-report.md`).

All live checks: owner: you · repo: connector-service-mcp (run against the real services).
