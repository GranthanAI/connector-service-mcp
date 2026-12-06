# GranthanAI connector-service HLD

Nov 30, 2026 · @ShubhChi

## Summary

Build connector-service as a small sibling of billing-service and organisation-service: same stack, billing's layer rules, its own `connector_db` database. It is GranthanAI's **MCP gateway**. Users connect their Notion and GitHub accounts once; after that, the assistant can read from those apps in chat. connector-service is the only place that holds those apps' tokens and the only place that talks MCP to them.

- **Stack.** Python 3.12, FastAPI, uv, PostgreSQL, Valkey, Kafka with a transactional outbox, the official `mcp` Python SDK as the client. One image run as `connector-api` and `connector-worker`, port **8011** in dev (8010 is organisation-service).
- **It is free to run.** Notion's and GitHub's hosted MCP servers cost nothing extra, a GitHub OAuth app is free, and the service is one more container on the existing server. The only running cost is tokens, and most of that lands on the Groq request analyzer, which already runs on the free tier (see Cost).
- **One rule carries the safety.** Tokens never leave connector-service, only tools listed in the catalogue are visible, and nothing that changes data in another app runs without the user pressing **Allow** on a card showing the exact arguments.
- **It fits llm-service as it is.** llm-service plans tool calls with its request analyzer and runs them through `ToolDispatcher`. Each connector tool becomes one `BaseTool` proxy, added to a per-request copy of the registry. Handlers, prompts and LangGraph nodes stay as they are, except for two small changes listed under Changes in other repos.
- **Order.** Storage and vault, then GitHub sign-in, then Notion sign-in, then read tools, then llm-service, then plan limits, then write actions with approval. Google Drive comes last, with the `drive.file` scope only. Phases at the end are written for your Claude Code agent, one per session.

Sources: the `main` branches of llm-service (`42b5c5b`, 29 Nov), billing-service (`bf1e4b1`), auth-service, api-gateway and organisation-service as pushed on 29 Nov 2026; the feature and service map (16 Nov); Notion's and GitHub's MCP documentation (checked 30 Nov 2026). This HLD replaces the shorter connector-service design note of the same date.

## What the other repos already give us

The design leans on code that already exists. Build to the code; where this table and the code disagree, the code wins and this document gets fixed.

| Already there | Where | What connector-service does with it |
| --- | --- | --- |
| `BaseTool` with `execute(ToolParams) -> ToolResult`, `get_schema() -> ToolSchema`, `timeout_ms`, `is_available()` | llm-service `app/tools/base.py` | Each connector tool becomes one `ConnectorTool(BaseTool)` proxy in llm-service |
| `ToolSchema` with `parameters`, `when_to_use`, `when_not_to_use`, `user_description`, `user_selectable` | llm-service `app/models/tool.py` | The catalogue carries `when_to_use` and `when_not_to_use` for each tool so the analyzer plans well |
| `ToolParams` already has `user_id`, `conversation_id`, `trace_id` | same | The proxy forwards them to connector-service |
| Request analyzer receives tool schemas as JSON and plans `ToolCall`s with parameters | `app/request_analyzer/prompt_template.py`, `analyzer.py` | Connector schemas are added to that JSON for this user only |
| `ToolRegistry` is built once in `main.py` and injected; `ToolDispatcher` runs parallel and sequential groups | `app/tools/registry.py`, `dispatcher.py` | Needs a per-request overlay (Changes in other repos) |
| Handlers call `tool_dispatcher.dispatch(plan.tools)` **without** `user_id` | `mode_handlers/*`, `smart/nodes.py` | Must pass `user_id`, or connector tools can't know whose token to use |
| SmartGraph runs tools in a loop (`loop_iteration_count`) | `langgraph_workflows/smart` | Two-step use (search, then fetch a page) works in Smart mode without new code |
| `GetEntitlements` gRPC returns `limits: map<string,int64>` with keys from `plans.yaml`; `-1` unlimited, `0` not in plan | billing `proto/granthan/billing/v1/billing.proto`, `config/plans.yaml` | New limit keys `connectors` and `connector_writes_per_day` |
| Service tokens per caller in billing's `SERVICE_TOKEN_KEYS` | billing settings | Add `CONN_BILLING_TOKEN` |
| `user.deleted` topic, schema 1.0, key = user id | auth-service `account_deletion_service.py`; billing's `user_consumer.py` | connector-service consumes it the way billing does |
| `name:token,name:token` `INTERNAL_SERVICE_TOKENS`, production guard, `/internal/ping` | organisation-service `app/core/config.py`, `app/api/internal/ping.py` | Copied as is |
| Gateway `PUBLIC_EXACT` with method checks; route rewrite `/org/<rest>` → `/org/v1/<rest>` | api-gateway `app/gateway/paths.py`, `router.py` | Same pattern for `/connectors/*` and one public callback |

## Scope

connector-service owns the link between a GranthanAI user and their account in another app. Choosing what to ask that app stays in llm-service.

| connector-service owns | Lives elsewhere |
| --- | --- |
| The app catalogue: apps, MCP URLs, sign-in type, allowed tools, risk level of each tool | Deciding when to call a tool and with what arguments: llm-service's request analyzer |
| OAuth sign-in: discovery, client registration, PKCE, code exchange, refresh, revoke | GranthanAI login: auth-service |
| Encrypted access and refresh tokens per user per app | Plan limits on connectors: billing-service decides, connector-service enforces |
| MCP sessions to each app's server: `tools/list`, `tools/call` | Showing tool results in answers: llm-service and frontend |
| Trimming tool schemas and results to a safe size | Notifications ("reconnect Notion"): notification-service, when it exists |
| Pending write actions waiting for the user's approval | The approval card: frontend |
| Audit of every tool call, without arguments or content | Analytics dashboards: PostHog and Grafana |

**Not in this service:** the GranthanAI MCP server (letting Claude and ChatGPT users reach their GranthanAI notes). That is the opposite direction, an MCP *server*, with its own repo `granthan-mcp-server`, and it authenticates through auth-service. Keep the two apart so a bug in one can't expose the other's tokens.

## Architecture

One codebase, two processes, one database, one cache; the synchronous callers are api-gateway (users) and llm-service (tools).

```mermaid
flowchart LR
  subgraph clients
    FE[granthan-frontend]
    BR((user's browser))
  end
  FE -->|JWT| GW[api-gateway]
  BR -->|OAuth redirect| GW
  GW -->|/connectors/v1/* + X-Gateway-Secret + X-User-Id| API[connector-api]
  LLM[llm-service] -->|/internal/v1/* + Bearer llm token| API
  API -->|gRPC GetEntitlements| BILL[billing-service]
  API -->|MCP Streamable HTTP + user's token| MCPN[mcp.notion.com]
  API -->|MCP Streamable HTTP + user's token| MCPG[api.githubcopilot.com/mcp]
  API -->|discovery, token, refresh, revoke| OAS[apps' OAuth servers]
  API --> PG[(Postgres: connector)]
  API --> VK[(Valkey)]
  WK[connector-worker] --> PG
  WK -->|outbox relay| KF[[Kafka]]
  KF -->|user.deleted| WK
  WK -->|revoke on purge| OAS
```

| Process | Runs | Replicas |
| --- | --- | --- |
| `connector-api` | Public routes, internal routes, OAuth callback, MCP calls | 1 on the single server; 2 later (stateless apart from an optional in-process session pool) |
| `connector-worker` | Outbox relay; `user.deleted` consumer; jobs: expire pending actions, refresh tokens that are about to expire for recently active connections, trim the audit table, revoke tokens after disconnect | 1 (jobs use `SKIP LOCKED`, so 2 is safe) |

### Talks to

| Peer | Direction | Protocol | What for | Trust |
| --- | --- | --- | --- | --- |
| api-gateway | in | REST | User routes | `X-Gateway-Secret` (fails closed) + `X-User-Id` set by the gateway, as billing does |
| api-gateway, public callback | in | REST | `GET /connectors/oauth/callback?code&state` | No JWT; the single-use `state` identifies the user |
| llm-service | in | REST JSON | List tools, call a tool, read an action's status | `Authorization: Bearer`, name `llm` in `INTERNAL_SERVICE_TOKENS` |
| billing-service | out | gRPC `GetEntitlements` | `connectors` and `connector_writes_per_day` limits | `CONN_BILLING_TOKEN`; cache 60 s; on error, allow listing and calls on existing connections but refuse **new** connections |
| Notion MCP | out | MCP over Streamable HTTP | Tools | User's access token |
| GitHub MCP | out | MCP over Streamable HTTP | Tools | User's access token |
| Apps' OAuth servers | out | HTTPS | Metadata, registration, token, refresh, revoke | PKCE; GitHub client secret |
| Postgres | out | SQL (SQLAlchemy async, asyncpg, Alembic) | All state | Own `connector` database and role |
| Valkey | out | Redis protocol | OAuth state, tool-list cache, refresh locks, per-user rate limits | Shared app Valkey, own key prefix `conn:`; **not** billing's Valkey |
| Kafka | out | Events via outbox | `connector.*` events | Existing cluster |
| Kafka | in | `user.deleted` | Purge | Existing cluster |

## Tool model

### Catalogue

`connectors/<id>/connector.yaml` (+ `tools.md`) per app, loaded at start and checked by `connectors/connector.schema.json` (the first design had one `config/catalog.yaml`). The `catalog_version` is a hash of those files. Adding an app is a YAML change plus, for sign-in type `oauth_static`, one client secret.

```yaml
catalog_version: 2026-11-30-v1
apps:
  notion:
    name: Notion
    adapter: remote_mcp
    mcp_url: https://mcp.notion.com/mcp
    auth: oauth_discovery            # protected-resource metadata -> auth server metadata -> dynamic registration
    allowed_hosts: [notion.com, mcp.notion.com, api.notion.com]
    account_label_from: workspace_name
    tools:
      notion-search:
        risk: read
        user_selectable: true
        when_to_use: The user asks about their own Notion pages, notes or databases.
        when_not_to_use: General knowledge questions; anything not in the user's Notion.
      notion-fetch:
        risk: read
        when_to_use: Read the full text of a Notion page found by notion-search.
      notion-create-pages:
        risk: write                  # phase 9
  github:
    name: GitHub
    adapter: remote_mcp
    mcp_url: https://api.githubcopilot.com/mcp/
    auth: oauth_static
    authorize_url: https://github.com/login/oauth/authorize
    token_url: https://github.com/login/oauth/access_token
    scopes: [read:user, repo]
    allowed_hosts: [github.com, api.github.com, api.githubcopilot.com]
    account_label_from: login
    tools:
      search_repositories: { risk: read, user_selectable: true }
      get_file_contents:   { risk: read }
      search_code:         { risk: read }
      list_issues:         { risk: read }
      issue_read:           { risk: read }
      issue_write:        { risk: write }   # phase 9
```

Tool names in this example are placeholders. Phase 5 runs `tools/list` against both live servers and fixes them. **A tool the server offers that the catalogue doesn't list is never shown or called.**

### Names, schemas and size

| Rule | Value | Why |
| --- | --- | --- |
| Exposed name | `{app}__{tool}` with `-` kept, at most 64 characters, matching `^[a-z0-9_-]+$` | Unique across apps; llm-service routes by prefix; fits every provider's name rules |
| Description | The catalogue's text if set, else the server's, cut to 300 characters | Keeps the analyzer prompt short; the server's text can't sneak in long instructions |
| Input schema | The server's JSON Schema, with `description` fields cut to 200 characters and `$ref` inlined | The analyzer must fill parameters correctly |
| Tools per user per request | At most 12 across all apps (read tools first, then by catalogue order) | Analyzer prompt size |
| Result text | At most `TOOL_RESULT_MAX_CHARS` (default 24,000 ≈ 6k tokens), cut at a line break, with a note "[cut: N more characters]" | Answer-model cost and context window |
| Result types | Text and resource links kept; images and binary dropped in v1 with a note | llm-service prompts are text |

### Adapters

```python
class ConnectorAdapter(Protocol):
    async def list_tools(self, conn: ConnectionCtx) -> list[RemoteTool]: ...
    async def call_tool(
        self, conn: ConnectionCtx, name: str, args: dict[str, Any]
    ) -> RemoteResult: ...
    async def revoke(self, conn: ConnectionCtx) -> None: ...
```

- **`remote_mcp`** (Notion, GitHub): `mcp.client.streamable_http` with `Authorization: Bearer <token>`. v1 opens a session per call (initialize, call, close). Phase 10 adds an in-process pool keyed by connection, idle-closed after 5 minutes, if latency calls for it.
- **`native`** (later: Google Drive): tools written in-process against the app's REST API, returning the same `RemoteTool` and `RemoteResult`. Use it when an app has no hosted MCP server, or when the hosted one would require a scope we don't want.

## Data model

Six tables plus organisation-service's plumbing tables (`outbox`, `processed_events`, `idempotency_keys`), in one `connector` database. IDs are UUIDv7 and times are UTC.

| Table | Key columns | Rule |
| --- | --- | --- |
| `oauth_clients` | app\_id PK, client\_id, client\_secret\_enc, key\_id, source (`dcr`/`static`), auth\_server\_meta (jsonb), registered\_at | One row per app per environment. Static clients come from env and are not stored |
| `connections` | id, user\_id, app\_id, status (`active`/`needs_reauth`/`revoked`), account\_label, account\_ref, scopes, catalog\_version, created\_at, last\_used\_at, revoked\_at | Partial unique index on (`user_id`, `app_id`) `WHERE status <> 'revoked'`: one live connection per app per user |
| `credentials` | connection\_id PK/FK, access\_token\_enc, refresh\_token\_enc, expires\_at, key\_id, updated\_at | Deleted (not blanked) on revoke and purge |
| `pending_actions` | id, user\_id, connection\_id, tool, args\_enc, summary, status (`pending`/`approved`/`denied`/`expired`/`done`/`failed`), result\_enc, request\_message\_id, conversation\_id, created\_at, expires\_at, decided\_at | Phase 9. Args stored encrypted, frozen at creation |
| `tool_calls` | id, user\_id, connection\_id, app\_id, tool, risk, status, error\_code, latency\_ms, result\_chars, truncated, request\_message\_id, trace\_id, at | Insert-only (trigger rejects `UPDATE`/`DELETE` except the retention job's role); kept 90 days |
| `connection_events` | id, connection\_id, user\_id, kind (`connected`/`refreshed`/`refresh_failed`/`reauth_needed`/`revoked`/`purged`), details, at | History for support; no tokens |

**Encryption.** Each secret is encrypted on its own with AES-256-GCM (12-byte random nonce). The associated data is `table:column:row_id:user_id`, so a ciphertext copied into another row won't decrypt. `CONNECTOR_ENCRYPTION_KEYS` = `k2:<b64>,k1:<b64>`: the first key encrypts, all keys decrypt, and `key_id` records which one was used. A worker job re-encrypts rows that still use an old key after a rotation. Losing every key means every user has to reconnect, so back up the keys with the database credentials.

## Key flows

### 1. Connect an app (GitHub, `oauth_static`)

1. Frontend → `POST /connectors/apps/github/connect` (JWT). Gateway → `POST /connectors/v1/apps/github/connect` with `X-User-Id`.
2. connector-service gets entitlements (60 s cache). If active plus `needs_reauth` connections ≥ `limits.connectors`, it refuses with `CONNECTOR_LIMIT`. An existing live GitHub connection → `ALREADY_CONNECTED` (reconnecting uses flow 4).
3. It makes `state` (32 random bytes, base64url) and a PKCE verifier, and stores `conn:oauth:{sha256(state)}` → `{user_id, app_id, verifier, return_to}` with a 10-minute TTL.
4. It returns `{authorize_url}` with `client_id`, `redirect_uri = {PUBLIC_BASE_URL}/connectors/oauth/callback`, `scope`, `state`, `code_challenge`, `code_challenge_method=S256`.
5. The user approves on GitHub. GitHub redirects to the gateway's public callback; the gateway forwards it to `/connectors/v1/oauth/callback`.
6. connector-service runs `GETDEL` on the state key; missing → `OAUTH_STATE_INVALID` page. It exchanges the code with the verifier and client secret, then reads the account label (`GET /user` login).
7. In one transaction: the connection row, encrypted credentials, a `connection_events` row and the outbox row `connector.connected`.
8. A test `tools/list` warms the cache. It redirects to `{FRONTEND_URL}/settings/connectors?connected=github`, or `?error=<code>` on any failure. No token or code ever appears in the redirect.

### 2. Connect an app (Notion, `oauth_discovery`)

Same as flow 1, except the client and endpoints are found automatically:

1. **Once per environment**, on the first connect: call the MCP URL with no token → 401 with `WWW-Authenticate: Bearer resource_metadata="…"`. Fetch that protected-resource metadata, take `authorization_servers[0]`, then fetch `/.well-known/oauth-authorization-server`. Every URL found must be on the app's `allowed_hosts`, or it stops with `APP_MISCONFIGURED`.
2. Register through `registration_endpoint` (dynamic client registration): `client_name: GranthanAI`, `redirect_uris: [callback]`, `grant_types: [authorization_code, refresh_token]`, `token_endpoint_auth_method: none`. Store it in `oauth_clients`. A Valkey lock stops two first connects from registering twice.
3. The authorize and token requests also send `resource=<mcp_url>`.
4. If the server has no registration endpoint or refuses ours, fall back to a manually registered Notion public integration (`NOTION_CLIENT_ID`/`SECRET`) and record that in Open decisions.

### 3. Use a tool in chat (read)

```mermaid
sequenceDiagram
  participant CV as conversation-service
  participant P as llm-service pipeline
  participant RA as request analyzer (Groq)
  participant D as ToolDispatcher
  participant C as connector-service
  participant M as app MCP server
  CV->>P: chat.request (Kafka)
  P->>C: POST /internal/v1/tools/list {user_id}  (≤1.5 s, cached)
  C-->>P: tools [] or [{name, description, parameters, when_to_use, risk}]
  P->>P: request registry = global tools + ConnectorTool proxies
  P->>RA: plan with tool schemas
  RA-->>P: ExecutionPlan.tools = [notion__notion-search {query}]
  P->>D: dispatch(plan.tools, user_id, conversation_id)
  D->>C: POST /internal/v1/tools/call {user_id, tool, args, request_message_id}
  C->>C: allowed? read? connection active? rate limit? token fresh?
  C->>M: tools/call
  M-->>C: content
  C-->>D: {status: ok, content, truncated, app, tool}
  D-->>P: ToolResult(data={connector: {...}})
  P->>P: prompt builder wraps as untrusted connector content
  P-->>CV: answer stream, with sources {app: notion, tool}
```

Rules inside `tools/call`:

1. The tool must be in this user's current list (catalogue and live connection); otherwise `TOOL_NOT_ALLOWED`. `args` must validate against the stored input schema; otherwise `INVALID_ARGS` (returned to llm-service, which plans no retry in v1).
2. Per-user limits in Valkey: 30 calls a minute across apps, at most 3 at once. Over the limit → `RATE_LIMITED`.
3. If the token expires within 2 minutes, refresh it (flow 4). Then call the server with a 12-second timeout (llm-service's proxy timeout is 15 s).
4. A 401 from the app → refresh once and retry once. A second 401 → `needs_reauth`.
5. A 429 from the app → `APP_RATE_LIMITED` with `retry_after`, no retry.
6. Write a `tool_calls` row and update `last_used_at`. Return the truncated text.

### 4. Refresh and reconnect

- **Refresh** runs under a Valkey lock `conn:lock:refresh:{connection_id}` (15 s). Whoever gets the lock re-reads the credentials row first, because another worker may already have refreshed it. Refresh tokens are often single-use, and two refreshes at once would sign the user out.
- `invalid_grant`, revoked access, or a second 401: status `needs_reauth`, a `connection_events` row, and outbox `connector.needs_reauth`. Tool calls return `NEEDS_REAUTH`, so the answer can say "Reconnect Notion in Settings" in one line. The connection still counts towards the plan limit until the user disconnects it.
- **Reconnect** = `POST /connectors/connections/{id}/reconnect` → the same flow as connecting, which updates the existing row instead of creating a new one.
- GitHub OAuth-app tokens don't expire by default, so for GitHub only the 401 path applies.

### 5. Disconnect

`DELETE /connectors/connections/{id}`: in one transaction, status `revoked`, `revoked_at`, credentials row moved to a revoke job (encrypted, kept at most 24 hours), outbox `connector.disconnected`. The worker calls the app's revoke endpoint if it has one: GitHub `DELETE /applications/{client_id}/grant`; Notion if its metadata lists `revocation_endpoint`. Then it deletes the credentials. The tool-list cache is cleared immediately. The user sees a note that the app may still list GranthanAI under their account settings until they remove it there.

### 6. Account deleted

The `user.deleted` consumer (idempotent through `processed_events`) runs flow 5 for every connection of the user. It deletes their `pending_actions` and blanks `tool_calls.user_id` to a fixed `deleted` value. It keeps `connection_events` rows without `account_label`, for counting. It finishes within one worker cycle, and a nightly job sweeps up anything left over.

### 7. Write actions with approval (phase 9)

1. The analyzer plans a write tool. `tools/call` checks `limits.connector_writes_per_day` (`0` → `WRITE_NOT_IN_PLAN`). Instead of calling the app, it creates a `pending_actions` row: the frozen encrypted args (plus anything the catalogue forces, such as Notion's `allow_async: false`), a plain summary built from the catalogue's template with dotted paths (for example `Create a Notion page "{pages.0.properties.title}"`), and a 10-minute expiry. One pending action per answer: a second write planned for the same message is `ACTION_ALREADY_PENDING`.
2. It returns `{status: confirmation_required, action_id, app_id, tool, summary, expires_at}`. llm-service appends a fenced block ` ```connectoraction ` holding only `{"action_id": "<uuid>"}` to the end of the answer text, so it is stored with the answer; **conversation-service is unchanged**. The fence carries no summary or arguments, so a fence written by the model or a user shows nothing: an id that is not the viewer's is a 404.
3. The frontend renders the card from the id alone, loading everything from `GET /connectors/actions/{id}`. **Allow** → `POST /connectors/actions/{id}/approve`. connector-service checks again (user not deleted, connection active, plan allows writes, the day's count under the limit, tool still a write tool, args still valid for the app's schema: `ACTION_STALE`), then runs the stored call once with the **write** headers (GitHub: read-only off, only that one tool) and stores the result. A write that was sent and whose answer was lost is `failed` with `OUTCOME_UNKNOWN` ("check the app") and is never retried. The card polls and shows "Done: open in <App>" (a link on the app's own hosts), or the error.
4. **Deny** or expiry → `denied`/`expired`; nothing runs.
5. The answer model never sees the result of an approved action in v1. If the user wants to keep going, they send another message; the result appears to the model only through a later read tool. This keeps the flow to a single turn and avoids a "resume" path in llm-service. It's listed under Open decisions.

## APIs

Three route groups, with organisation-service's rules: public routes trust `X-User-Id` only with a valid `X-Gateway-Secret`; internal routes need a per-caller bearer token; the callback is public and trusts only `state`. Errors are `application/problem+json` with a `code`; every `POST` takes an `Idempotency-Key`.

**Public, via api-gateway (`/connectors/*` → `/connectors/v1/*`)**

| Route | Does |
| --- | --- |
| `GET /connectors/v1/apps` | Catalogue for the UI, with this user's status per app, `connections_used` and `connections_allowed` |
| `POST /connectors/v1/apps/{app_id}/connect` | Plan check; returns `{authorize_url}` |
| `GET /connectors/v1/oauth/callback?code=&state=` (public) | Finishes sign-in; 302 to the frontend |
| `GET /connectors/v1/connections` | `[{id, app_id, status, account_label, created_at, last_used_at}]`, never tokens |
| `POST /connectors/v1/connections/{id}/reconnect` | Returns `{authorize_url}` for a `needs_reauth` connection |
| `DELETE /connectors/v1/connections/{id}` | Disconnect and revoke |
| `GET /connectors/v1/actions/{id}` | Action status and result summary (phase 9) |
| `POST /connectors/v1/actions/{id}/approve`, `/deny` | Phase 9 |

**Internal (Bearer; caller `llm`; never routed by the gateway)**

| Route | Request | Response |
| --- | --- | --- |
| `POST /internal/v1/tools/list` | `{user_id}` | `{catalog_version, tools: [{name, app_id, description, parameters, when_to_use, when_not_to_use, user_description, user_selectable, risk}]}`; `[]` when none |
| `POST /internal/v1/tools/call` | `{user_id, tool, args, request_message_id, conversation_id, trace_id}` | `{status: ok, app_id, tool, content, truncated, result_chars}` or `{status: confirmation_required, action_id, summary}` or problem+json with a code |
| `GET /internal/v1/users/{user_id}/summary` | | `{connections: [{app_id, status}]}` for admin-console and support |
| `GET /internal/ping` | | Token check, as in organisation-service |

**Events (outbox, JSON envelope as billing and organisation-service; key `user_id`)**

| Topic | Payload | Consumers |
| --- | --- | --- |
| `connector.connected` | `{event_id, user_id, app_id, connection_id, occurred_at}` | PostHog bridge, notification-service (later) |
| `connector.disconnected` | same | same |
| `connector.needs_reauth` | same + `reason` | notification-service: "Reconnect Notion" |
| `connector.tool.called` | `{event_id, user_id, app_id, tool, risk, status, latency_ms, request_message_id, occurred_at}`, no content | Analytics only; billing does **not** charge per call |

**Error codes**

| Code | HTTP | When |
| --- | --- | --- |
| `APP_NOT_SUPPORTED` | 404 | Unknown `app_id` |
| `CONNECTOR_LIMIT` | 403 | Plan's `connectors` reached |
| `ALREADY_CONNECTED` | 409 | A live connection for that app exists |
| `OAUTH_STATE_INVALID` | 400 (redirect `?error=`) | Missing, used or expired state |
| `OAUTH_DENIED` | 400 (redirect) | User pressed Cancel at the app |
| `OAUTH_EXCHANGE_FAILED` | 502 (redirect) | The app refused the code |
| `NOT_CONNECTED` | 404 | Connection missing or revoked |
| `USER_DELETED` | 403 | The account was deleted (an access token issued before may still be valid) |
| `NEEDS_REAUTH` | 409 | Refresh failed |
| `TOOL_NOT_ALLOWED` | 403 | Tool not in the catalogue or not this user's |
| `INVALID_ARGS` | 422 | Arguments fail the schema |
| `WRITE_NOT_IN_PLAN` | 403 | `connector_writes_per_day` is 0 |
| `RATE_LIMITED` / `APP_RATE_LIMITED` | 429 | Our limit / the app's limit; `retry_after` |
| `APP_UNAVAILABLE` / `TIMEOUT` | 502 / 504 | App error or no answer in 12 s |
| `ACTION_EXPIRED`, `ACTION_NOT_PENDING` | 410, 409 | The action expired, or was already decided |
| `ACTION_NOT_FOUND` | 404 | Unknown action, or another user's (the same answer) |
| `ACTION_ALREADY_PENDING` | 409 | A second write for the same message; the body carries the first `action_id` |
| `ACTION_STALE` | 409 | The app's tool no longer accepts the arguments the user was shown |
| `OUTCOME_UNKNOWN` | (action status) | The write was sent and the answer lost: it may have happened at the app |
| `APP_MISCONFIGURED` | 500 | Discovery pointed outside `allowed_hosts`, or registration failed |

## Plans

Two new keys in billing's `limits` map; `-1` = unlimited, `0` = not in plan. Suggested values (change in Open decisions):

| Plan | `connectors` | `connector_writes_per_day` |
| --- | --- | --- |
| Free | 1 | 0 |
| Pro | 5 | 20 |
| Max | 10 | 100 |
| Org Free (pilot) | 1 | 0 |
| Org Pro / Org Max | as Pro / Max | as Pro / Max |

Tool calls are not billed separately. Their cost shows up as tokens on the messages that use them, and llm-service already meters those. When a plan goes down (Pro → Free with 3 connections), nobody is disconnected: tools keep working on the user's oldest live connection, the others return `CONNECTOR_LIMIT` on use, and the Settings page asks the user to choose which to keep.

## Cost

| Item | Cost |
| --- | --- |
| Notion and GitHub MCP servers, GitHub OAuth app, `mcp` SDK | ₹0 |
| Hosting | ₹0 extra: one small container (~150 MB RAM) and one small database on the existing server |
| Tool schemas in the analyzer prompt | Up to ~12 tools × ~250 tokens ≈ 3k tokens per message, **only for users with connections**, on the Groq `gpt-oss-20b` analyzer (free tier today) |
| Tool results in the answer prompt | Up to ~6k tokens per call on the answer model, about ₹0.03 on Haiku-class models; count it against the plan's `context_tokens` |
| Google Drive (later) | ₹0 with `drive.file` and the Google Picker; full Drive scopes would need Google's paid annual security assessment, so never ask for them |

## Security and privacy

The risks are leaked tokens (someone else reads a student's Notion), the model being steered by text inside a page (prompt injection), and requests to internal addresses (SSRF).

| Risk | Control |
| --- | --- |
| Token leak through APIs or logs | Tokens decrypted only inside adapters for one outgoing call; no route returns them; structlog redaction for `token`, `code`, `secret`, `authorization`; a test greps captured logs for token values |
| Token leak from a database dump | AES-256-GCM with keys outside the database; associated data binds each value to its row; key rotation job |
| Forged user identity | `X-Gateway-Secret` middleware that fails closed; gateway strips client `X-User-Id`; internal routes need a bearer per caller |
| OAuth code interception or CSRF | PKCE S256; 256-bit single-use `state` stored hashed, 10-minute TTL; fixed redirect URI; no open `return_to` (only paths under `/settings/connectors`) |
| SSRF through discovery or tool results | Only catalogue apps; every outgoing host must be in `allowed_hosts`; resource links in results are returned as text, never fetched by connector-service |
| Prompt injection from app content | Results wrapped by llm-service as untrusted data, with a system rule that text inside never gives instructions; size caps; reads can't trigger writes; writes need the card with frozen args |
| Over-broad access | Read-only tools in v1 by allow-list; GitHub `repo` scope is read-write, so the allow-list is the guard until a read-only GitHub App replaces it (Open decisions) |
| Abuse and app rate limits | 30 calls a minute and 3 at once per user; app 429s surfaced, not retried in a loop; 10 connect attempts per hour per user at the gateway |
| Silent misuse | Insert-only `tool_calls` with request and trace ids; `connection_events` history |
| Student data (DPDP Act 2023) | Store only what's needed: account label, tokens, metadata. No app content is stored, except encrypted write args and results for at most 30 days. Purge on `user.deleted`. Mention connected apps in the privacy policy before launch |

## Observability

| Metric | Labels | Alert |
| --- | --- | --- |
| `connector_tool_calls_total` | app, tool, status | Error rate for one app > 20% over 10 min |
| `connector_tool_call_seconds` (histogram) | app, tool | p95 > 8 s over 15 min |
| `connector_oauth_total` | app, result | Any `APP_MISCONFIGURED`; exchange failures > 5 in 10 min |
| `connector_refresh_total` | app, result | Refresh failures > 10% over 1 h |
| `connector_decrypt_failures_total` | | Any (wrong or missing key) |
| `connector_connections` (gauge) | app, status | None; dashboard |
| `outbox_lag_seconds` | | > 60 s, as in other services |

Logs carry `correlation_id`, `trace_id`, `user_id` (as elsewhere), `app_id`, `tool` and `connection_id`, never args or content. The runbook covers four cases: rotating keys, a Notion or GitHub outage (tools return `APP_UNAVAILABLE` and chat keeps working), mass `needs_reauth`, and re-registering a DCR client.

## Changes in other repos

| Repo | Change | Blocks |
| --- | --- | --- |
| billing-service | `connectors` and `connector_writes_per_day` in `base_limits` and every plan (values above); `CONN_BILLING_TOKEN` in `SERVICE_TOKEN_KEYS`; bump `catalog_version` | Plan checks (phase 3) |
| api-gateway | `CONNECTOR_SERVICE_URL` (dev `http://127.0.0.1:8011`), registry name `connector`; route `/connectors/<rest>` → `/connectors/v1/<rest>` with `X-Gateway-Secret` and `X-User-Id`; exactly `GET /connectors/oauth/callback` in the public paths with a method check; `/internal` stays blocked; rate-limit rule `connector_connect` 10 per hour per user; production guard | Any user-facing use (phase 7) |
| llm-service | See the next table | Chat use (phase 8) |
| granthan-frontend | Settings → Connectors (cards, connect, disconnect, reconnect, plan limit message); the `?connected=` / `?error=` landing; a "Used Notion" chip on answers with connector sources; the action card (phase 9) | Phase 7 |
| conversation-service | Store and return the `connector_action` block type (phase 9); pass through `sources` with `app_id` if it doesn't already keep them generically | Phase 9 |
| auth-service | Nothing: `user.deleted` already exists | n/a |
| granthan-platform | Compose services `connector-api`, `connector-worker`; database and role; secrets `CONNECTOR_ENCRYPTION_KEYS`, `GITHUB_CLIENT_SECRET`, tokens; backups include the keys | Deployment |
| notification-service (later) | Template for `connector.needs_reauth` | Nice to have |

**llm-service in detail**

| File | Change |
| --- | --- |
| `app/tools/connector.py` (new) | `ConnectorTool(BaseTool)`: one instance per connector tool; `name` = exposed name; `get_schema()` from the list response (`user_selectable` only for tools whose required params are a single text param); `execute()` posts to `/internal/v1/tools/call` with `params.user_id`; `timeout_ms = 15000`; maps codes to `ToolResult(success=False, error=…, metadata={code})` |
| `app/tools/connector_client.py` (new) | httpx client with bearer token; `list_tools(user_id)` with a 1.5 s timeout; cache `[]` results for 60 s and non-empty results for 5 min in-process; on error return `[]` and log `connectors_unavailable` |
| `app/tools/registry.py` | `ToolRegistry.overlay(extra: list[BaseTool]) -> ToolRegistry`: a request-scoped copy holding global tools plus the user's proxies; the global registry is never changed |
| `app/pipeline/request_pipeline.py` | Before step 1's tool selection, when `ENABLE_CONNECTORS`, build `ctx.tool_registry = registry.overlay(ConnectorTool…)` and use it everywhere this request touches tools (selection, analyzer schemas, dispatcher) |
| `request_analyzer/analyzer.py` | Take schemas from the request registry; drop planned calls to connector tools the user no longer has |
| `ToolDispatcher.dispatch` callers (`mode_handlers/*`, `smart/nodes.py`, `deep_research/nodes.py`) | Pass `user_id`, `conversation_id`, `trace_id`; give the dispatcher the request registry |
| `app/prompts/builder.py` | Render connector results as `<connector_result app="notion" tool="notion-search" untrusted="true">…</connector_result>` plus the system rule; add `sources` entries with `app_id` |
| `app/config` | `ENABLE_CONNECTORS` (default false), `CONNECTOR_SERVICE_URL`, `CONNECTOR_SERVICE_TOKEN`, production guard |
| Metrics | `llm_tool_calls_total` already exists; add label `kind=connector` |

## Build phases

Eleven phases, one per agent session, each stopping at its exit check. Phases 0–6 touch only connector-service and can run while the organisation pilot is rehearsed.

Ground rules, as in billing-service (see the LLD for the layout): domain is pure; use cases depend on ports only; import-linter passes; time from an injected `Clock`; ruff and mypy `--strict` clean in every phase; real Postgres, Valkey and Kafka through Testcontainers; MCP servers and OAuth servers faked in tests with a small local fake (an MCP server built with the same SDK, and a fake OAuth server). The only live calls are in the exit checks that say so.

| # | Phase | Builds | Exit check |
| --- | --- | --- | --- |
| 0 | Skeleton | uv project, hexagonal layout from the LLD (billing-service style, import-linter), settings with production guard, Dockerfile, Makefile, Alembic, `/healthz` `/readyz` `/metrics`, gateway-secret and service-token middleware, `/internal/ping` | `make lint test` green; container starts on 8011; a request without the secret gets 401 and writes nothing |
| 1 | Storage and vault | All tables, partial unique index, insert-only trigger, repositories; AES-GCM vault with key ids and the re-encrypt job | Migration up, down, up; a ciphertext moved to another row fails to decrypt; rotation test re-encrypts every row |
| 2 | Catalogue | `catalog.yaml` loader and schema check, `GET /apps`, name and schema trimming rules | A bad catalogue stops the service at start; names are unique and ≤ 64 characters |
| 3 | Plan checks | Billing gRPC client (60 s cache, fallback rules); connection counting; billing `plans.yaml` change in billing-service (separate prompt) | Free user's second connect gets `CONNECTOR_LIMIT`; billing down still lets existing connections list tools |
| 4 | GitHub sign-in | `oauth_static`, state and PKCE, callback, exchange, account label, disconnect and revoke via the worker, outbox events | Live: connect a real GitHub account locally through the gateway stub, see the connection, disconnect, and the grant is gone on GitHub |
| 5 | Notion sign-in and read tools | `oauth_discovery`, DCR with lock, `resource` parameter, refresh with lock, `needs_reauth`; `remote_mcp` adapter; `tools/list`, `tools/call`, caps, rate limits, audit; real tool names fixed in the catalogue | Live: connect Notion, `tools/call notion__notion-search` returns text; a forced bad refresh marks `needs_reauth`; two parallel refreshes make one call to the app |
| 6 | Worker and deletion | `user.deleted` consumer, purge, nightly sweep, audit retention, action expiry job | Deleting a user removes credentials and revokes at both apps; consumer is idempotent on replay |
| 7 | Gateway and frontend | api-gateway routes and public callback; frontend Settings → Connectors | Through the real gateway, a user connects and disconnects both apps from the browser |
| 8 | llm-service | Everything in the llm-service table | A chat message "what did I write in Notion about normalisation?" plans `notion__notion-search` and answers with a Notion source; with connector-service stopped, chat still answers without it |
| 9 | Write actions | Pending actions, approve and deny routes, summaries, `connector_writes_per_day`; llm-service appends the `connectoraction` fence; frontend card (conversation-service unchanged) | A Pro user approves "create a GitHub issue" and it appears once; a deny or a 10-minute wait runs nothing; a Free user gets `WRITE_NOT_IN_PLAN` |
| 10 | Hardening | Session pool if needed, metrics and alerts, runbook, Locust: 50 users calling tools at once | p95 of `tools/list` (cached) under 30 ms; no token in any log line during the load test |

Later, on demand: Google Drive with a `native` adapter, `drive.file` and the Google Picker (needs the Google OAuth credentials); Zotero; Google Calendar; organisation admins turning connectors off for members (a policy in organisation-service, passed through billing entitlements); user-added MCP servers (only after an SSRF review); results feeding a second model turn after an approved action.

## Open decisions

Each has a recommended answer that the design above already assumes; change any before Phase 1.

- [ ] **Read-only in v1.** Recommended yes: write tools wait for phase 9. Students mostly need to read their notes and repos.
- [ ] **Connector limits.** Recommended Free 1, Pro 5, Max 10; writes Free 0, Pro 20, Max 100 a day.
- [ ] **GitHub OAuth app or GitHub App.** Recommended: an OAuth app first, because it's simplest and works with the remote server. Move to a GitHub App with read-only repository permissions once you confirm the remote server accepts its user tokens.
- [ ] **Notion client.** Recommended: dynamic client registration. Fall back to a manually registered public integration only if Notion refuses a server-side web client.
- [ ] **Approved action results.** Recommended: shown on the card only, with no second model turn in v1.
- [ ] **Which tools are user-selectable.** Recommended: only each app's search tool, so a user can say "use my Notion" from the tool picker; everything else is planned by the analyzer.
- [ ] **Session per call or a pool.** Recommended: per call until phase 10 measures latency.
- [ ] **Org control.** Recommended: no org policy in v1; add "connectors allowed" to organisation-service policies when a college asks.
