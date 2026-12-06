# connector-service: architecture on one page

connector-service holds other apps' OAuth tokens for GranthanAI users and runs their tools for llm-service. The detailed
design is `docs/lld.md`; this page is the map.

## Folder map

| Path | What is in it |
| --- | --- |
| `connectors/<id>/` | **One folder per app.** `connector.yaml` (sign-in, account label, revoke, MCP server, tools and their risk) and `tools.md` (the text the model and the user read). `connectors/connector.schema.json` validates every `connector.yaml`; `connectors/_template/` is the folder to copy. |
| `src/connector/connectors/` | The app registry in code: how a folder becomes an app. The loader (`loader.py`, `manifest.py`), the four strategy registries (`auth_kinds.py`, `account_sources.py`, `revoke_kinds.py`, `adapters.py`), put together in `registry.py`; `domain.py` has the catalogue types (`AppSpec`, `ToolSpec`, `Catalog`), `use_cases.py` has `ListApps`. |
| `src/connector/oauth/` | Connect, callback, refresh and revoke. `domain/` (PKCE, state, token sets), `use_cases/` (`connect.py`, `token_service.py`, `revoke_queue.py`), `adapters/` (discovery, registration, token client, client store, account label). |
| `src/connector/tools/` | Tool list and tool call. `domain/` (tool names, schema trim and check, result truncation, call policy), `use_cases.py` (`ListUserTools`, `CallTool`), `adapters/` (`mcp/` the MCP client, `resilience/` breaker, bulkhead and guard, `audit/` the tool-call audit writer, `native/`). |
| `src/connector/actions/` | Pending writes and their approval: `domain.py` (state machine, summary text), `use_cases.py` (create, approve, deny, expire, stuck). |
| `src/connector/connections/` | List, disconnect, purge, deleted users: `domain.py` (connection state machine), `use_cases/` (`connections.py`, `purge.py`, `deleted_users.py`, `convert.py`). |
| `src/connector/platform/` | Everything shared and everything that touches the outside. Infrastructure packages: `db/`, `valkey/`, `kafka/`, `crypto/` (with `rekey.py`), `http/`, `billing/` (the gRPC client). Configuration and wiring: `settings.py`, `wiring.py` (the one place that builds adapters and use cases), `observability.py`, `redaction.py`, `metrics.py`, `probes.py`, `clock.py`, `uuid7.py`. Shared kernel, pure and used by every feature: `errors.py`, `ids.py`, `calendar.py`, `limits.py`, `ports.py` (every port), `records.py` (the records that cross ports), `events.py`, `context.py`, `aad.py`, `plan_gate.py`. |
| `src/connector/api/` | FastAPI routes: `public/` (through the gateway, per user) and `internal/` (llm-service, bearer token), plus the HTTP plumbing (`app_factory.py`, `deps.py`, `errors.py`, `idempotency.py`, `health.py`, `middleware/`). |
| `src/connector/jobs/` | Worker: `scheduler.py`, `runner.py`, `handlers/` (revoke, proactive refresh, housekeeping), `gauge.py`, `worker_health.py`. |
| `src/connector/main_api.py`, `main_worker.py` | The two entrypoints (`uvicorn connector.main_api:app`, `python -m connector.main_worker`). |
| `src/connector/gen/` | Generated protobuf for the billing client; never edited. |
| `contracts/` | The generated public and internal API contracts and the event schemas. They do not change when an app is added. |
| `tests/` | `unit/`, `integration/` (throwaway Postgres, Valkey, Kafka names), `fakes/` (fake OAuth, MCP and billing servers), `live/` (the owner runs these). |

Inside a feature folder the same three layers repeat, each as a module or a package: `domain` (pure rules), `use_cases`
(what the feature does, through ports) and `adapters` (the code that talks to the outside for that feature). A feature
has only the layers it needs. Database, Valkey, Kafka, crypto, HTTP and billing code is shared and lives in `platform/`.

Layer rules (checked by `import-linter`, see `pyproject.toml`; the names are wildcards over the features):

- A `domain` module (and the pure kernel modules `platform/errors.py`, `ids.py`, `calendar.py`, `limits.py`) imports the
  standard library and other domain modules, nothing else.
- A `use_cases` module (and `platform/ports.py`, `records.py`, `events.py`, `context.py`, `aad.py`, `plan_gate.py`)
  imports domain and ports; no HTTP, SQL, Valkey, Kafka, MCP or crypto libraries, no `adapters`, `api`, `jobs`.
- An `adapters` module and the `platform` infrastructure packages never import `api` or `jobs`.
- `api` reaches adapters only through `platform/wiring.py`.
- `domain`, `use_cases` and `jobs` never import the connector strategies in `connectors/` (loader, registry, kinds).
- Generated protobuf (`gen/`) is used only by `platform/billing/`.

A feature may import another feature's `domain` and `use_cases` (for example `tools/use_cases.py` uses
`actions/use_cases.py` and `connections/use_cases/deleted_users.py`); the contracts do not forbid that.

## Where is X

| Question | Answer |
| --- | --- |
| The app registry | `connectors/` (the data) and `src/connector/connectors/` (the code that reads it). |
| The MCP client | `src/connector/tools/adapters/mcp/` (`remote_adapter.py`, `session_factory.py`, `mapping.py`). |
| Tool list and tool call | `src/connector/tools/use_cases.py` (`ListUserTools`, `CallTool`), called from `src/connector/api/internal/tools.py`. |
| Sign-in | `src/connector/oauth/adapters/` (discovery, registration, token client) and `src/connector/oauth/use_cases/connect.py` (`StartConnect`, `CompleteConnect`); the routes are `src/connector/api/public/connect.py` and `oauth_callback.py`. |
| Refreshing tokens | `src/connector/oauth/use_cases/token_service.py`, with the job `src/connector/jobs/handlers/proactive_refresh.py`. |
| Disconnect and revoke | `src/connector/connections/use_cases/connections.py`, then the job `src/connector/jobs/handlers/revoke.py` calls the connector's revoke strategy. |
| Approvals of write tools | `src/connector/actions/use_cases.py`, routes in `src/connector/api/public/actions.py`. |
| Settings and the production guard | `src/connector/platform/settings.py`. |
| Plan limits and the billing client | `src/connector/platform/plan_gate.py` (`PlanGate`), `src/connector/platform/limits.py`, `src/connector/platform/billing/grpc_client.py`. |
| Ports and records | `src/connector/platform/ports.py` and `src/connector/platform/records.py` (shared by every feature). |
| Database, Valkey keys, Kafka | `src/connector/platform/db/`, `src/connector/platform/valkey/keys.py`, `src/connector/platform/kafka/`. |
| Environment example | `.env.example` (the per-connector part is generated by `scripts/gen_env_example.py`). |

## The three request flows

**Connect** (the user signs in to an app)

```
frontend -> gateway -> POST /connectors/v1/apps/{id}/connect      api/public/connect.py
   StartConnect (oauth/use_cases/connect.py): plan limit, rate limit
     -> auth kind .discover(app)      endpoints from connector.yaml, or from the server's OAuth metadata
     -> client: env vars (oauth_static) or registered once and stored (oauth_discovery)
     <- authorize URL with PKCE + a one-time state kept in Valkey
browser -> the app's consent page -> GET /connectors/oauth/callback           api/public/oauth_callback.py
   CompleteConnect (oauth/use_cases/connect.py): state check -> TokenClient.exchange
     -> account source (http_get | token_response) gives the label
     -> tokens sealed in Postgres, event connector.connected through the outbox
     -> browser is sent back to the frontend; the user's tool list is warmed in the background
```

**Tool call** (llm-service runs a tool for a user)

```
llm-service -> POST /internal/v1/tools/call                        api/internal/tools.py
   CallTool (tools/use_cases.py):
     catalogue check (only tools listed in connector.yaml) -> plan gate -> rate limit -> argument check
     -> TokenService.get_fresh_token (refresh under a lock if needed)
     -> adapter.call_tool (tools/adapters/mcp: one MCP session per call, headers from connector.yaml)
     -> result trimmed, audit row, event connector.tool.called
   write tool: stops here with confirmation_required and stores a pending action instead (next flow)
tools/list is the same path with ListUserTools: tools the app offers AND connector.yaml lists, text from tools.md.
```

**Approval** (a write tool needs the user's yes)

```
CallTool sees risk: write -> CreatePendingAction (actions/use_cases.py) -> llm-service shows an approval card
user clicks Approve -> POST /connectors/v1/actions/{id}/approve       api/public/actions.py
   ApproveAction (actions/use_cases.py): daily write limit, plan re-check, then CallTool runs the ONE call with the
   arguments frozen at creation (forced_args from connector.yaml already merged; write_headers from connector.yaml) -> result, audit, event connector.action.decided
Deny, expiry and stuck actions end in DenyAction / ExpireActions / StuckActions (same file).
```

## Add an app in 5 steps

1. `cp -r connectors/_template connectors/<id>` (lowercase letters and digits, 2 to 20 characters).
2. Edit `connectors/<id>/connector.yaml`: `auth`, `account`, `revoke`, `mcp` (url and `allowed_hosts`) and `tools` with
   their `risk` (a write tool needs a `summary_template`).
3. Edit `connectors/<id>/tools.md`: a `## <tool name>` section per tool with `description`, `when_to_use`,
   `when_not_to_use`, `user_description`.
4. Register an OAuth app at the provider (redirect URI `{PUBLIC_BASE_URL}/api/v1/connectors/oauth/callback`) and set the two
   env vars the yaml names (`CONNECTOR_<ID>_CLIENT_ID`, `CONNECTOR_<ID>_CLIENT_SECRET` by default; run
   `uv run python -m scripts.gen_env_example` to list them in `.env.example`). An `oauth_discovery` app registers its
   own client, so the two vars are only a fallback for it.
5. Restart connector-service. A mistake stops the start with a message that names the file and the field.

No Python changes, unless the app needs a brand-new kind of sign-in, account lookup, revoke or adapter. Then write one
class and add one line to the registry module (the file's docstring says how):

| New kind of | Module | yaml field |
| --- | --- | --- |
| sign-in | `src/connector/connectors/auth_kinds.py` | `auth.kind` |
| account label lookup | `src/connector/connectors/account_sources.py` | `account.from` |
| revoke | `src/connector/connectors/revoke_kinds.py` | `revoke.kind` |
| tool adapter | `src/connector/connectors/adapters.py` (or `native:<module>:<Class>` with no registration) | `mcp.adapter` |

An unknown kind name is a startup error that names the connector file. A test (`tests/integration/test_add_connector_by_folder.py`)
adds an app called `acme` this way (a temporary folder, no code change) and runs connect, tools/list, tools/call and
disconnect against the fake servers; `tests/unit/test_no_app_names_in_src.py` keeps app names out of the code.

## Settings that belong to apps

- `CONNECTORS_DIR` (default `connectors`) is the folder of apps. The catalogue version is a hash of those files
  (exposed as `catalog_version` in `GET /apps`, in `/internal/v1/tools/list` and on each connection), so any edit
  invalidates the tool caches by itself.
- Each app's OAuth client is in the two env vars its `connector.yaml` names. In production every enabled `oauth_static`
  connector must have both (`Settings.validate_production()`), and `CONNECTOR_DISABLED_APPS` still switches an app off.
- The old names `GITHUB_CLIENT_ID`, `NOTION_CLIENT_ID` and so on (`<ID>_CLIENT_ID` / `<ID>_CLIENT_SECRET`) are still read
  as fallbacks for one more release; each use logs a `deprecated_env_name` warning at start. `CATALOG_PATH` is ignored
  (same warning).
