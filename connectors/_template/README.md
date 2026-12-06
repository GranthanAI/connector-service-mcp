# Adding an app: copy this folder

1. `cp -r connectors/_template connectors/<id>` (the id is lowercase letters and digits, 2 to 20 characters).
2. Edit `connectors/<id>/connector.yaml`: `id`, `name`, the sign-in (`auth`), the account label, what `revoke` does,
   the MCP server (`mcp.url`, `mcp.allowed_hosts`) and the tools with their `risk`. Every write tool needs a
   `summary_template`.
3. Edit `connectors/<id>/tools.md`: one `## <tool name>` section per tool with `description`, `when_to_use`,
   `when_not_to_use`, `user_description`.
4. Register an OAuth app at the provider with the redirect URI `{PUBLIC_BASE_URL}/api/v1/connectors/oauth/callback`
   and put its client in two env vars (`CONNECTOR_<ID>_CLIENT_ID`, `CONNECTOR_<ID>_CLIENT_SECRET`, or the names you chose
   in `auth.client_id_env` / `auth.client_secret_env`). An `oauth_static` app needs both; an `oauth_discovery` app
   registers its own client and uses them only as a fallback.
5. Restart connector-service. A mistake in your folder stops the start and the message names the file and field.

No Python changes, unless the app needs a brand-new kind of sign-in, account lookup, revoke or adapter: then add one
class and one dict entry in `src/connector/connectors/` (see `docs/ARCHITECTURE.md`, "add an app in 5 steps").

This folder (`_template`) is never loaded: folder names starting with `_` or `.` are skipped. A test copies it to a
temporary `connectors/` and checks that it loads, so keep it valid when the schema changes.
