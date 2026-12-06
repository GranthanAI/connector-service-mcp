# connector-service runbook

Commands run from the repo root with `uv run python -m scripts.<name>` against the environment in `.env`. Nothing here
prints a token, a code or a message payload.

## Where things run

| Process | What it does |
| --- | --- |
| `connector-api` | Public routes (gateway), internal routes (llm-service, admin), `/healthz`, `/readyz`, `/metrics` |
| `connector-worker` | Outbox relay, job runner, scheduler (IST), the `user.deleted` consumer, the connections gauge |

Worker jobs (all idempotent, scheduler times in IST): `proactive_refresh` every 5 min, `partitions` 02:10,
`purge_sweep` 02:30, `rekey` 03:00, `idempotency_gc` hourly, `table_counts` weekly. A job that keeps failing ends as
`dead` in the `jobs` table with its last error; the log line says `job_dead`.

## Rotate the encryption keys

`CONNECTOR_ENCRYPTION_KEYS` is `"newid:<base64 32 bytes>,oldid:<base64 32 bytes>"`: the first key encrypts, every key
listed can decrypt. Key ids match `^[a-z0-9]{1,8}$` and are never reused.

1. Make a key: `python -c "import os,base64;print(base64.b64encode(os.urandom(32)).decode())"`.
2. Put the new key **first** and keep the old one second, in **every** process (API and worker, all replicas), and
   restart them. Add it to every process before the first one starts using it: a process that does not know the new
   id cannot read what another process sealed with it.
3. The daily `rekey` job (03:00 IST) moves everything to the new key; to do it now run `uv run python -m scripts.rekey`.
   It covers credentials, OAuth client secrets, sealed job payloads and sealed idempotency responses, 500 rows per
   batch.
4. Run `scripts.rekey` again. It must print `moved 0` and `left 0`. If `left` is not 0, some rows cannot be read (a
   lost key or a damaged row): look for `rekey_rows_left` and `DECRYPT_FAILURES` in the logs before going on.
5. Only then remove the old key from `CONNECTOR_ENCRYPTION_KEYS` and restart.

A key that was lost before step 3 finished means the rows sealed with it cannot be read: those connections show
`needs_reauth` the next time they are used and the user reconnects.

## Replay or drop dead-lettered messages

A consumed message that fails 5 times (backoff 1, 5, 30, 120, 600 s) or cannot be decoded goes to the topic
`connector.dlq` as JSON: original topic, partition, offset, key, `payload_b64`, error type, a short error text,
attempts. Alert on `connector_dlq_messages_total` going up and on `connector_consumer_errors_total` (the consumer loop is failing; it keeps retrying by itself). The worker has no HTTP port yet, so there is no worker `/readyz`.

```
uv run python -m scripts.dlq list            # what is waiting (after the tool's own place in the topic)
uv run python -m scripts.dlq list --all
uv run python -m scripts.dlq replay <offset> [--partition N]   # re-publish the ORIGINAL payload to its ORIGINAL topic
uv run python -m scripts.dlq drop <offset> [--partition N]     # give up on it
```

Fix the cause first (the error type and text say what failed), then replay: the consumer handles the message again
and, being idempotent on `event_id`, finishes whatever was left. A `user.deleted` replay is always safe. Replay and
drop handle messages oldest first (they move the tool's place past the offset); `replay --keep` re-publishes without
moving it. A message with an invalid user id or a wrong event type can never succeed: drop it.

## Re-register a Notion client

Notion uses dynamic client registration. The service registers one client on first use and never re-registers by
itself. Existing connections keep refreshing with the client they were granted under (`connections.oauth_client_id`).

```
uv run python -m scripts.oauth_client list --app notion
uv run python -m scripts.oauth_client register --app notion
```

`register` asks Notion for a new client with every redirect URI from `OAUTH_CALLBACK_URL` and
`OAUTH_EXTRA_REDIRECT_URIS` and makes it current: **new** connections and reconnects use it, existing grants are not
moved. Do this when a redirect URI changed (connect then reports `APP_MISCONFIGURED` and the log names this command).
If a client is rejected at refresh (`invalid_client`) it is marked broken (`connector_oauth_client_broken_total`, a
critical log line) and the connections granted under it become `needs_reauth`; register a new client, and the users
reconnect.

## An app is down (GitHub or Notion)

Nothing to do. Calls to that app fail fast with `APP_UNAVAILABLE` (502, `Retry-After`) once 5 calls in a row failed;
the circuit breaker lets one probe through every 30 s and closes when it succeeds (`connector_breaker_state`). Other
apps are unaffected, and `tools/list` still returns the other apps' tools. A 429 from the app is `APP_RATE_LIMITED`
with its `Retry-After`. Do not restart anything for an outage.

## Many connections went `needs_reauth` at once

1. `connector_connections{status="needs_reauth"}` jumped. Look at `connection_events` (`kind = 'refresh_failed'`) and
   group `details->>'reason'`:
   - `client_gone`: the OAuth client was rejected: see "Re-register a Notion client". Users must reconnect.
   - `invalid_grant`: the app invalidated the grants (a GitHub app secret was reset, or the user revoked access).
   - `expired`: grants older than 179 days; expected, users reconnect.
   - `second_401`: the app rejected a freshly refreshed token twice; check the app's status page.
2. Users reconnect from the app list in the product (`POST /connections/{id}/reconnect`). Nothing else to repair: the
   rows and the user's history stay.

## "I deleted my account but my Notion is still connected"

1. Find the user id (from auth-service). Check the tombstone: `SELECT * FROM deleted_users WHERE user_id = '<id>'`.
   - **No row**: the `user.deleted` event never reached us. Check the consumer group lag (`connector-user`, with Kafka's own tools; the `consumer_lag` gauge is declared but not
     filled in yet), the worker's logs for `consumer_loop_error`, and the DLQ (`scripts.dlq list`). If auth-service
     never published it, that is auth-service's outbox.
   - **A row with `purged_at` NULL**: the purge started and did not finish. The nightly `purge_sweep` (02:30 IST)
     finishes it; to do it now, enqueue a `purge_sweep` job or restart the worker and let the message be redelivered.
   - **A row with `purged_at` set but a live connection**: the user got in with an access token auth-service still
     honoured. They are refused from now on (`USER_DELETED`), and the next `purge_sweep` removes that connection.
2. Check `connections` for the user: live rows should be 0 after the sweep. Notion has no revocation endpoint: tell
   the user to remove GranthanAI under Notion → Settings → Connections themselves (the app list says so through
   `revoke_at_app`). A GitHub grant is revoked by the `revoke` job (check it is not `dead`).
3. The audit rows stay with `user_id` NULL (that is the intended end state).

## Stuck actions

A write action the user approved can be left `approved` if the API process dies before it finishes. The worker job
`stuck_actions` (every minute; migration `0007` added `pending_actions.call_started_at`) looks at actions `approved` for more
than 2 minutes:

- **no `call_started_at`**: the request was never sent. The action becomes `failed` with `error_code = NOT_RUN`. It is not a write
  (its slot in the day's count is given back) and the card says "This didn't run. Ask again to retry."
- **`call_started_at` set**: the request may have been sent. The action becomes `failed` with `OUTCOME_UNKNOWN`, and it stays
  counted as a write.

Each case writes a `connector.action.decided` event and raises `connector_stuck_actions_total{outcome}`; the alert is
`ConnectorStuckActionsFound`. First check: did a deploy or crash happen a few minutes earlier? Nothing to repair by hand.

## A user says an action may or may not have happened

The card shows `failed` with `OUTCOME_UNKNOWN`: the write request was sent to the app and the answer was lost (a timeout or a dropped
connection, or a process that died after sending). It is **never retried automatically**, because a retry could create a second
issue or page.

- **Tell the user:** check the app (GitHub: the repository's issues; Notion: the page list). The card already says "This may or may
  not have been created. Check <App>." If it exists, nothing to do. If it does not, they ask again.
- **Support can see:** the action's `status`, `error_code`, `created_at` and `decided_at` in `pending_actions`, and the audit rows in
  `tool_calls` (matched by `request_message_id`). Support cannot see the arguments or the result: they are sealed.
- Alert: `ConnectorOutcomeUnknown` (any in an hour). A rising rate points at the app or the network, not at one user.

## Rotating the GitHub OAuth secret

1. In the GitHub OAuth app, generate a NEW client secret (the old one keeps working until you delete it).
2. Put the new value in `CONNECTOR_GITHUB_CLIENT_SECRET` (the secret store, not a `.env` in a repo) and restart the API and the worker.
3. Check a connect still works (or `GET /connectors/v1/apps` shows `github` enabled), then delete the old secret on GitHub.

Existing grants and stored tokens are not affected: the client id is unchanged, and refresh and revoke calls use the new secret from
the restart on. If a secret was ever pasted into a chat or a ticket, treat it as exposed and rotate it.

## Switching local, tunnel and production

`uv run python -m scripts.oauth_env local [--tunnel-domain <d>]`, `tunnel <ngrok-domain>` or `prod <app-domain> [--api-domain <d>]`
prints the connector `.env` lines (`FRONTEND_URL`, `PUBLIC_BASE_URL`, `OAUTH_CALLBACK_URL`, `OAUTH_EXTRA_REDIRECT_URIS`) and, as
comments, the GitHub callback, the Google origin to add, and a warning when Notion's registered client lacks a redirect URI. It prints
URLs only and changes nothing.

- **One GitHub OAuth app per mode** (a GitHub app has one callback). Swap `CONNECTOR_GITHUB_CLIENT_ID`, `CONNECTOR_GITHUB_CLIENT_SECRET` and
  `OAUTH_CALLBACK_URL` together.
- **Decide the ngrok domain before registering Notion**: claim a static domain and always start the tunnel with it. A registered Notion
  client keeps its redirect URIs; a URI added later needs a new registration (old connections keep the old client).
- **Stop the tunnel when you are not testing**, and never use the tunnel or development secrets in production (`ENV=prod` refuses
  http, localhost, ngrok and `*.local` URLs).

## Load test and capacity

`uv run python -m loadtest.run [--seconds 60] [--users 50] [--approvers 10] [--delay 0.3]` runs 50 virtual users (80% `tools/list`,
20% `tools/call`) against a fake MCP server with a 300 ms tool time, plus 10 users approving write actions, with the fake, the service
and the driver in three processes (a throwaway database and key namespace). `loadtest/locustfile.py` is the same traffic for locust.
The measured numbers are in `reports/P10-report.md`. Latency tests in the suite carry the `perf` marker and run alone
(`make test-perf`).

Scale with more replicas, not more workers per container: `WEB_CONCURRENCY=1` per 256 MB container (`deploy/compose.snippet.yml`).
Calls to one app are capped per process by the bulkhead (`APP_MAX_CONCURRENCY`); every MCP call opens its own session, so CPU grows with
the call rate.

## Write actions

- A write tool call stores a pending action (arguments sealed, plus anything the catalogue forces) and answers
  `confirmation_required`; nothing happens at the app. The user presses **Allow** or **Deny** on the card (llm-service appends the
  `connectoraction` fence; the frontend loads the card from `GET /connectors/v1/actions/{id}`).
- A pending action expires after **10 minutes** (job `expire_actions`, every minute): approving then answers `ACTION_EXPIRED`.
- Approving re-checks everything (user not deleted, connection active, plan allows writes, tool still a write tool, arguments still valid for
  the app's schema: `ACTION_STALE`), takes one of the day's write slots and runs the call once.
- The **daily write limit** (`connector_writes_per_day` from billing) counts the IST calendar day; `WRITE_LIMIT_REACHED` carries a
  `retry_after` to IST midnight. Only writes that ran (`done`) or may have run (`OUTCOME_UNKNOWN`) count.
- **Purging a user** (`user.deleted`) deletes their actions. **30 days** after an action ends, its sealed arguments and result are emptied
  (`purge_sweep`); the row, summary and status stay for support. `rekey` covers action blobs while they exist.
