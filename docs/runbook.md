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
