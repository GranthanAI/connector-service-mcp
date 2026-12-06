# Alerts

The rules are in `deploy/prometheus/connector-alerts.yml` (`make alerts-check` runs `promtool check rules` over it when
promtool is installed, and says so when it is not). Each alert: what it means, and the first thing to check. The runbook
(`docs/runbook.md`) has the longer procedures.

| Alert | Fires when | What it means | First thing to check |
| --- | --- | --- | --- |
| `ConnectorBreakerOpen` | `connector_breaker_state == 2` for 5 min | Five calls to one app failed in a row (5xx or timeouts) and the breaker is refusing calls to it for 30 s at a time. Other apps are fine. | The app's status page (GitHub, Notion). Nothing to restart: one probe call goes through every 30 s and closes the breaker when it works. |
| `ConnectorToolErrorRateHigh` | more than 20% of an app's tool calls fail for 10 min (user mistakes such as bad arguments, not connected or rate limited do not count) | The app, the network or our token handling is failing broadly. | `connector_tool_calls_total` by `status`: `APP_UNAVAILABLE` or `TIMEOUT` is the app; `NEEDS_REAUTH` is tokens (see the next two alerts). |
| `ConnectorRefreshFailures` | more than 10% of an app's token refreshes fail over 1 h | Refresh tokens are being rejected or the app's token endpoint is failing. | `connector_refresh_total` by `result`; `connection_events` rows of kind `refresh_failed` grouped by `details->>'reason'` (`invalid_grant`, `client_gone`, `expired`, `second_401`). |
| `ConnectorNeedsReauthRising` | more than 5 connections in `needs_reauth`, and double an hour ago | A rejected OAuth client, a reset GitHub app secret, or the app revoking grants: many users must reconnect. | "Many connections went needs_reauth at once" in the runbook; for Notion, `connector_oauth_client_broken_total` and the critical log `oauth_client_broken`. |
| `ConnectorDecryptFailure` | any increase in `connector_decrypt_failures_total` in 10 min | A stored secret cannot be decrypted: a key was removed from `CONNECTOR_ENCRYPTION_KEYS` too early, or the wrong key is deployed. **Critical.** | `CONNECTOR_ENCRYPTION_KEYS` on every process (API and worker, every replica): the same keys in the same order. Do not remove an old key until `scripts.rekey` reports `moved 0` and `left 0`. |
| `ConnectorDeadLetterMessage` | any increase in `connector_dlq_messages_total` in 15 min | A consumed message (a `user.deleted`) failed five times or could not be read and was parked in `connector.dlq`. | `uv run python -m scripts.dlq list` (error type and a short text, never the payload); fix the cause, then `replay` or `drop` (runbook). |
| `ConnectorConsumerFailing` | `connector_consumer_errors_total` rises for 10 min | The worker's Kafka consumer loop keeps failing (broker down, auth, a deleted topic). It retries by itself. | The worker log line `consumer_loop_error` (error class and short detail); the broker; the worker's `/readyz` (`consumer:connector-user`). |
| `ConnectorConsumerLag` | `consumer_lag` above 1,000 for 10 min | The worker is behind on `user.deleted`: deletions are not being purged promptly. | Worker is running and `/readyz` is 200; the log for `handler_failed`; whether one message is retrying (backoff up to 10 min each). |
| `ConnectorAuditRowsDropped` | any increase in `connector_audit_dropped_total` in 10 min | The audit queue was full or the database refused a batch: some tool calls were not recorded. | Postgres health and latency; the log lines `audit_write_failed`; whether traffic is far above the load-tested rate. |
| `ConnectorOutboxLag` | `outbox_lag_seconds` above 60 for 2 min | Events (`connector.connected`, `.disconnected`, `.needs_reauth`, `.action.decided`) are not reaching Kafka. | Kafka reachable from the worker; the worker log `outbox_relay_failed`; `/readyz` on the worker (`outbox_relay`). |
| `ConnectorStuckActionsFound` | `connector_stuck_actions_total` rises in 15 min | An approved write action's process died before finishing; the `stuck_actions` job closed it as `failed` (`not_run`: never sent, `outcome_unknown`: may have been sent). | Did a deploy or crash happen in the last few minutes? The `connector.action.decided` events and the `stuck_actions_found` log line. |
| `ConnectorOutcomeUnknown` | any `OUTCOME_UNKNOWN` write in 1 h | A write was sent to an app and the answer was lost: it may exist at the app. The user was told to check. | The runbook section "A user says an action may or may not have happened". Nothing is retried automatically, by design. |
| `ConnectorApiNotReady` | the API's `/readyz` probe fails for 2 min | Postgres is unreachable (the only required dependency), or the process is down. | `curl http://<api>:8011/readyz` shows which dependency is `error`; the platform's container health. |
| `ConnectorWorkerNotReady` | the worker's `/readyz` probe (port 8012) fails for 2 min | Postgres down, no Kafka partitions assigned, or the outbox relay has not completed a loop in 60 s. | `curl http://<worker>:8012/readyz` names the failing part. |

The last two need a probe exporter (blackbox exporter or the platform's own health checks); there is no metric for "the
probe failed". Label the probe jobs `connector-api-readyz` and `connector-worker-readyz`.

Metrics are defined in `src/connector/platform/observability.py`. New in Phase 9-10: `connector_stuck_actions_total{outcome}`,
`connector_dlq_messages_total{topic}`, `connector_consumer_errors_total{topic,error}`, and `consumer_lag{topic,partition,group}`.
