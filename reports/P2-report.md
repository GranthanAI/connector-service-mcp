# P2: connector-service, report (storage, encryption, Valkey primitives)

## P0 follow-up
`graphgpt-redis` is attached to `graphgpt-net` (owner ran `docker network connect`). `make docker-build && make docker-up`: `/readyz` on 127.0.0.1:8011 is 200 with postgres, valkey and kafka all "ok"; connector-worker stays up; `make docker-down` clean. Closes P0 exit check 5 (`reports/P0-report.md` updated).

## Commits (not pushed; no trailer)
P2a ports/records/AAD, then fakes + wiring; P2d cipher and keyring; P2b migrations 0001-0003 and P2g test infra; P2c engine, tables, UoW, repos and P2f partitions; P2e Valkey; test commits; this report.

## Contracts touched
None on the wire. `Container` now holds ids, cipher, uow_factory, state store, tool cache, lock and limiters, built in `wiring.py`; a bad encryption key config stops the start.

## Tests (one file at a time, shared Postgres and graphgpt-redis, throwaway names)
| File | Result |
| --- | --- |
| tests/unit/test_cipher.py | 6 passed |
| tests/integration/test_migrations.py | 8 passed (up/down/up, one live per app, both CHECKs, tool_calls insert-only as connector_app, null function, 3 future partitions, tables.py vs live schema, runtime role has no DDL) |
| tests/integration/test_repos.py | 17 passed (every method, for_update blocks, iter_by_key pages, AlreadyConnected mapping and race, SKIP LOCKED for jobs and outbox) |
| tests/integration/test_valkey_primitives.py | 13 passed (lock, token bucket, semaphore, GETDEL state, generations, Valkey down) |
| tests/integration/test_partitions.py | 4 passed |
| tests/unit/app/test_fakes_parity.py | 10 passed |
| tests/unit/test_keys_single_place.py | 1 passed |
| P0 regression: test_health.py | 9 passed |

## Exit check
1. DONE: all Phase 2 test files pass.
2. DONE: `make db-migrate` on `connector_db` reaches `0003_tool_calls_partitioned`; `make lint` clean (ruff, mypy --strict, 5 contracts kept; app/ imports no sqlalchemy, redis or cryptography).
3. DONE: after the runs `pg_database LIKE 'conn_test_%'` and `redis-cli -n 15 --scan --pattern "conn_test_*"` both return nothing.
4. DONE: P0 follow-up above.
5. This report.

## Roles now in graphgpt-postgres
`connector_migrator` and `connector_app` (dev passwords from roles.sql), created by `tests/support/infra.py` on first run. Database `connector_db` (from Phase 0) now has the three migrations applied as the dev superuser, so its tables are owned by `postgres`. Migrations grant to `connector_app` only if that role exists.

## Decisions needed
1. **Retention drop function.** LLD says retention drops partitions "as connector_migrator". The worker runs as `connector_app`, so migration 0003 adds a third SECURITY DEFINER function, `connector_drop_tool_call_partitions(cutoff)`; `drop_older_than(months)` keeps the current month plus the previous `months` full months.
2. **Tool cache port.** Added `generation()` and a `generation=` argument on `set_user_tools`. A list computed before a bump but stored after it lands under the old, unreachable generation (otherwise it would be served stale for 300 s).
3. **`list_user` rate bucket** is the constant 120/min; not a setting yet.
4. **New metric** `connector_valkey_errors_total{component}` (fail-open and skipped-cache counts). LLD 15 lists no such metric; the alert rule can use it in Phase 10.
5. **Job payload AAD** helper `aad_job_payload(kind, dedupe_key)` added for sealed revoke payloads.
6. **Idempotency** `begin(...)` takes `now`; `jobs.claim` also re-claims running jobs whose lease ended.
7. `Sealed` lives in `app/records.py`; `CredentialRecord` requires both tokens sealed with the same key (the table has one `key_id`).
8. `pending_actions` has no table until Phase 9; `SqlUnitOfWork.actions` raises `NotImplementedError`.
9. `CONNECTOR_ENCRYPTION_KEYS`, `DecryptError` code `DECRYPT_FAILED` and `BillingUnavailable` added to domain errors.

## Not done
- LLD 8.2 `EXPLAIN` checks for `list_for_user`, `get_live`, refresh scan, expiry scan: tables are tiny in tests, so plans would not reflect production. Left for Phase 10.
- Migration downgrade does not drop the roles (by design).
- Phase 3 not started. Other repos untouched.

## Summary
1. Ports, records, fakes, three migrations, SQL repositories, unit of work and partition helpers built.
2. AES-256-GCM cipher with key rotation and AAD binding; Valkey keys, locks, rate limits, state and tool cache with the LLD failure rules.
3. 59 new Phase 2 tests pass on the shared services; lint and import contracts clean; no leftovers.
4. P0 Docker check now fully green.
5. Nothing pushed after `ccfb490`; stopped after Phase 2.
