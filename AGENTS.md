# AGENTS.md

Read `PHASES.md`, `docs/hld.md` and `docs/lld.md` before you start. Order of authority: PHASES.md, then the LLD's Decisions section, then the rest of the LLD, then the HLD.

## Rules for the agent (every phase)

1. **Work only in this repo.** If a phase needs a change in another repo, write it under "Not done" in the phase report and do not edit that repo.
2. **Commits.**
   - Commit one sub-step at a time, with the message `P<n><letter>: <what>` (for example `P4c: OAuth callback`).
   - Never push. The owner pushes.
   - End every commit message with the trailer the session gives you.
3. **Tests.**
   - Run tests **one file at a time** with `uv run python -m pytest tests/<dir>/<file>.py -q`. On Windows use `.venv\Scripts\python -m pytest …`.
   - Do **not** run the full suite. The owner runs it overnight.
   - Do **not** use Testcontainers. Database, Valkey and Kafka tests use the shared dev services from `../docker-compose.yml` with throwaway names:
     - Postgres database `conn_test_<8 hex>`;
     - Valkey key prefix `conn_test_<8 hex>:` on db 15;
     - Kafka topics `conn_test_<8 hex>.*`.

     Drop them in teardown, and check afterwards that none are left.
   - **No live calls** to Notion, GitHub, billing or any other service in tests. Use `tests/fakes/` (fake ports, fake MCP server, fake OAuth server, fake billing gRPC server). The only exception is `tests/live/`, which is marked `@pytest.mark.live`, skipped by default and run by the owner.
4. **Addresses.** Always `127.0.0.1`, never `localhost`: Windows resolves `localhost` to IPv6 first.
5. **Shared dev ports.**

   | Service | Address |
   |
