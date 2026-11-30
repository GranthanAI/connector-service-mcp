# P1: connector-service, report (domain rules and the catalogue)

## Commits (not pushed; no Co-Authored-By trailer)
| Message | Content |
| --- | --- |
| P1a | domain/errors.py, domain/ids.py |
| P1b + P1c (one commit) | domain/catalog.py, tool_names.py (catalog needs it), connection.py |
| P1d | tokens.py, oauth.py |
| P1e | schemas.py, results.py |
| P1f | limits.py, policy.py |
| P1g | actions.py |
| P1h | config/catalog.yaml + schema, adapters/catalog/yaml_loader.py, wiring, property tests, loader tests |
| P1: report | this file |

## Contracts touched
None on the wire. `Container.catalog` is now a real `domain.Catalog`, loaded in `build_container`; a bad catalogue stops the start. `/readyz` is unchanged.

## Tests (one file at a time)
| File | Result |
| --- | --- |
| tests/unit/domain/test_errors.py | 5 passed (also parses the HLD error table) |
| tests/unit/domain/test_connection.py | 22 passed (all 18 status/event pairs) |
| tests/unit/domain/test_tokens.py | 6 passed |
| tests/unit/domain/test_oauth.py | 35 passed (RFC 7636 appendix B vector) |
| tests/unit/domain/test_tool_names.py | 10 passed |
| tests/unit/domain/test_schemas.py | 12 passed |
| tests/unit/domain/test_results.py | 10 passed |
| tests/unit/domain/test_limits_policy.py | 10 passed |
| tests/unit/domain/test_actions.py | 28 passed |
| tests/property/test_domain_properties.py | 5 passed (150 examples each, about 6 s) |
| tests/unit/test_catalog_loader.py | 12 passed |
| P0 regression: test_settings.py 34, test_health.py 9 | passed |

The PKCE vector was copied from the RFC 7636 text fetched from rfc-editor.org (not typed from memory). I also assert `challenge == base64url(sha256(verifier))`, 43 characters, no padding, verifier 43-128 characters from the unreserved set.

## Exit check
1. DONE: every Phase 1 test file passes.
2. DONE: `make lint` clean (ruff, mypy --strict, 5 import-linter contracts kept, including "domain imports only the standard library").
3. DONE: `make dev` boots (`/readyz` ok for postgres, valkey, kafka). Starting with `CATALOG_PATH` pointing at a broken copy fails at start with `CatalogError: schema: apps/github/tools/create_issue: 'summary_template' is a required property`. The host check stage only runs once the schema passes, so one broken file shows one stage's problems at a time (all problems of that stage are listed).
4. This report.

## Decisions needed (I took the narrowest reading)
1. `trim_schema`: LLD says "removes description text over the limit"; HLD says "cut to 200". I cut to `max_desc` characters (no ellipsis).
2. `decide_call` reasons: `WRITE_NOT_IN_PLAN` when the daily limit is 0; for a day's count at or over a positive limit I return `WRITE_LIMIT_REACHED`, which is not in the HLD error table. Phase 9 needs to choose the public code (reuse `WRITE_NOT_IN_PLAN` or add one).
3. `connector_writes_per_day = -1` is treated as unlimited, like `connectors`.
4. Extra error classes beyond LLD 4.8: `InvalidTransition`, `ToolSchemaTooLarge`, `CatalogError` (with `.problems`). `ConnectorError.__repr__` shows only the code, so extras never leak into logs.
5. `AppSpec` gained `account_label_from` (in the HLD YAML, not in LLD 4.1). `ToolSpec` has no `user_description` although llm-service's `ToolSchema` has one; decide in Phase 6.
6. `CONNECTOR_DISABLED_APPS` naming an unknown app is a start-up problem (a typo must not silently leave the kill switch off). Disabled apps stay in the catalogue with `enabled=False`.
7. `host_allowed` refuses any non-ASCII host (simplest safe reading of the IDNA rule), `\` and whitespace anywhere in the URL, and trailing-dot hosts are normalised.
8. `safe_return_to` accepts only `/settings/connectors` and sub-paths of letters, digits and `_-.~`; query strings are refused.
9. `OAuthState.new()` returns an object that unpacks as `(raw, digest)` and whose repr is `OAuthState(***)`.
10. `truncate_text` returns text only (at most `limit`); the "[cut: N more characters]" note from the HLD is added by the caller in Phase 6.
11. `pyproject.toml` ignores ruff `E501`; the formatter wraps code.

## HLD errors found
None blocking. HLD YAML shows `notion-create-pages: risk: write` without a template; the schema requires one, so the real catalogue has placeholder templates (tool names are placeholders until Phase 6).

## Not done
Nothing from Phase 1. Phase 2 not started. Other repos untouched. P0 follow-up (Redis network) was fixed by `docker network connect graphgpt-net graphgpt-redis`; `reports/P0-report.md` still says "PARTIAL" and is left for the P2 report to correct.

## Summary
1. All domain rules (errors, catalogue, state machines, tokens, OAuth helpers, schemas, results, limits, policy, actions) built with stdlib only.
2. Catalogue YAML, JSON Schema and loader built; the API refuses to start on a bad catalogue.
3. 155 Phase 1 tests pass plus the P0 ones; lint and import contracts clean.
4. 11 small decisions listed above, none blocking.
5. Nothing pushed (P0 was pushed earlier); stopped after Phase 1.
