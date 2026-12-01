"""The tools/list response keeps every field llm-service's ToolSchema reads (llm-service commit 42b5c5b), and adds no
required field it does not know. If llm-service's ToolSchema changes, change this fixture in the same pair of PRs."""

import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
LLM_TOOL_SCHEMA_FIELDS = {  # what llm-service reads per tool (names are the wire names)
    "name", "description", "parameters", "when_to_use", "when_not_to_use", "risk", "app_id", "user_selectable",
}  # fmt: skip
OUR_EXTRA_OPTIONAL = {"user_description"}


def _spec() -> dict:  # type: ignore[type-arg]
    return json.loads(
        (ROOT / "contracts" / "internal-api.openapi.json").read_text(encoding="utf-8")
    )


def test_every_field_llm_service_reads_is_in_the_tool_schema() -> None:
    props = set(_spec()["components"]["schemas"]["ToolOut"]["properties"])
    assert props >= LLM_TOOL_SCHEMA_FIELDS
    assert (
        props - LLM_TOOL_SCHEMA_FIELDS <= OUR_EXTRA_OPTIONAL
    )  # anything new is a decision to record


def test_the_call_result_has_the_documented_shape() -> None:
    schemas = _spec()["components"]["schemas"]
    assert {"status", "app_id", "tool", "content", "truncated", "result_chars"} <= set(
        schemas["CallToolOk"]["properties"]
    )
    assert set(schemas["CallToolIn"]["required"]) >= {"user_id", "tool"}


def test_the_list_route_is_the_llm_callers_and_summary_the_admins() -> None:
    paths = _spec()["paths"]
    assert "post" in paths["/internal/v1/tools/list"] and "post" in paths["/internal/v1/tools/call"]
    assert "get" in paths["/internal/v1/users/{user_id}/summary"]
