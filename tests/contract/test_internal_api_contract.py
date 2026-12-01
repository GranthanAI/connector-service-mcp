"""The tools/list tool object matches llm-service's ToolSchema (llm-service commit 42b5c5b, app/models/tool.py).
If llm-service's ToolSchema changes, change this fixture in the same pair of PRs."""

import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
LLM_TOOL_SCHEMA_FIELDS = {
    "name", "description", "version", "parameters", "when_to_use", "when_not_to_use",
    "user_description", "user_selectable", "examples",
}  # fmt: skip
REQUIRED_BY_LLM = {"name", "description", "parameters"}
WE_ALWAYS_SEND = REQUIRED_BY_LLM | {
    "when_to_use",
    "when_not_to_use",
    "user_description",
    "user_selectable",
}
LLM_DEFAULTS_THESE = {"version", "examples"}  # we may omit them
CONNECTOR_ONLY = {
    "app_id",
    "risk",
}  # llm-service's ConnectorTool reads them; anything else new is a decision


def _spec() -> dict:  # type: ignore[type-arg]
    return json.loads(
        (ROOT / "contracts" / "internal-api.openapi.json").read_text(encoding="utf-8")
    )


def test_our_tool_object_fits_llm_services_tool_schema() -> None:
    props = set(_spec()["components"]["schemas"]["ToolOut"]["properties"])
    assert props >= WE_ALWAYS_SEND
    assert props - LLM_TOOL_SCHEMA_FIELDS == CONNECTOR_ONLY
    assert LLM_DEFAULTS_THESE <= LLM_TOOL_SCHEMA_FIELDS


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
