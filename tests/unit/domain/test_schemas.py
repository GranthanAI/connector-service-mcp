import copy

import pytest

from connector.platform.errors import ToolSchemaTooLarge
from connector.tools.domain.schemas import trim_schema, validate_args


def test_trim_cuts_descriptions_and_drops_examples() -> None:
    schema = {
        "type": "object",
        "description": "d" * 500,
        "examples": [{"a": 1}],
        "properties": {"q": {"type": "string", "description": "x" * 300, "examples": ["a"]}},
    }
    out = trim_schema(schema)
    assert len(out["description"]) == 200
    assert len(out["properties"]["q"]["description"]) == 200
    assert "examples" not in out and "examples" not in out["properties"]["q"]
    assert len(trim_schema(schema, max_desc=10)["description"]) == 10


def test_trim_does_not_mutate_its_input() -> None:
    schema = {"type": "object", "description": "d" * 500, "examples": [1]}
    before = copy.deepcopy(schema)
    trim_schema(schema)
    assert schema == before


def test_a_property_named_description_or_examples_is_kept() -> None:
    schema = {
        "type": "object",
        "properties": {"description": {"type": "string"}, "examples": {"type": "array"}},
    }
    assert set(trim_schema(schema)["properties"]) == {"description", "examples"}


def test_local_refs_are_inlined_and_defs_removed() -> None:
    schema = {
        "type": "object",
        "properties": {
            "user": {"$ref": "#/$defs/User", "description": "the user"},
            "me": {"$ref": "#/definitions/U"},
        },
        "$defs": {"User": {"type": "object", "properties": {"name": {"type": "string"}}}},
        "definitions": {"U": {"type": "string"}},
    }
    out = trim_schema(schema)
    assert out["properties"]["user"]["properties"]["name"] == {"type": "string"}
    assert out["properties"]["user"]["description"] == "the user"
    assert out["properties"]["me"] == {"type": "string"}
    assert "$defs" not in out and "definitions" not in out
    assert "$ref" not in str(out)


def test_circular_remote_and_missing_refs_are_refused() -> None:
    circular = {
        "$ref": "#/$defs/A",
        "$defs": {"A": {"type": "object", "properties": {"a": {"$ref": "#/$defs/A"}}}},
    }
    for bad in (circular, {"$ref": "https://x.example/s.json"}, {"$ref": "#/$defs/Nope"}):
        with pytest.raises(ToolSchemaTooLarge):
            trim_schema(bad)


def nest(levels: int) -> dict:
    schema: dict = {"type": "string"}
    for _ in range(levels - 1):
        schema = {"type": "object", "properties": {"x": schema}}
    return schema


def test_depth_limit_is_eight_levels() -> None:
    assert trim_schema(nest(8))
    with pytest.raises(ToolSchemaTooLarge):
        trim_schema(nest(9))


def test_property_limit_is_fifty() -> None:
    ok = {"type": "object", "properties": {f"p{i}": {"type": "string"} for i in range(50)}}
    assert trim_schema(ok)
    ok["properties"]["p50"] = {"type": "string"}
    with pytest.raises(ToolSchemaTooLarge):
        trim_schema(ok)


SCHEMA = {
    "type": "object",
    "required": ["query"],
    "properties": {
        "query": {"type": "string", "minLength": 2, "maxLength": 10},
        "limit": {"type": "integer", "minimum": 1, "maximum": 50},
        "kind": {"type": "string", "enum": ["page", "db"]},
        "tags": {"type": "array", "items": {"type": "string"}},
        "flag": {"type": "boolean"},
        "ratio": {"type": "number"},
        "any": {"type": ["string", "null"]},
    },
}


def test_valid_args_pass() -> None:
    args = {
        "query": "hello",
        "limit": 5,
        "kind": "page",
        "tags": ["a"],
        "flag": True,
        "ratio": 1.5,
        "any": None,
    }
    assert validate_args(SCHEMA, args) == []
    assert (
        validate_args(SCHEMA, {"query": "ok", "unknown": 1}) == []
    )  # extra keys are the server's business


def test_required_and_types() -> None:
    assert validate_args(SCHEMA, {}) == ["$.query: required"]
    assert validate_args(SCHEMA, {"query": 5}) == ["$.query: expected string"]
    assert validate_args(SCHEMA, {"query": "ok", "limit": "5"}) == ["$.limit: expected integer"]
    assert validate_args(SCHEMA, {"query": "ok", "limit": True}) == ["$.limit: expected integer"]
    assert validate_args(SCHEMA, {"query": "ok", "flag": 1}) == ["$.flag: expected boolean"]
    assert validate_args(SCHEMA, {"query": "ok", "any": 3}) == ["$.any: expected string or null"]
    assert validate_args(SCHEMA, ["x"]) == ["$: expected object"]


def test_bounds_and_enum_and_items() -> None:
    assert validate_args(SCHEMA, {"query": "a"}) == ["$.query: shorter than 2 characters"]
    assert validate_args(SCHEMA, {"query": "x" * 11}) == ["$.query: longer than 10 characters"]
    assert validate_args(SCHEMA, {"query": "ok", "limit": 0}) == ["$.limit: below the minimum 1"]
    assert validate_args(SCHEMA, {"query": "ok", "limit": 51}) == ["$.limit: above the maximum 50"]
    assert validate_args(SCHEMA, {"query": "ok", "kind": "other"}) == [
        "$.kind: not one of the allowed values"
    ]
    assert validate_args(SCHEMA, {"query": "ok", "tags": ["a", 2]}) == [
        "$.tags[1]: expected string"
    ]


def test_all_problems_are_listed_and_values_never_appear() -> None:
    secret = "TOP-SECRET-VALUE"
    problems = validate_args(
        SCHEMA, {"query": 123, "kind": secret, "limit": secret, "tags": [secret, 5]}
    )
    assert len(problems) >= 4
    assert all(secret not in p and "123" not in p for p in problems)


def test_a_missing_or_odd_schema_is_lenient() -> None:
    assert validate_args({}, {"a": 1}) == []
    assert validate_args({"type": "object", "properties": "bad", "required": "bad"}, {}) == []
