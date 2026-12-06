"""Tool schemas (LLD 4.5): `trim_schema` shrinks a server's JSON Schema for the planner, and `validate_args` checks
arguments against the small subset of JSON Schema that catches planner mistakes. The app's server still validates
in full.

Messages from `validate_args` never contain values from the arguments, so they are safe to log.
"""

import copy
from typing import Any

from connector.platform.errors import ToolSchemaTooLarge

MAX_DEPTH = 8
MAX_PROPERTIES = 50
_SCHEMA_MAPS = ("properties", "patternProperties")
_SCHEMA_LISTS = ("anyOf", "oneOf", "allOf")


def trim_schema(schema: dict[str, Any], max_desc: int = 200) -> dict[str, Any]:
    """A copy of `schema` with local `$ref`s inlined, `description` cut to `max_desc` characters and `examples`
    dropped. Raises ToolSchemaTooLarge when nested deeper than 8 levels, when one object has more than 50
    properties, or when a `$ref` is circular or not local."""
    root = copy.deepcopy(schema)
    result = _trim(root, root, 1, max_desc, ())
    for key in ("$defs", "definitions"):
        result.pop(key, None)
    return result  # type: ignore[no-any-return]


def _resolve(ref: str, root: dict[str, Any]) -> Any:
    if not ref.startswith("#/"):
        raise ToolSchemaTooLarge("only local $ref values are supported")
    node: Any = root
    for part in ref[2:].split("/"):
        part = part.replace("~1", "/").replace("~0", "~")
        if not isinstance(node, dict) or part not in node:
            raise ToolSchemaTooLarge("unresolvable $ref")
        node = node[part]
    return node


def _trim(node: Any, root: dict[str, Any], depth: int, max_desc: int, refs: tuple[str, ...]) -> Any:
    if not isinstance(node, dict):
        return node
    if depth > MAX_DEPTH:
        raise ToolSchemaTooLarge("schema is nested too deeply")
    if "$ref" in node and isinstance(node["$ref"], str):
        ref = node["$ref"]
        if ref in refs:
            raise ToolSchemaTooLarge("circular $ref")
        target = _resolve(ref, root)
        merged = {**copy.deepcopy(target), **{k: v for k, v in node.items() if k != "$ref"}}
        return _trim(merged, root, depth, max_desc, (*refs, ref))

    out: dict[str, Any] = {}
    for key, value in node.items():
        if key == "examples":
            continue
        if key == "description" and isinstance(value, str):
            out[key] = value[:max_desc]
        elif key in _SCHEMA_MAPS and isinstance(value, dict):
            if len(value) > MAX_PROPERTIES:
                raise ToolSchemaTooLarge("an object has too many properties")
            out[key] = {k: _trim(v, root, depth + 1, max_desc, refs) for k, v in value.items()}
        elif key in _SCHEMA_LISTS and isinstance(value, list):
            out[key] = [_trim(v, root, depth + 1, max_desc, refs) for v in value]
        elif key == "items":
            if isinstance(value, list):
                out[key] = [_trim(v, root, depth + 1, max_desc, refs) for v in value]
            else:
                out[key] = _trim(value, root, depth + 1, max_desc, refs)
        elif key in ("additionalProperties", "not") and isinstance(value, dict):
            out[key] = _trim(value, root, depth + 1, max_desc, refs)
        else:
            out[key] = value
    return out


def _is_type(value: Any, name: str) -> bool:
    if name == "string":
        return isinstance(value, str)
    if name == "boolean":
        return isinstance(value, bool)
    if name == "integer":
        return (isinstance(value, int) and not isinstance(value, bool)) or (
            isinstance(value, float) and value.is_integer()
        )
    if name == "number":
        return isinstance(value, int | float) and not isinstance(value, bool)
    if name == "array":
        return isinstance(value, list)
    if name == "object":
        return isinstance(value, dict)
    if name == "null":
        return value is None
    return True  # an unknown type name is not something we can check


def validate_args(schema: dict[str, Any], args: Any) -> list[str]:
    """Problems found, as plain messages like `$.query: expected string`. Empty list = fine.
    Covers type, required, enum, properties, items, minLength/maxLength, minimum/maximum."""
    problems: list[str] = []
    _validate(schema, args, "$", problems, 0)
    return problems


def _validate(schema: Any, value: Any, path: str, problems: list[str], depth: int) -> None:
    if not isinstance(schema, dict) or depth > 32:
        return
    declared = schema.get("type")
    if declared is not None:
        names = declared if isinstance(declared, list) else [declared]
        if not any(_is_type(value, n) for n in names if isinstance(n, str)):
            problems.append(f"{path}: expected {' or '.join(str(n) for n in names)}")
            return
    if "enum" in schema and isinstance(schema["enum"], list) and value not in schema["enum"]:
        problems.append(f"{path}: not one of the allowed values")

    if isinstance(value, str):
        if isinstance(schema.get("minLength"), int) and len(value) < schema["minLength"]:
            problems.append(f"{path}: shorter than {schema['minLength']} characters")
        if isinstance(schema.get("maxLength"), int) and len(value) > schema["maxLength"]:
            problems.append(f"{path}: longer than {schema['maxLength']} characters")
    elif isinstance(value, int | float) and not isinstance(value, bool):
        if isinstance(schema.get("minimum"), int | float) and value < schema["minimum"]:
            problems.append(f"{path}: below the minimum {schema['minimum']}")
        if isinstance(schema.get("maximum"), int | float) and value > schema["maximum"]:
            problems.append(f"{path}: above the maximum {schema['maximum']}")
    elif isinstance(value, dict):
        required = schema.get("required")
        for name in required if isinstance(required, list) else []:
            if isinstance(name, str) and name not in value:
                problems.append(f"{path}.{name}: required")
        props = schema.get("properties")
        if isinstance(props, dict):
            for name, sub in props.items():
                if name in value:
                    _validate(sub, value[name], f"{path}.{name}", problems, depth + 1)
    elif isinstance(value, list):
        items = schema.get("items")
        if isinstance(items, dict):
            for i, item in enumerate(value):
                _validate(items, item, f"{path}[{i}]", problems, depth + 1)
