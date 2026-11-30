"""Exposed tool names: `{app_id}__{remote_name}`, at most 64 characters (LLD 4.5)."""

import re

NAME_RE = re.compile(r"^[a-z0-9_-]{3,64}$")
MAX_LEN = 64
_UNSAFE = re.compile(r"[^a-z0-9_-]")


class ToolNameError(ValueError):
    """The exposed name is too long or malformed. The catalogue loader turns this into a start-up failure."""


def expose_name(app_id: str, remote_name: str) -> str:
    """Lower-cased, characters outside [a-z0-9_-] replaced with `_`. Raises ToolNameError when longer than 64."""
    name = _UNSAFE.sub("_", f"{app_id}__{remote_name}".lower())
    if len(name) > MAX_LEN:
        raise ToolNameError(f"exposed tool name is {len(name)} characters (max {MAX_LEN})")
    if not NAME_RE.match(name):
        raise ToolNameError("exposed tool name is malformed")
    return name
