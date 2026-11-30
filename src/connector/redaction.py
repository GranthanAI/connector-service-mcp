"""Log and Sentry processors that strip secrets (LLD section 14).

Pure Python. Keys that look like secrets are replaced, and bearer strings are masked wherever they appear.
"""

import re
from collections.abc import Mapping, MutableMapping
from typing import Any

REDACTED = "[redacted]"
SENSITIVE_KEY = re.compile(
    r"token|secret|code|authorization|cookie|password|args|content", re.IGNORECASE
)
# Keys that contain a sensitive word but are safe and useful in logs.
SAFE_KEYS = frozenset({"error_code", "status_code", "grpc_code", "content_type", "content_length"})
BEARER = re.compile(r"(?i)\bbearer\s+[A-Za-z0-9._~+/=\-]+")


def is_sensitive_key(key: object) -> bool:
    name = str(key)
    return name.lower() not in SAFE_KEYS and SENSITIVE_KEY.search(name) is not None


def redact(value: Any) -> Any:
    """A copy of `value` with sensitive keys blanked and bearer strings masked."""
    if isinstance(value, Mapping):
        return {k: REDACTED if is_sensitive_key(k) else redact(v) for k, v in value.items()}
    if isinstance(value, list | tuple):
        return [redact(v) for v in value]
    if isinstance(value, str):
        return BEARER.sub("Bearer " + REDACTED, value)
    return value


def structlog_processor(_: Any, __: str, event_dict: MutableMapping[str, Any]) -> Mapping[str, Any]:
    result: dict[str, Any] = redact(dict(event_dict))
    return result


def sentry_before_send(event: dict[str, Any], hint: Any) -> dict[str, Any] | None:
    result: dict[str, Any] = redact(event)
    return result
