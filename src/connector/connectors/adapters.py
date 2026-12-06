"""Tool adapters: `mcp.adapter` in connector.yaml. A new adapter is one class with a `build(outbound)` classmethod and
the ConnectorAdapter methods (platform/ports.py), plus one line in DICT.

remote_mcp                    a remote MCP server over HTTP (tools/adapters/mcp/remote_adapter.py)
native:<module>:<Class>       an adapter of your own, imported by name: `native:my_pkg.my_module:MyAdapter`. The
                              class needs `build(outbound) -> adapter`. No registration is needed.
"""

import importlib
from typing import Any

from connector.tools.adapters.mcp.remote_adapter import RemoteMcpAdapter

DICT: dict[str, Any] = {"remote_mcp": RemoteMcpAdapter}
NATIVE_PREFIX = "native:"


def resolve(spec: str) -> Any:
    """The adapter class for a connector.yaml `mcp.adapter`. ValueError names what is wrong."""
    if spec in DICT:
        return DICT[spec]
    if not spec.startswith(NATIVE_PREFIX):
        raise ValueError(
            f"unknown adapter {spec!r} (known: {', '.join(DICT)}, native:<module>:<Class>)"
        )
    _, _, rest = spec.partition(":")
    module_name, _, class_name = rest.partition(":")
    if not module_name or not class_name:
        raise ValueError(f"adapter {spec!r} must look like native:<module>:<Class>")
    try:
        module = importlib.import_module(module_name)
        cls = getattr(module, class_name)
    except (ImportError, AttributeError) as exc:
        raise ValueError(f"adapter {spec!r} cannot be imported ({type(exc).__name__})") from None
    if not callable(getattr(cls, "build", None)):
        raise ValueError(f"adapter {spec!r} has no build(outbound) classmethod")
    return cls
