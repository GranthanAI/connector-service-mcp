"""The one place the four strategy registries are put together.

Each registry module (auth_kinds, account_sources, revoke_kinds, adapters) holds a dict of name -> class. This module
builds the instances once per process from the shared outbound HTTP client (every class is built with it).
Unknown names are caught when connector.yaml is loaded (loader.py), so a typo stops the service at start.
"""

from dataclasses import dataclass
from typing import Any

from connector.connectors import account_sources, adapters, auth_kinds, revoke_kinds
from connector.connectors.domain import Catalog
from connector.platform.http.outbound import OutboundHttp
from connector.platform.ports import AccountInfo, AuthStrategy, ConnectorAdapter, RevokeStrategy


@dataclass(frozen=True)
class Registry:
    auth_kinds: dict[str, AuthStrategy]
    account_sources: dict[str, AccountInfo]
    revokers: dict[str, RevokeStrategy]


def build_registry(outbound: OutboundHttp) -> Registry:
    return Registry(
        auth_kinds={name: cls(outbound) for name, cls in auth_kinds.DICT.items()},
        account_sources={name: cls(outbound) for name, cls in account_sources.DICT.items()},
        revokers={name: cls(outbound) for name, cls in revoke_kinds.DICT.items()},
    )


def build_adapters(catalog: Catalog, outbound: OutboundHttp) -> dict[str, ConnectorAdapter]:
    """One adapter instance per distinct `mcp.adapter` value used by the catalogue, keyed by that value."""
    built: dict[str, Any] = {}
    for app in catalog.apps.values():
        if app.adapter not in built:
            built[app.adapter] = adapters.resolve(app.adapter).build(outbound)
    return built
