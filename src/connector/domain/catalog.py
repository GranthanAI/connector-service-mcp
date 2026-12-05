"""Catalogue types (LLD 4.1). Immutable; collections are read-only."""

import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from types import MappingProxyType
from typing import Any

from connector.domain.errors import AppNotSupported, CatalogError, ToolNotAllowed
from connector.domain.tool_names import ToolNameError, expose_name

APP_ID_RE = re.compile(r"^[a-z][a-z0-9]{1,19}$")


class Risk(StrEnum):
    READ = "read"
    WRITE = "write"


class AuthKind(StrEnum):
    OAUTH_STATIC = "oauth_static"
    OAUTH_DISCOVERY = "oauth_discovery"


class AdapterKind(StrEnum):
    REMOTE_MCP = "remote_mcp"
    NATIVE = "native"


@dataclass(frozen=True)
class ToolSpec:
    remote_name: str
    risk: Risk
    user_selectable: bool = False
    description: str | None = None  # overrides the server's
    when_to_use: str = ""
    when_not_to_use: str = ""
    user_description: str = ""  # short plain-language text for the UI
    summary_template: str | None = (
        None  # required when risk == WRITE; `{dotted.path.0.field}` of the arguments
    )
    # Arguments the service always sets on a write call, merged into the frozen arguments when the action is created, so
    # the user approves exactly what runs (Notion: allow_async false, so a page create finishes before it answers).
    forced_args: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class AppSpec:
    app_id: str
    name: str
    enabled: bool
    adapter: AdapterKind
    auth: AuthKind
    mcp_url: str | None
    allowed_hosts: frozenset[str]
    scopes: tuple[str, ...]
    authorize_url: str | None  # static only
    token_url: str | None  # static only
    revoke_kind: str | None  # "github_grant" | "rfc7009" | None
    tools: Mapping[str, ToolSpec]  # keyed by remote_name
    account_label_from: str | None = None
    api_base_url: str | None = None  # the app's REST API (account label, grant revoke)
    send_resource: bool = (
        True  # send resource=<mcp_url> (RFC 8707) on authorize and token requests (discovery apps)
    )
    authorize_extra_params: Mapping[str, str] = field(default_factory=dict)  # e.g. prompt=consent
    # Static, non-secret request headers for the app's MCP server (names X-MCP-*). A value of "{tools}" becomes the
    # comma-separated remote names of the app's read tools, so the header follows the catalogue.
    mcp_headers: Mapping[str, str] = field(default_factory=dict)
    # The same for the ONE approved write call (purpose "write"): `{tool}` becomes that write tool's remote name. An app
    # that has none sends mcp_headers unchanged. GitHub: X-MCP-Readonly false only here, never for listing or reads.
    mcp_write_headers: Mapping[str, str] = field(default_factory=dict)
    # What the Settings page shows (GET /apps): one short sentence, an icon key the frontend maps to a glyph, and where the
    # user removes the app's access themselves (None: the frontend says it in words).
    description: str = ""
    icon: str = ""
    manage_url: str | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "allowed_hosts", frozenset(self.allowed_hosts))
        object.__setattr__(self, "scopes", tuple(self.scopes))
        object.__setattr__(self, "tools", MappingProxyType(dict(self.tools)))
        object.__setattr__(
            self, "authorize_extra_params", MappingProxyType(dict(self.authorize_extra_params))
        )
        problems = self.problems()
        if problems:
            raise CatalogError(problems)

    def problems(self) -> list[str]:
        found: list[str] = []
        if not APP_ID_RE.match(self.app_id):
            found.append(f"app id {self.app_id!r} must match {APP_ID_RE.pattern}")
        for header, value in (*self.mcp_headers.items(), *self.mcp_write_headers.items()):
            if any(ord(ch) < 32 or ord(ch) == 127 for ch in value):
                found.append(
                    f"{self.app_id}: mcp header {header!r} has a control character in its value (header injection)"
                )
            if not MCP_HEADER.match(header):
                found.append(
                    f"{self.app_id}: mcp header {header!r} must match {MCP_HEADER.pattern}"
                )
        for key, tool in self.tools.items():
            if key != tool.remote_name:
                found.append(f"{self.app_id}: tool key {key!r} differs from its remote_name")
            if tool.risk is Risk.WRITE and not tool.summary_template:
                found.append(f"{self.app_id}.{key}: a write tool needs a summary_template")
        return found


@dataclass(frozen=True)
class Catalog:
    version: str
    apps: Mapping[str, AppSpec]
    _by_exposed: Mapping[str, tuple[str, str]] = field(
        init=False, default_factory=dict, repr=False, compare=False
    )

    def __post_init__(self) -> None:
        reverse: dict[str, tuple[str, str]] = {}
        problems: list[str] = []
        for app_id, app in self.apps.items():
            if app_id != app.app_id:
                problems.append(f"app key {app_id!r} differs from its app_id")
            for remote in app.tools:
                try:
                    exposed = expose_name(app_id, remote)
                except ToolNameError as exc:
                    problems.append(f"{app_id}.{remote}: {exc}")
                    continue
                if exposed in reverse:
                    problems.append(f"{app_id}.{remote}: exposed name {exposed!r} is already used")
                reverse[exposed] = (app_id, remote)
        if problems:
            raise CatalogError(problems)
        object.__setattr__(self, "apps", MappingProxyType(dict(self.apps)))
        object.__setattr__(self, "_by_exposed", MappingProxyType(reverse))

    @classmethod
    def build(cls, version: str, apps: Iterable[AppSpec]) -> "Catalog":
        return cls(version=version, apps={a.app_id: a for a in apps})

    def app(self, app_id: str) -> AppSpec:
        try:
            return self.apps[app_id]
        except KeyError:
            raise AppNotSupported(f"unknown app {app_id!r}") from None

    def split(self, exposed: str) -> tuple[str, str]:
        """(app_id, remote_name) from the reverse map, never by splitting the string."""
        try:
            return self._by_exposed[exposed]
        except KeyError:
            raise ToolNotAllowed("tool is not in the catalogue") from None

    def exposed_name(self, app_id: str, remote_name: str) -> str:
        return expose_name(app_id, remote_name)

    def exposed_names(self) -> frozenset[str]:
        return frozenset(self._by_exposed)


MCP_HEADER = re.compile(r"^X-MCP-[A-Za-z-]+$")


def mcp_request_headers(
    app: AppSpec, purpose: str = "read", tool: str | None = None
) -> dict[str, str]:
    """The app's static MCP headers for a session. purpose "read" (listing and every read call): `{tools}` becomes the
    app's read tools. purpose "write" (only the single approved write call): the write headers, `{tool}` = that tool;
    an app without write headers sends its normal ones."""
    read = ",".join(t.remote_name for t in app.tools.values() if t.risk is Risk.READ)
    if purpose == "write" and app.mcp_write_headers:
        return {
            name: value.replace("{tool}", tool or "")
            for name, value in app.mcp_write_headers.items()
        }
    return {name: value.replace("{tools}", read) for name, value in app.mcp_headers.items()}


def revokes_at_app(app: AppSpec) -> bool:
    """True when disconnecting also revokes the grant at the app. False (`revoke_kind: none`): the app has no
    revocation endpoint, so the user must remove GranthanAI in the app's own settings."""
    return app.revoke_kind not in (None, "none")
