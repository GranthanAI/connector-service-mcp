"""Connector loader (LLD 6.1): connectors/<id>/ folders -> domain.Catalog.

Order per folder: read connector.yaml and tools.md -> merge the tool text -> schema check (connectors/connector.schema.json)
-> kind names exist in the registries -> build the domain objects -> allowed_hosts cover every URL.
Then: tool names are unique once exposed, CONNECTOR_DISABLED_APPS names known apps, the catalogue version is the hash of
the folders. Any problem raises CatalogError listing every problem; each one starts with the file (and field), so a bad
connector never boots and the message says where to look.
"""

import json
from collections.abc import Collection
from dataclasses import replace
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

from jsonschema import Draft202012Validator

from connector.connectors import account_sources, adapters, auth_kinds, revoke_kinds
from connector.connectors.domain import AccountSpec, AppSpec, Catalog, Risk, ToolSpec
from connector.connectors.manifest import (
    TEXT_FIELDS,
    RawConnector,
    catalog_hash,
    default_env_names,
    read_connectors,
)
from connector.oauth.domain.oauth import host_allowed
from connector.platform.errors import CatalogError

DEFAULT_SCHEMA = Path(__file__).resolve().parents[3] / "connectors" / "connector.schema.json"
URL_FIELDS = (
    ("mcp.url", ("mcp", "url")),
    ("auth.authorize_url", ("auth", "authorize_url")),
    ("auth.token_url", ("auth", "token_url")),
    ("account.url", ("account", "url")),
    ("revoke.url", ("revoke", "url")),
)


def load_catalog(
    path: str | Path,
    disabled: Collection[str] = (),
    schema_path: str | Path | None = None,
    *,
    allow_loopback_http: bool = False,
) -> Catalog:
    """`allow_loopback_http` exists only so tests can describe a connector whose servers are fakes on
    http://127.0.0.1:<port> (the same switch OutboundHttp has); the service never sets it."""
    root = Path(path)
    try:
        schema = json.loads(Path(schema_path or DEFAULT_SCHEMA).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        raise CatalogError("cannot read connectors/connector.schema.json") from None
    if allow_loopback_http:
        schema["$defs"]["url"]["pattern"] = "^https?://[^\\s]+$"
    validator = Draft202012Validator(schema)

    raws, problems = read_connectors(root)
    apps: list[AppSpec] = []
    for raw in raws:
        found = _problems_of(raw, validator, allow_loopback_http)
        if not found:
            try:
                apps.append(_build_app(raw))
            except CatalogError as exc:
                found = [f"{raw.label}: {p}" for p in exc.problems]
        problems.extend(found)

    unknown = sorted(set(disabled) - {a.app_id for a in apps} - {r.folder.name for r in raws})
    if unknown:
        problems.append(f"CONNECTOR_DISABLED_APPS names unknown apps: {', '.join(unknown)}")
    if problems:
        raise CatalogError(problems)
    catalog = Catalog.build(catalog_hash(root), apps)
    if disabled:
        off = frozenset(disabled)
        catalog = Catalog.build(
            catalog.version,
            [replace(a, enabled=False) if a.app_id in off else a for a in catalog.apps.values()],
        )
    return catalog


def _merged(raw: RawConnector) -> Any:
    """The yaml with the tools.md text put into each tool (a copy; the raw document is not changed)."""
    doc = raw.doc
    if not isinstance(doc, dict) or not isinstance(doc.get("tools"), dict):
        return doc
    tools = {
        name: ({**body, **raw.tools_text.get(name, {})} if isinstance(body, dict) else body)
        for name, body in doc["tools"].items()
    }
    return {**doc, "tools": tools}


def _problems_of(
    raw: RawConnector, validator: Draft202012Validator, loopback: bool = False
) -> list[str]:
    doc = _merged(raw)
    found: list[str] = []
    for err in sorted(validator.iter_errors(doc), key=lambda e: [str(p) for p in e.absolute_path]):
        path = [str(p) for p in err.absolute_path]
        in_md = (
            len(path) == 3
            and path[0] == "tools"
            and path[2] in TEXT_FIELDS
            and path[2] in raw.tools_text.get(path[1], {})
        )
        where = ".".join(path) or "(top)"
        found.append(f"{raw.tools_label if in_md else raw.label}: {where}: {err.message[:160]}")
    if isinstance(doc, dict) and isinstance(doc.get("tools"), dict):
        for name in sorted(set(raw.tools_text) - set(doc["tools"])):
            found.append(
                f"{raw.tools_label}: ## {name}: no such tool under `tools:` in {raw.label}"
            )
    if found:
        return found
    if doc["id"] != raw.folder.name:
        found.append(
            f"{raw.label}: id: {doc['id']!r} must equal the folder name {raw.folder.name!r}"
        )
    found.extend(_kind_problems(raw, doc))
    allowed = frozenset(doc["mcp"]["allowed_hosts"])
    for label, keys in URL_FIELDS:
        value = _dig(doc, keys)
        if (
            value
            and not host_allowed(value, allowed)
            and not (loopback and _loopback_ok(value, allowed))
        ):
            found.append(f"{raw.label}: {label}: host is not covered by mcp.allowed_hosts")
    return found


def _loopback_ok(url: str, allowed: frozenset[str]) -> bool:
    parts = urlsplit(url)
    return parts.scheme == "http" and parts.hostname == "127.0.0.1" and "127.0.0.1" in allowed


def _dig(doc: dict[str, Any], keys: tuple[str, ...]) -> Any:
    for key in keys:
        if not isinstance(doc, dict):
            return None
        doc = doc.get(key)  # type: ignore[assignment]
    return doc


def _kind_problems(raw: RawConnector, doc: dict[str, Any]) -> list[str]:
    found: list[str] = []
    auth = doc["auth"]
    kind = auth_kinds.DICT.get(auth["kind"])
    if kind is None:
        found.append(
            f"{raw.label}: auth.kind: unknown {auth['kind']!r} (known: {', '.join(auth_kinds.DICT)})"
        )
    else:
        for name in kind.required_fields:
            if name not in auth:
                found.append(f"{raw.label}: auth.{name}: required for auth.kind {auth['kind']!r}")
    account = doc.get("account")
    if account is not None:
        source = account_sources.DICT.get(account["from"])
        if source is None:
            found.append(
                f"{raw.label}: account.from: unknown {account['from']!r} (known: {', '.join(account_sources.DICT)})"
            )
        elif source.requires_url:
            for name in ("url", "label"):
                if name not in account:
                    found.append(
                        f"{raw.label}: account.{name}: required for account.from {account['from']!r}"
                    )
    revoke = doc.get("revoke")
    if revoke is not None:
        if revoke["kind"] not in revoke_kinds.KNOWN:
            found.append(
                f"{raw.label}: revoke.kind: unknown {revoke['kind']!r} (known: {', '.join(revoke_kinds.KNOWN)})"
            )
        elif (
            revoke["kind"] in revoke_kinds.DICT
            and revoke_kinds.DICT[revoke["kind"]].requires_url
            and "url" not in revoke
        ):
            found.append(f"{raw.label}: revoke.url: required for revoke.kind {revoke['kind']!r}")
    try:
        adapters.resolve(doc["mcp"]["adapter"])
    except ValueError as exc:
        found.append(f"{raw.label}: mcp.adapter: {exc}")
    return found


def _build_app(raw: RawConnector) -> AppSpec:
    doc = _merged(raw)
    auth, mcp = doc["auth"], doc["mcp"]
    account, revoke = doc.get("account"), doc.get("revoke") or {}
    tools = {
        name: ToolSpec(
            remote_name=name,
            risk=Risk(t["risk"]),
            user_selectable=bool(t.get("user_selectable", False)),
            description=t.get("description"),
            when_to_use=t.get("when_to_use", ""),
            when_not_to_use=t.get("when_not_to_use", ""),
            user_description=t.get("user_description", ""),
            summary_template=t.get("summary_template"),
            forced_args=t.get("forced_args", {}),
        )
        for name, t in doc["tools"].items()
    }
    id_env, secret_env = default_env_names(doc["id"])
    send_resource = auth.get("send_resource")
    if send_resource is None:
        send_resource = auth_kinds.DICT[auth["kind"]].default_send_resource
    account_spec = (
        AccountSpec(
            source=account["from"],
            url=account.get("url"),
            headers=account.get("headers", {}),
            **{k: account[k] for k in ("label", "ref") if k in account},
        )
        if account is not None
        else AccountSpec()
    )
    if account is not None and account["from"] == "http_get" and "ref" not in account:
        account_spec = replace(account_spec, ref="")
    return AppSpec(
        app_id=doc["id"],
        name=doc["name"],
        enabled=bool(doc.get("enabled", True)),
        adapter=mcp["adapter"],
        auth=auth["kind"],
        mcp_url=mcp.get("url"),
        allowed_hosts=frozenset(mcp["allowed_hosts"]),
        scopes=tuple(auth.get("scopes", ())),
        authorize_url=auth.get("authorize_url"),
        token_url=auth.get("token_url"),
        revoke_kind=revoke.get("kind", "none"),
        revoke_url=revoke.get("url"),
        revoke_headers=revoke.get("headers", {}),
        tools=tools,
        account=account_spec,
        client_id_env=auth.get("client_id_env", id_env),
        client_secret_env=auth.get("client_secret_env", secret_env),
        send_resource=bool(send_resource),
        authorize_extra_params=auth.get("extra_params", {}),
        mcp_headers=mcp.get("headers", {}),
        mcp_write_headers=mcp.get("write_headers", {}),
        description=doc.get("description", ""),
        icon=doc.get("icon", ""),
        manage_url=doc.get("manage_url"),
    )
