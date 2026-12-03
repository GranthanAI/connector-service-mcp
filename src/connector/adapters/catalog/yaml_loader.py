"""Catalogue loader (LLD 6.1): YAML + JSON Schema -> domain.Catalog.

Order: schema check -> build domain objects -> expose_name for every tool and unique exposed names ->
allowed_hosts cover mcp_url / authorize_url / token_url -> apply CONNECTOR_DISABLED_APPS.
Any problem raises CatalogError listing every problem, so a bad catalogue never boots.
"""

import json
from collections.abc import Collection
from dataclasses import replace
from pathlib import Path
from typing import Any

import yaml
from jsonschema import Draft202012Validator

from connector.domain.catalog import AdapterKind, AppSpec, AuthKind, Catalog, Risk, ToolSpec
from connector.domain.errors import CatalogError
from connector.domain.oauth import host_allowed

DEFAULT_SCHEMA = Path(__file__).resolve().parents[4] / "config" / "catalog.schema.json"


def load_catalog(
    path: str | Path,
    disabled: Collection[str] = (),
    schema_path: str | Path | None = None,
) -> Catalog:
    problems: list[str] = []
    try:
        raw = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
    except OSError as exc:
        raise CatalogError(f"cannot read the catalogue: {type(exc).__name__}") from None
    except yaml.YAMLError:
        raise CatalogError("the catalogue is not valid YAML") from None
    try:
        schema = json.loads(Path(schema_path or DEFAULT_SCHEMA).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        raise CatalogError("cannot read config/catalog.schema.json") from None

    validator = Draft202012Validator(schema)
    for err in sorted(validator.iter_errors(raw), key=lambda e: [str(p) for p in e.absolute_path]):
        where = "/".join(str(p) for p in err.absolute_path) or "(top)"
        problems.append(f"schema: {where}: {err.message}")
    if problems:
        raise CatalogError(problems)

    apps: list[AppSpec] = []
    for app_id, body in raw["apps"].items():
        try:
            apps.append(_build_app(app_id, body))
        except CatalogError as exc:
            problems.extend(exc.problems)
        problems.extend(_host_problems(app_id, body))

    catalog: Catalog | None = None
    if not problems:
        try:
            catalog = Catalog.build(str(raw["catalog_version"]), apps)
        except CatalogError as exc:
            problems.extend(exc.problems)

    unknown = sorted(set(disabled) - set(raw["apps"]))
    if unknown:
        problems.append(f"CONNECTOR_DISABLED_APPS names unknown apps: {', '.join(unknown)}")
    if problems or catalog is None:
        raise CatalogError(problems)

    if disabled:
        off = frozenset(disabled)
        catalog = Catalog.build(
            catalog.version,
            [replace(a, enabled=False) if a.app_id in off else a for a in catalog.apps.values()],
        )
    return catalog


def _build_app(app_id: str, body: dict[str, Any]) -> AppSpec:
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
        for name, t in body["tools"].items()
    }
    return AppSpec(
        app_id=app_id,
        name=body["name"],
        enabled=bool(body.get("enabled", True)),
        adapter=AdapterKind(body["adapter"]),
        auth=AuthKind(body["auth"]),
        mcp_url=body.get("mcp_url"),
        allowed_hosts=frozenset(body["allowed_hosts"]),
        scopes=tuple(body.get("scopes", ())),
        authorize_url=body.get("authorize_url"),
        token_url=body.get("token_url"),
        revoke_kind=body.get("revoke_kind"),
        tools=tools,
        account_label_from=body.get("account_label_from"),
        api_base_url=body.get("api_base_url"),
        send_resource=bool(body.get("send_resource", True)),
        authorize_extra_params=body.get("authorize_extra_params", {}),
        mcp_headers=body.get("mcp_headers", {}),
        mcp_write_headers=body.get("mcp_write_headers", {}),
        description=body.get("description", ""),
        icon=body.get("icon", ""),
        manage_url=body.get("manage_url"),
    )


def _host_problems(app_id: str, body: dict[str, Any]) -> list[str]:
    allowed = frozenset(body["allowed_hosts"])
    return [
        f"{app_id}: {field} is not covered by allowed_hosts"
        for field in ("mcp_url", "authorize_url", "token_url", "api_base_url")
        if body.get(field) and not host_allowed(body[field], allowed)
    ]
