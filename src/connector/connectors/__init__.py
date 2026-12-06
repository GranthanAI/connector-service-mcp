"""The app registry in code: how a connectors/<id>/ folder becomes an app (docs/ARCHITECTURE.md).

manifest.py        reads the folders (connector.yaml + tools.md) and hashes them into the catalogue version
loader.py          validates a folder against connectors/connector.schema.json and builds domain.Catalog
auth_kinds.py      sign-in kinds       (connector.yaml `auth.kind`)
account_sources.py account lookups     (`account.from`)
revoke_kinds.py    grant revocations   (`revoke.kind`)
adapters.py        tool adapters       (`mcp.adapter`)
registry.py        the one place that builds the four registries

Adding an app needs none of this: copy connectors/_template/. Touch these modules only for a brand-new KIND of
sign-in, account lookup, revoke or adapter. This package stays import-light on purpose: platform/settings.py reads it.
"""
