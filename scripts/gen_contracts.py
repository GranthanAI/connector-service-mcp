"""Write contracts/internal-api.openapi.json (the /internal/* routes and their models) and contracts/events.schema.json
(every produced and consumed event). `make contracts`; the contract test fails when the committed files are stale.

    uv run python scripts/gen_contracts.py            # write both files
    uv run python scripts/gen_contracts.py --check    # exit 1 when a file would change
"""

import json
import sys
from pathlib import Path
from typing import Any

from connector.api.internal.ping import router as ping_router
from connector.api.internal.tools import router as tools_router
from connector.api.internal.users import router as users_router
from connector.api.public.actions import router as actions_router
from connector.api.public.apps import router as apps_router
from connector.api.public.connect import router as connect_router
from connector.api.public.connections import router as connections_router
from connector.platform.kafka.schemas import event_json_schemas

ROOT = Path(__file__).resolve().parents[1]
CONTRACTS = ROOT / "contracts"


def internal_openapi() -> dict[str, Any]:
    from fastapi import FastAPI

    app = FastAPI(title="connector-service internal API", version="1")
    app.include_router(ping_router, prefix="/internal")
    app.include_router(tools_router, prefix="/internal/v1")
    app.include_router(users_router, prefix="/internal/v1")
    spec: dict[str, Any] = app.openapi()
    spec["paths"] = {p: v for p, v in spec["paths"].items() if p.startswith("/internal/")}
    return spec


def public_openapi() -> dict[str, Any]:
    """The /connectors/v1 routes the gateway forwards (what the frontend reads). The OAuth callback is not listed on purpose."""
    from fastapi import FastAPI

    app = FastAPI(title="connector-service public API (behind api-gateway)", version="1")
    for router in (apps_router, connections_router, connect_router, actions_router):
        app.include_router(router, prefix="/connectors/v1")
    spec: dict[str, Any] = app.openapi()
    spec["paths"] = {p: v for p, v in spec["paths"].items() if p.startswith("/connectors/v1/")}
    return spec


def render(obj: Any) -> str:
    return json.dumps(obj, indent=2, sort_keys=True, ensure_ascii=False) + "\n"


def expected() -> dict[str, str]:
    return {
        "internal-api.openapi.json": render(internal_openapi()),
        "public-api.openapi.json": render(public_openapi()),
        "events.schema.json": render(event_json_schemas()),
    }


def main(check: bool) -> int:
    CONTRACTS.mkdir(exist_ok=True)
    stale = []
    for name, text in expected().items():
        path = CONTRACTS / name
        if check:
            if not path.exists() or path.read_text(encoding="utf-8") != text:
                stale.append(name)
        else:
            path.write_text(text, encoding="utf-8", newline="\n")
            print(f"wrote contracts/{name}")
    if stale:
        print("stale contract files (run `make contracts`): " + ", ".join(stale))
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main("--check" in sys.argv))
