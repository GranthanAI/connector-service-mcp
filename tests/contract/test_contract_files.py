"""The committed contracts/ files equal what the code generates today (run `make contracts` and commit)."""

import json
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def test_committed_contracts_are_current() -> None:
    result = subprocess.run(
        [sys.executable, "-I", str(ROOT / "scripts" / "gen_contracts.py"), "--check"],
        cwd=ROOT,
        env={
            "PYTHONPATH": str(ROOT / "src"),
            "SYSTEMROOT": __import__("os").environ.get("SYSTEMROOT", ""),
        },
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stdout + result.stderr


def test_the_internal_contract_lists_only_internal_routes() -> None:
    spec = json.loads(
        (ROOT / "contracts" / "internal-api.openapi.json").read_text(encoding="utf-8")
    )
    assert set(spec["paths"]) == {
        "/internal/ping", "/internal/v1/tools/list", "/internal/v1/tools/call",
        "/internal/v1/users/{user_id}/summary",
    }  # fmt: skip
    assert "PingOut" in spec["components"]["schemas"]


def test_the_events_contract_covers_every_produced_and_consumed_event() -> None:
    schemas = json.loads((ROOT / "contracts" / "events.schema.json").read_text(encoding="utf-8"))
    assert set(schemas) == {
        "connector.connected", "connector.disconnected", "connector.needs_reauth",
        "connector.tool.called", "connector.action.decided", "user.deleted",
    }  # fmt: skip
    for name, schema in schemas.items():
        if name == "user.deleted":
            assert schema.get("additionalProperties") is not False  # consumed leniently
        else:
            assert schema["additionalProperties"] is False  # produced strictly
            assert {"event_type", "schema_version", "event_id", "occurred_at", "producer"} <= set(
                schema["properties"]
            )
