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
        "connector.tool.called", "connector.action.decided", "user.deleted", "connector.dlq",
    }  # fmt: skip
    for name, schema in schemas.items():
        if name == "user.deleted":
            assert schema.get("additionalProperties") is not False  # consumed leniently
        elif name == "connector.dlq":
            assert schema["additionalProperties"] is False  # our own parking format: no envelope
            assert {"original_topic", "payload_b64", "attempts"} <= set(schema["properties"])
        else:
            assert schema["additionalProperties"] is False  # produced strictly
            assert {"event_type", "schema_version", "event_id", "occurred_at", "producer"} <= set(
                schema["properties"]
            )


def test_the_public_contract_lists_the_gateway_routes_and_the_action_card_has_no_arguments() -> (
    None
):
    spec = json.loads((ROOT / "contracts" / "public-api.openapi.json").read_text(encoding="utf-8"))
    assert set(spec["paths"]) == {
        "/connectors/v1/apps", "/connectors/v1/connections", "/connectors/v1/connections/{connection_id}",
        "/connectors/v1/apps/{app_id}/connect", "/connectors/v1/connections/{connection_id}/reconnect",
        "/connectors/v1/actions/{action_id}", "/connectors/v1/actions/{action_id}/approve",
        "/connectors/v1/actions/{action_id}/deny",
    }  # fmt: skip
    card = spec["components"]["schemas"]["ActionOut"]["properties"]
    assert {
        "id",
        "status",
        "app_id",
        "app_name",
        "icon",
        "tool",
        "summary",
        "created_at",
        "expires_at",
    } <= set(card)
    assert {"result_url", "result_excerpt", "error_code", "decided_at"} <= set(card)
    assert not {"args", "arguments", "result", "params"} & set(
        card
    )  # the arguments never travel to the card
    app = spec["components"]["schemas"]["AppOut"]["properties"]
    assert {"description", "icon", "manage_url", "revoke_at_app"} <= set(app)


def test_the_internal_call_answers_ok_or_confirmation_required() -> None:
    spec = json.loads(
        (ROOT / "contracts" / "internal-api.openapi.json").read_text(encoding="utf-8")
    )
    schemas = spec["components"]["schemas"]
    assert {"status", "action_id", "app_id", "tool", "summary", "expires_at"} <= set(
        schemas["CallToolConfirm"]["properties"]
    )
    response = spec["paths"]["/internal/v1/tools/call"]["post"]["responses"]["200"]["content"][
        "application/json"
    ]["schema"]
    refs = {item["$ref"].rsplit("/", 1)[-1] for item in response["anyOf"]}
    assert refs == {"CallToolOk", "CallToolConfirm"}
