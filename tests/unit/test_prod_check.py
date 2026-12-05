"""scripts/prod_check.py: the production-shaped example passes, the development example is refused, no value is ever printed."""

from pathlib import Path

import pytest
from scripts.prod_check import check, main, read_env

ROOT = Path(__file__).resolve().parents[2]


def test_the_production_shaped_example_passes_the_guard() -> None:
    assert check(read_env(ROOT / "deploy" / "connector.env.example")) == []


def test_the_development_example_is_refused_and_names_what_is_wrong() -> None:
    problems = check(read_env(ROOT / ".env.example"))
    text = " ".join(problems)
    for name in (
        "DATABASE_URL",
        "CONNECTOR_ENCRYPTION_KEYS",
        "GATEWAY_SHARED_SECRET",
        "INTERNAL_SERVICE_TOKENS",
        "FRONTEND_URL",
        "CONN_BILLING_TOKEN",
    ):
        assert name in text, name


def test_one_bad_value_in_an_otherwise_good_file_is_the_only_problem() -> None:
    values = read_env(ROOT / "deploy" / "connector.env.example")
    values["OAUTH_CALLBACK_URL"] = "https://abc.ngrok-free.app/api/v1/connectors/oauth/callback"
    assert len(check(values)) >= 1 and all(
        "OAUTH_CALLBACK_URL" in p or "same host" in p for p in check(values)
    )


def test_main_prints_names_never_values(capsys: pytest.CaptureFixture[str], tmp_path: Path) -> None:
    f = tmp_path / "x.env"
    f.write_text(
        "ENV=prod\nDATABASE_URL=postgresql+asyncpg://u:SUPER-SECRET-PASSWORD@h/db\nGATEWAY_SHARED_SECRET=short-secret-value\n",
        encoding="utf-8",
    )
    assert main([str(f)]) == 1
    out = capsys.readouterr().out
    assert (
        "REFUSE" in out and "SUPER-SECRET-PASSWORD" not in out and "short-secret-value" not in out
    )
    assert main([str(tmp_path / "missing.env")]) == 2
