"""`.env.example` lists every connector's OAuth client env vars (generated), and stays in sync with connectors/."""

from scripts.gen_env_example import main, section

from connector.connectors.loader import load_catalog
from tests.support.containers import ROOT


def test_the_generated_section_is_current() -> None:
    assert main(["--check"]) == 0


def test_every_connector_has_its_two_env_vars_listed() -> None:
    text = (ROOT / ".env.example").read_text(encoding="utf-8")
    for app in load_catalog(ROOT / "connectors").apps.values():
        assert f"\n{app.client_id_env}=" in text and f"\n{app.client_secret_env}=" in text
    assert section() in text.replace("\r\n", "\n")
