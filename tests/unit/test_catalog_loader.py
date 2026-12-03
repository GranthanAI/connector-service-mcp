import copy
from pathlib import Path
from typing import Any

import pytest
import yaml

from connector.adapters.catalog.yaml_loader import load_catalog
from connector.domain.catalog import AuthKind, Risk
from connector.domain.errors import CatalogError

ROOT = Path(__file__).resolve().parents[2]
REAL = ROOT / "config" / "catalog.yaml"


def raw() -> dict[str, Any]:
    return copy.deepcopy(yaml.safe_load(REAL.read_text(encoding="utf-8")))


def write(tmp_path: Path, data: Any) -> Path:
    path = tmp_path / "catalog.yaml"
    path.write_text(yaml.safe_dump(data) if not isinstance(data, str) else data, encoding="utf-8")
    return path


def problems_of(tmp_path: Path, data: Any, **kw: Any) -> list[str]:
    with pytest.raises(CatalogError) as err:
        load_catalog(write(tmp_path, data), **kw)
    return err.value.problems


def test_the_real_catalogue_loads() -> None:
    cat = load_catalog(REAL)
    assert cat.version == "2026-12-04-v5"
    assert set(cat.apps) == {"github", "notion"}
    github, notion = cat.app("github"), cat.app("notion")
    assert github.auth is AuthKind.OAUTH_STATIC and notion.auth is AuthKind.OAUTH_DISCOVERY
    assert github.scopes == ("read:user", "repo")
    assert cat.split("notion__notion-search") == ("notion", "notion-search")
    assert cat.split("github__create_issue") == ("github", "create_issue")
    reads = [t for a in cat.apps.values() for t in a.tools.values() if t.risk is Risk.READ]
    writes = [t for a in cat.apps.values() for t in a.tools.values() if t.risk is Risk.WRITE]
    assert all(t.when_to_use for t in reads)
    assert writes and all(t.summary_template for t in writes)
    selectable = {
        t.remote_name for a in cat.apps.values() for t in a.tools.values() if t.user_selectable
    }
    assert selectable == {"notion-search", "search_repositories"}
    assert all(a.enabled for a in cat.apps.values())


def test_a_too_long_exposed_name_fails(tmp_path: Path) -> None:
    data = raw()
    data["apps"]["github"]["tools"]["x" * 70] = {"risk": "read"}
    found = problems_of(tmp_path, data)
    assert any("max 64" in p for p in found)


def test_a_host_outside_allowed_hosts_fails(tmp_path: Path) -> None:
    data = raw()
    data["apps"]["github"]["mcp_url"] = "https://evil.example.com/mcp"
    data["apps"]["github"]["token_url"] = "https://github.com.evil.io/token"
    found = problems_of(tmp_path, data)
    assert "github: mcp_url is not covered by allowed_hosts" in found
    assert "github: token_url is not covered by allowed_hosts" in found
    assert not any("authorize_url" in p for p in found)


def test_a_non_https_url_fails(tmp_path: Path) -> None:
    data = raw()
    data["apps"]["notion"]["mcp_url"] = "http://mcp.notion.com/mcp"
    assert problems_of(tmp_path, data)


def test_a_write_tool_without_a_template_fails(tmp_path: Path) -> None:
    data = raw()
    del data["apps"]["github"]["tools"]["create_issue"]["summary_template"]
    found = problems_of(tmp_path, data)
    assert any("create_issue" in p and "summary_template" in p for p in found)


def test_two_tools_that_expose_the_same_name_fail(tmp_path: Path) -> None:
    data = raw()
    data["apps"]["github"]["tools"]["a.b"] = {"risk": "read"}
    data["apps"]["github"]["tools"]["a_b"] = {"risk": "read"}
    found = problems_of(tmp_path, data)
    assert any("already used" in p for p in found)


def test_schema_problems_are_all_listed(tmp_path: Path) -> None:
    data = raw()
    data["apps"]["github"]["auth"] = "password"
    data["apps"]["notion"].pop("mcp_url")
    data["apps"]["BadId"] = data["apps"]["notion"]
    found = problems_of(tmp_path, data)
    assert len(found) >= 3
    assert all(p.startswith("schema:") for p in found)


def test_static_oauth_needs_its_urls(tmp_path: Path) -> None:
    data = raw()
    del data["apps"]["github"]["token_url"]
    assert problems_of(tmp_path, data)


def test_unknown_keys_are_refused(tmp_path: Path) -> None:
    data = raw()
    data["apps"]["github"]["surprise"] = 1
    data["apps"]["github"]["tools"]["get_issue"]["riskk"] = "read"
    assert len(problems_of(tmp_path, data)) >= 2


def test_missing_and_broken_files(tmp_path: Path) -> None:
    with pytest.raises(CatalogError):
        load_catalog(tmp_path / "nope.yaml")
    assert problems_of(tmp_path, "apps: [unclosed")
    assert problems_of(tmp_path, "just a string")
    assert problems_of(tmp_path, {"catalog_version": "v", "apps": {}})


def test_disabled_apps_are_switched_off() -> None:
    cat = load_catalog(REAL, disabled={"notion"})
    assert not cat.app("notion").enabled and cat.app("github").enabled
    assert cat.app("notion").tools  # still described, just off


def test_an_unknown_disabled_app_is_a_problem(tmp_path: Path) -> None:
    found = problems_of(tmp_path, raw(), disabled={"githb"})
    assert any("githb" in p for p in found)


def test_apps_carry_what_the_settings_page_shows() -> None:
    cat = load_catalog(ROOT / "config" / "catalog.yaml")
    notion, github = cat.app("notion"), cat.app("github")
    assert notion.description == "Search and read your Notion pages." and notion.icon == "notion"
    assert (
        notion.manage_url is None
    )  # Notion has no page for removing an app: the frontend says where to look
    assert (
        github.description == "Search your repositories, files and issues."
        and github.icon == "github"
    )
    assert github.manage_url == "https://github.com/settings/applications"
    assert all(len(a.description) <= 160 for a in cat.apps.values())


def test_a_long_description_a_bad_icon_key_or_a_non_https_manage_url_is_refused(
    tmp_path: Path,
) -> None:
    for field, value in (
        ("description", "x" * 161),
        ("icon", "Not A Key"),
        ("manage_url", "http://insecure.example"),
    ):
        data = raw()
        data["apps"]["github"][field] = value
        assert problems_of(tmp_path, data), field
