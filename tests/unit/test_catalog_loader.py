"""The folder loader: connectors/<id>/connector.yaml + tools.md -> Catalog. Every error names the file and the field."""

import shutil
import tempfile
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
import yaml

from connector.connectors.domain import Risk
from connector.connectors.loader import load_catalog
from connector.connectors.manifest import catalog_hash, parse_tools_md
from connector.platform.errors import CatalogError

ROOT = Path(__file__).resolve().parents[2]
REAL = ROOT / "connectors"


def copy_real(tmp_path: Path, *, template: bool = False) -> Path:
    """A throwaway copy of connectors/ to break on purpose."""
    dest = Path(tempfile.mkdtemp(dir=tmp_path)) / "connectors"
    shutil.copytree(
        REAL, dest, ignore=None if template else shutil.ignore_patterns("_template", "__pycache__")
    )
    return dest


def edit(root: Path, app: str, change: Callable[[dict[str, Any]], None]) -> None:
    path = root / app / "connector.yaml"
    doc = yaml.safe_load(path.read_text(encoding="utf-8"))
    change(doc)
    path.write_text(yaml.safe_dump(doc), encoding="utf-8")


def problems_after(
    tmp_path: Path, app: str, change: Callable[[dict[str, Any]], None], **kw: Any
) -> list[str]:
    root = copy_real(tmp_path)
    edit(root, app, change)
    with pytest.raises(CatalogError) as err:
        load_catalog(root, **kw)
    return err.value.problems


def test_the_real_connectors_load() -> None:
    cat = load_catalog(REAL)
    assert set(cat.apps) == {"github", "notion"}
    github, notion = cat.app("github"), cat.app("notion")
    assert github.auth == "oauth_static" and notion.auth == "oauth_discovery"
    assert github.scopes == ("read:user", "repo")
    assert (github.client_id_env, github.client_secret_env) == (
        "CONNECTOR_GITHUB_CLIENT_ID",
        "CONNECTOR_GITHUB_CLIENT_SECRET",
    )
    assert github.account.source == "http_get" and notion.account.source == "token_response"
    assert github.revoke_kind == "github_grant" and notion.revoke_kind == "none"
    assert github.send_resource is False and notion.send_resource is True
    assert cat.split("notion__notion-search") == ("notion", "notion-search")
    assert cat.split("github__issue_write") == ("github", "issue_write")
    reads = [t for a in cat.apps.values() for t in a.tools.values() if t.risk is Risk.READ]
    writes = [t for a in cat.apps.values() for t in a.tools.values() if t.risk is Risk.WRITE]
    assert all(t.when_to_use and t.description and t.user_description for t in reads + writes)
    assert writes and all(t.summary_template for t in writes)
    selectable = {
        t.remote_name for a in cat.apps.values() for t in a.tools.values() if t.user_selectable
    }
    assert selectable == {"notion-search", "search_repositories"}
    assert all(a.enabled for a in cat.apps.values())
    assert dict(github.tools["issue_read"].forced_args) == {"method": "get"}


def test_the_catalogue_version_is_a_stable_hash_of_the_folders(tmp_path: Path) -> None:
    root = copy_real(tmp_path)
    version = load_catalog(root).version
    assert version == load_catalog(REAL).version == catalog_hash(REAL)
    assert len(version) == 16 and all(c in "0123456789abcdef" for c in version)
    # line endings do not matter (a Windows and a Linux checkout agree) ...
    for path in root.rglob("*.md"):
        path.write_bytes(path.read_bytes().replace(b"\n", b"\r\n"))
    assert load_catalog(root).version == version
    # ... one changed word does; a README next to the files is not part of it
    (root / "github" / "README.md").write_text("notes", encoding="utf-8")
    assert load_catalog(root).version == version
    tools = root / "github" / "tools.md"
    tools.write_text(
        tools.read_text(encoding="utf-8").replace("Search code", "Find code"), encoding="utf-8"
    )
    assert load_catalog(root).version != version


def test_the_template_is_a_valid_connector_once_copied(tmp_path: Path) -> None:
    root = copy_real(tmp_path, template=True)
    assert "_template" in {p.name for p in root.iterdir()}
    assert set(load_catalog(root).apps) == {"github", "notion"}  # _template itself is skipped
    shutil.copytree(root / "_template", root / "myapp")
    cat = load_catalog(root)
    assert set(cat.apps) == {"github", "notion", "myapp"}
    assert cat.app("myapp").tools["myapp-search"].when_to_use


def test_tools_md_text_reaches_the_tool_specs(tmp_path: Path) -> None:
    root = copy_real(tmp_path)
    (root / "notion" / "tools.md").write_text(
        "free text\n\n## notion-search\ndescription: First line\n  continued here.\nwhen_to_use: Now\n"
        "user_description: Search it\n",
        encoding="utf-8",
    )
    tool = load_catalog(root).app("notion").tools["notion-search"]
    assert tool.description == "First line continued here."
    assert (tool.when_to_use, tool.when_not_to_use, tool.user_description) == (
        "Now",
        "",
        "Search it",
    )
    assert load_catalog(root).app("notion").tools["notion-fetch"].description is None


def test_tools_md_parser_reports_lines() -> None:
    sections, found = parse_tools_md(
        "## a\ndescription: x\ncolour: red\n## a\nwhen_to_use: y\nwhen_to_use: z\n", "c/a/tools.md"
    )
    assert set(sections) == {"a"}
    assert any("c/a/tools.md:3" in p and "colour" in p for p in found)
    assert any("c/a/tools.md:4" in p and "two sections" in p for p in found)
    assert any("c/a/tools.md:6" in p and "twice" in p for p in found)


def test_tools_md_problems_name_that_file(tmp_path: Path) -> None:
    root = copy_real(tmp_path)
    (root / "github" / "tools.md").write_text(
        "## no_such_tool\ndescription: x\n\n## search_code\ndescription: " + "x" * 301 + "\n",
        encoding="utf-8",
    )
    with pytest.raises(CatalogError) as err:
        load_catalog(root)
    found = err.value.problems
    assert any(p.startswith("connectors/github/tools.md:") and "no_such_tool" in p for p in found)
    assert any(
        p.startswith("connectors/github/tools.md:") and "tools.search_code.description" in p
        for p in found
    )


def test_a_too_long_exposed_name_fails(tmp_path: Path) -> None:
    found = problems_after(
        tmp_path, "github", lambda d: d["tools"].update({"x" * 70: {"risk": "read"}})
    )
    assert any("max 64" in p for p in found)


def test_a_host_outside_allowed_hosts_fails_and_names_the_file(tmp_path: Path) -> None:
    def change(d: dict[str, Any]) -> None:
        d["mcp"]["url"] = "https://evil.example.com/mcp"
        d["auth"]["token_url"] = "https://github.com.evil.io/token"
        d["account"]["url"] = "https://evil.example.com/user"

    found = problems_after(tmp_path, "github", change)
    assert (
        "connectors/github/connector.yaml: mcp.url: host is not covered by mcp.allowed_hosts"
        in found
    )
    assert (
        "connectors/github/connector.yaml: auth.token_url: host is not covered by mcp.allowed_hosts"
        in found
    )
    assert any("account.url" in p for p in found)
    assert not any("authorize_url" in p for p in found)


def test_a_non_https_url_fails(tmp_path: Path) -> None:
    found = problems_after(
        tmp_path, "notion", lambda d: d["mcp"].update(url="http://mcp.notion.com/mcp")
    )
    assert any(p.startswith("connectors/notion/connector.yaml: mcp.url") for p in found)


def test_a_write_tool_without_a_template_fails(tmp_path: Path) -> None:
    found = problems_after(
        tmp_path, "github", lambda d: d["tools"]["issue_write"].pop("summary_template")
    )
    assert any("tools.issue_write" in p and "summary_template" in p for p in found)


def test_two_tools_that_expose_the_same_name_fail(tmp_path: Path) -> None:
    def change(d: dict[str, Any]) -> None:
        d["tools"]["a.b"] = {"risk": "read"}
        d["tools"]["a_b"] = {"risk": "read"}

    assert any("already used" in p for p in problems_after(tmp_path, "github", change))


def test_every_schema_problem_is_listed_with_its_file_and_field(tmp_path: Path) -> None:
    root = copy_real(tmp_path)
    edit(root, "github", lambda d: d.update(name="", surprise=1))
    edit(root, "notion", lambda d: d["mcp"].pop("url"))
    with pytest.raises(CatalogError) as err:
        load_catalog(root)
    found = err.value.problems
    assert len(found) >= 3
    assert any(p.startswith("connectors/github/connector.yaml: name:") for p in found)
    assert any(
        p.startswith("connectors/github/connector.yaml: (top):") and "surprise" in p for p in found
    )
    assert any(p.startswith("connectors/notion/connector.yaml: mcp:") and "url" in p for p in found)


def test_unknown_kinds_are_startup_errors_naming_the_file_and_field(tmp_path: Path) -> None:
    def change(d: dict[str, Any]) -> None:
        d["auth"]["kind"] = "password"
        d["account"]["from"] = "psychic"
        d["revoke"]["kind"] = "smoke_signal"
        d["mcp"]["adapter"] = "carrier_pigeon"

    found = problems_after(tmp_path, "github", change)
    for field in ("auth.kind", "account.from", "revoke.kind", "mcp.adapter"):
        assert any(p.startswith(f"connectors/github/connector.yaml: {field}: ") for p in found), (
            field
        )
    assert any(
        "oauth_static" in p and "oauth_discovery" in p for p in found
    )  # the known ones are listed


def test_a_native_adapter_that_cannot_be_imported_is_refused(tmp_path: Path) -> None:
    found = problems_after(
        tmp_path, "notion", lambda d: d["mcp"].update(adapter="native:no_such_module:Nope")
    )
    assert any("mcp.adapter" in p and "cannot be imported" in p for p in found)


def test_a_kind_brings_its_own_required_fields(tmp_path: Path) -> None:
    found = problems_after(tmp_path, "github", lambda d: d["auth"].pop("token_url"))
    assert any("auth.token_url: required for auth.kind 'oauth_static'" in p for p in found)
    found = problems_after(tmp_path, "github", lambda d: d["revoke"].pop("url"))
    assert any("revoke.url: required" in p for p in found)
    found = problems_after(tmp_path, "github", lambda d: d["account"].pop("url"))
    assert any("account.url: required" in p for p in found)


def test_the_id_must_equal_the_folder_name(tmp_path: Path) -> None:
    found = problems_after(tmp_path, "github", lambda d: d.update(id="gitlab"))
    assert any(
        p.startswith("connectors/github/connector.yaml: id:") and "folder name" in p for p in found
    )


def test_unknown_keys_are_refused(tmp_path: Path) -> None:
    def change(d: dict[str, Any]) -> None:
        d["tools"]["issue_read"]["riskk"] = "read"
        d["auth"]["colour"] = "red"

    assert len(problems_after(tmp_path, "github", change)) >= 2


def test_missing_and_broken_files(tmp_path: Path) -> None:
    with pytest.raises(CatalogError):
        load_catalog(tmp_path / "nope")
    root = copy_real(tmp_path)
    (root / "github" / "connector.yaml").write_text("tools: [unclosed", encoding="utf-8")
    (root / "notion" / "connector.yaml").unlink()
    with pytest.raises(CatalogError) as err:
        load_catalog(root)
    assert "connectors/github/connector.yaml: not valid YAML" in " ".join(err.value.problems)
    assert "connectors/notion/connector.yaml: file is missing" in " ".join(err.value.problems)
    empty = tmp_path / "empty"
    empty.mkdir()
    with pytest.raises(CatalogError):
        load_catalog(empty)


def test_disabled_apps_are_switched_off() -> None:
    cat = load_catalog(REAL, disabled={"notion"})
    assert not cat.app("notion").enabled and cat.app("github").enabled
    assert cat.app("notion").tools  # still described, just off
    assert (
        cat.version == load_catalog(REAL).version
    )  # switching an app off does not change the catalogue


def test_an_unknown_disabled_app_is_a_problem(tmp_path: Path) -> None:
    with pytest.raises(CatalogError) as err:
        load_catalog(REAL, disabled={"githb"})
    assert any("githb" in p for p in err.value.problems)


def test_apps_carry_what_the_settings_page_shows() -> None:
    cat = load_catalog(REAL)
    notion, github = cat.app("notion"), cat.app("github")
    assert notion.description == "Search and read your Notion pages." and notion.icon == "notion"
    assert (
        notion.manage_url is None
    )  # no page for removing the app: the frontend says where to look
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
        assert problems_after(tmp_path, "github", lambda d, f=field, v=value: d.update({f: v})), (
            field
        )
