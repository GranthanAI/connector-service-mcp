import pytest

from connector.domain.catalog import AdapterKind, AppSpec, AuthKind, Catalog, Risk, ToolSpec
from connector.domain.errors import AppNotSupported, CatalogError, ToolNotAllowed
from connector.domain.tool_names import NAME_RE, ToolNameError, expose_name


def app(app_id: str, *remote: str, risk: Risk = Risk.READ) -> AppSpec:
    return AppSpec(
        app_id=app_id, name=app_id, enabled=True, adapter=AdapterKind.REMOTE_MCP,
        auth=AuthKind.OAUTH_STATIC, mcp_url=None, allowed_hosts=frozenset(), scopes=(),
        authorize_url=None, token_url=None, revoke_kind=None,
        tools={r: ToolSpec(r, risk, summary_template="x" if risk is Risk.WRITE else None) for r in remote},
    )  # fmt: skip


def test_expose_name_basic_and_lowercase() -> None:
    assert expose_name("notion", "notion-search") == "notion__notion-search"
    assert expose_name("GitHub", "Search_Code") == "github__search_code"


def test_unsafe_characters_become_underscores() -> None:
    assert expose_name("github", "get.file contents/x") == "github__get_file_contents_x"


def test_exactly_64_is_allowed_and_65_is_refused() -> None:
    ok = "x" * (64 - len("github__"))
    assert len(expose_name("github", ok)) == 64
    with pytest.raises(ToolNameError):
        expose_name("github", ok + "y")


def test_names_match_the_regex() -> None:
    assert NAME_RE.match(expose_name("notion", "notion-fetch"))
    assert not NAME_RE.match("ab")
    assert not NAME_RE.match("Has Space")


def test_split_uses_the_reverse_map_even_with_double_underscores() -> None:
    cat = Catalog.build("v1", [app("github", "get__file", "a.b"), app("notion", "search")])
    assert cat.split("github__get__file") == ("github", "get__file")
    assert cat.split("github__a_b") == ("github", "a.b")
    assert cat.split("notion__search") == ("notion", "search")


def test_split_of_an_unknown_name_is_tool_not_allowed() -> None:
    cat = Catalog.build("v1", [app("github", "search")])
    for bad in ("github__other", "nope", "", "github__search "):
        with pytest.raises(ToolNotAllowed):
            cat.split(bad)


def test_unknown_app() -> None:
    with pytest.raises(AppNotSupported):
        Catalog.build("v1", []).app("github")


def test_colliding_and_too_long_names_fail_with_all_problems() -> None:
    long_name = "y" * 70
    with pytest.raises(CatalogError) as err:
        Catalog.build("v1", [app("github", "a.b", "a_b", long_name)])
    assert len(err.value.problems) == 2


def test_catalog_collections_are_read_only() -> None:
    cat = Catalog.build("v1", [app("github", "search")])
    with pytest.raises(TypeError):
        cat.apps["x"] = cat.apps["github"]  # type: ignore[index]
    with pytest.raises(TypeError):
        cat.app("github").tools["x"] = ToolSpec("x", Risk.READ)  # type: ignore[index]
    assert isinstance(cat.app("github").allowed_hosts, frozenset)
    assert isinstance(cat.app("github").scopes, tuple)


def test_app_validation() -> None:
    with pytest.raises(CatalogError):
        app("Bad-Id", "x")
    with pytest.raises(CatalogError):
        app("github", "create", risk=Risk.WRITE).__class__(
            **{**app("github").__dict__, "tools": {"k": ToolSpec("other", Risk.READ)}}
        )
