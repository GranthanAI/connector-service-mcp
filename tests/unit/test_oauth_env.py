"""scripts/oauth_env.py: the .env lines for local, tunnel and production; no secrets; bad domains refused."""

import pytest
from scripts.oauth_env import CALLBACK_PATH, build, clean_domain, main, notion_warning, render


def test_local_lines_and_the_origins_to_allow() -> None:
    plan = build("local")
    assert plan.env_lines() == [
        "FRONTEND_URL=http://127.0.0.1:3000",
        "PUBLIC_BASE_URL=http://127.0.0.1:8080",
        "OAUTH_CALLBACK_URL=http://127.0.0.1:8011/connectors/v1/oauth/callback",
        "OAUTH_EXTRA_REDIRECT_URIS=http://127.0.0.1:8080/api/v1/connectors/oauth/callback",
    ]
    assert plan.google_origins == [
        "http://localhost",
        "http://localhost:3000",
        "http://127.0.0.1:3000",
    ]
    with_tunnel = build("local", tunnel_domain="x.ngrok-free.app")
    assert (
        with_tunnel.extras[-1] == f"https://x.ngrok-free.app{CALLBACK_PATH}"
    )  # Notion registers once with all of them


def test_tunnel_lines_use_the_domain_everywhere_and_keep_the_local_callbacks_as_extras() -> None:
    plan = build("tunnel", "example.ngrok-free.app")
    assert plan.env_lines() == [
        "FRONTEND_URL=https://example.ngrok-free.app",
        "PUBLIC_BASE_URL=https://example.ngrok-free.app",
        f"OAUTH_CALLBACK_URL=https://example.ngrok-free.app{CALLBACK_PATH}",
        "OAUTH_EXTRA_REDIRECT_URIS=http://127.0.0.1:8011/connectors/v1/oauth/callback,http://127.0.0.1:8080/api/v1/connectors/oauth/callback",
    ]
    assert (
        "https://example.ngrok-free.app" in plan.google_origins
        and "second GitHub app" in plan.github_app
    )
    assert plan.github_callback == f"https://example.ngrok-free.app{CALLBACK_PATH}"


def test_prod_lines_with_and_without_a_separate_api_domain() -> None:
    same = build("prod", "app.granthan.com")
    assert same.public_base_url == "https://app.granthan.com" and same.extras == []
    split = build("prod", "app.granthan.com", "api.granthan.com")
    assert (
        split.frontend_url == "https://app.granthan.com"
        and split.public_base_url == "https://api.granthan.com"
    )
    assert (
        split.callback == f"https://api.granthan.com{CALLBACK_PATH}"
        and split.google_origins == ["https://app.granthan.com"]
    )


@pytest.mark.parametrize(
    "bad",
    [
        "",
        "localhost",
        "127.0.0.1:3000",
        "has space.com",
        "https://",
        "a_b.com",
        "http://x.com/path",
    ],
)
def test_a_domain_must_be_a_plain_host_name(bad: str) -> None:
    with pytest.raises(ValueError):
        clean_domain(bad)


def test_a_scheme_and_trailing_slash_are_tolerated() -> None:
    assert clean_domain("https://Example.ngrok-free.app/") == "example.ngrok-free.app"


def test_notion_warning_names_the_missing_redirect_uris_and_the_fix() -> None:
    plan = build("tunnel", "example.ngrok-free.app")
    assert "not checked" in notion_warning(plan, None)
    assert "no client yet" in notion_warning(plan, [])
    assert "already has every redirect URI" in notion_warning(plan, plan.redirect_uris)
    warning = notion_warning(plan, ["http://127.0.0.1:8011/connectors/v1/oauth/callback"])
    assert (
        warning.startswith("WARNING")
        and f"https://example.ngrok-free.app{CALLBACK_PATH}" in warning
    )
    assert "oauth_client register --app notion" in warning


def test_the_output_never_contains_a_secret_and_main_refuses_bad_input(
    capsys: pytest.CaptureFixture[str],
) -> None:
    text = render(build("tunnel", "example.ngrok-free.app"), "Notion registration: not checked.")
    for line in (
        text.splitlines()
    ):  # only URLs are ever printed as values (the comments only name the settings)
        if line and not line.startswith("#"):
            _, _, value = line.partition("=")
            assert all(part == "" or part.startswith("http") for part in value.split(",")), line
    assert main(["tunnel", "not a domain", "--no-db"]) == 2
    assert main(["prod", "--no-db"]) == 2
    assert "error:" in capsys.readouterr().err
    assert main(["local", "--no-db"]) == 0
