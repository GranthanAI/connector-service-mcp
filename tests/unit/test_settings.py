import base64

import pytest
from pydantic import ValidationError

from connector.settings import DEV_DATABASE_URL, DEV_ENCRYPTION_KEYS, Settings

GOOD_KEY = "k1:" + base64.b64encode(b"k" * 32).decode()
PROD: dict[str, str] = {
    "ENV": "prod",
    "DATABASE_URL": "postgresql+asyncpg://connector_app:Zx9p@db.internal:5432/connector_db",
    "MIGRATION_DATABASE_URL": "postgresql+asyncpg://connector_migrator:Qw8r@db.internal:5432/connector_db",
    "VALKEY_URL": "redis://valkey.internal:6379/3",
    "KAFKA_BOOTSTRAP_SERVERS": "kafka.internal:9092",
    "CONNECTOR_ENCRYPTION_KEYS": GOOD_KEY,
    "GATEWAY_SHARED_SECRET": "g" * 40,
    "INTERNAL_SERVICE_TOKENS": f"llm:{'a' * 40},admin:{'b' * 40}",
    "PUBLIC_BASE_URL": "https://api.granthan.com",
    "OAUTH_CALLBACK_URL": "https://api.granthan.com/api/v1/connectors/oauth/callback",
    "FRONTEND_URL": "https://app.granthan.com",
    "GITHUB_CLIENT_ID": "id",
    "GITHUB_CLIENT_SECRET": "s" * 40,
    "BILLING_GRPC_TARGET": "billing.internal:50061",
    "CONN_BILLING_TOKEN": "c" * 40,
}


def make(**over: str) -> Settings:
    return Settings(_env_file=None, **{**PROD, **over})  # type: ignore[arg-type]


def problems(**over: str) -> list[str]:
    cfg = {**PROD, **over, "ENV": "dev"}  # build without tripping the validator, then ask the guard
    return Settings(_env_file=None, **cfg).validate_production()  # type: ignore[arg-type]


def test_dev_defaults_boot_in_dev() -> None:
    s = Settings(_env_file=None)  # type: ignore[call-arg]
    assert s.SERVICE_PORT == 8011
    assert s.DATABASE_URL == DEV_DATABASE_URL
    assert s.VALKEY_URL == "redis://127.0.0.1:6379/3"
    assert s.KAFKA_BOOTSTRAP_SERVERS == "127.0.0.1:9092"
    assert s.PUBLIC_BASE_URL == "http://127.0.0.1:8080"
    assert s.FRONTEND_URL == "http://127.0.0.1:3000"
    assert s.BILLING_GRPC_TARGET == "127.0.0.1:50061"
    assert not s.is_production


def test_a_good_production_config_is_accepted() -> None:
    assert make().is_production
    assert problems() == []


def test_every_dev_default_is_refused_in_production() -> None:
    with pytest.raises(ValidationError) as err:
        Settings(_env_file=None, ENV="prod")  # type: ignore[call-arg]
    text = str(err.value)
    for name in (
        "DATABASE_URL",
        "MIGRATION_DATABASE_URL",
        "CONNECTOR_ENCRYPTION_KEYS",
        "GATEWAY_SHARED_SECRET",
        "INTERNAL_SERVICE_TOKENS",
        "PUBLIC_BASE_URL",
        "FRONTEND_URL",
        "GITHUB_CLIENT_ID",
        "CONN_BILLING_TOKEN",
    ):
        assert name in text, name  # all problems are collected, not just the first


@pytest.mark.parametrize(
    ("override", "name"),
    [
        ({"DATABASE_URL": DEV_DATABASE_URL}, "DATABASE_URL"),
        ({"DATABASE_URL": "postgresql+asyncpg://u:1234@db:5432/x"}, "development password"),
        ({"DATABASE_URL": ""}, "DATABASE_URL"),
        ({"MIGRATION_DATABASE_URL": ""}, "MIGRATION_DATABASE_URL"),
        ({"VALKEY_URL": ""}, "VALKEY_URL"),
        ({"KAFKA_BOOTSTRAP_SERVERS": ""}, "KAFKA_BOOTSTRAP_SERVERS"),
        ({"CONNECTOR_ENCRYPTION_KEYS": DEV_ENCRYPTION_KEYS}, "CONNECTOR_ENCRYPTION_KEYS"),
        ({"CONNECTOR_ENCRYPTION_KEYS": ""}, "CONNECTOR_ENCRYPTION_KEYS"),
        ({"CONNECTOR_ENCRYPTION_KEYS": "k1:" + base64.b64encode(b"short").decode()}, "32 bytes"),
        ({"CONNECTOR_ENCRYPTION_KEYS": "k1:not-base64!!"}, "base64"),
        ({"CONNECTOR_ENCRYPTION_KEYS": "BAD_ID:" + GOOD_KEY[3:]}, "key ids"),
        ({"CONNECTOR_ENCRYPTION_KEYS": f"{GOOD_KEY},{GOOD_KEY}"}, "unique"),
        ({"GATEWAY_SHARED_SECRET": "dev-gateway-secret"}, "GATEWAY_SHARED_SECRET"),
        ({"GATEWAY_SHARED_SECRET": ""}, "GATEWAY_SHARED_SECRET"),
        ({"GATEWAY_SHARED_SECRET": "short"}, "at least 32"),
        (
            {"INTERNAL_SERVICE_TOKENS": "llm:dev-llm-connector-token,admin:dev-admin-token"},
            "INTERNAL_SERVICE_TOKENS",
        ),
        ({"INTERNAL_SERVICE_TOKENS": ""}, "INTERNAL_SERVICE_TOKENS"),
        ({"INTERNAL_SERVICE_TOKENS": "llm:short"}, "at least 32"),
        ({"INTERNAL_SERVICE_TOKENS": f"llm:{'a' * 40},llm:{'b' * 40}"}, "unique"),
        ({"PUBLIC_BASE_URL": "http://127.0.0.1:8080"}, "PUBLIC_BASE_URL"),
        ({"PUBLIC_BASE_URL": "https://localhost"}, "PUBLIC_BASE_URL"),
        ({"FRONTEND_URL": "http://app.granthan.com"}, "FRONTEND_URL"),
        ({"GITHUB_CLIENT_ID": ""}, "GITHUB_CLIENT_ID"),
        ({"GITHUB_CLIENT_SECRET": ""}, "GITHUB_CLIENT_SECRET"),
        ({"BILLING_GRPC_TARGET": ""}, "BILLING_GRPC_TARGET"),
        ({"CONN_BILLING_TOKEN": "dev-billing-token"}, "CONN_BILLING_TOKEN"),
        ({"CONN_BILLING_TOKEN": ""}, "CONN_BILLING_TOKEN"),
        ({"CONN_BILLING_TOKEN": "short"}, "at least 32"),
    ],
)
def test_each_unsafe_value_is_named(override: dict[str, str], name: str) -> None:
    found = problems(**override)
    assert any(name in p for p in found), found
    with pytest.raises(ValidationError):
        make(**override)


def test_github_credentials_are_not_required_when_github_is_disabled() -> None:
    assert (
        problems(GITHUB_CLIENT_ID="", GITHUB_CLIENT_SECRET="", CONNECTOR_DISABLED_APPS="github")
        == []
    )


def test_problems_never_contain_secret_values() -> None:
    secret = "supersecretvalue-" + "x" * 30
    with pytest.raises(ValidationError) as err:
        make(CONNECTOR_ENCRYPTION_KEYS="k1:" + secret, GATEWAY_SHARED_SECRET=secret[:10])
    assert secret not in str(err.value)
    assert secret[:10] not in str(err.value)


def test_disabled_apps_parse() -> None:
    s = Settings(_env_file=None, CONNECTOR_DISABLED_APPS=" github , notion,,")  # type: ignore[call-arg]
    assert s.disabled_apps == frozenset({"github", "notion"})


# --- P10-fix3: the URLs a production config must agree on ---

CB = "https://api.granthan.com/api/v1/connectors/oauth/callback"


@pytest.mark.parametrize(
    ("override", "fragment"),
    [
        ({"PUBLIC_BASE_URL": "http://api.granthan.com"}, "PUBLIC_BASE_URL"),
        (
            {"PUBLIC_BASE_URL": "https://abc.ngrok-free.app", "OAUTH_CALLBACK_URL": ""},
            "PUBLIC_BASE_URL",
        ),
        ({"PUBLIC_BASE_URL": "https://api.local", "OAUTH_CALLBACK_URL": ""}, "PUBLIC_BASE_URL"),
        ({"FRONTEND_URL": "http://app.granthan.com"}, "FRONTEND_URL"),
        ({"FRONTEND_URL": "https://abc.ngrok-free.dev"}, "FRONTEND_URL"),
        ({"FRONTEND_URL": "https://127.0.0.1"}, "FRONTEND_URL"),
        (
            {"OAUTH_CALLBACK_URL": "http://api.granthan.com/api/v1/connectors/oauth/callback"},
            "OAUTH_CALLBACK_URL must be an https",
        ),
        (
            {"OAUTH_CALLBACK_URL": "https://localhost/api/v1/connectors/oauth/callback"},
            "OAUTH_CALLBACK_URL must be an https",
        ),
        (
            {"OAUTH_CALLBACK_URL": "https://api.granthan.com/connectors/v1/oauth/callback"},
            "path must be exactly",
        ),
        (
            {"OAUTH_CALLBACK_URL": "https://api.granthan.com/api/v1/connectors/oauth/callback/"},
            "path must be exactly",
        ),
        (
            {"OAUTH_CALLBACK_URL": "https://other.granthan.com/api/v1/connectors/oauth/callback"},
            "same host as PUBLIC_BASE_URL",
        ),
        (
            {"OAUTH_EXTRA_REDIRECT_URIS": "http://127.0.0.1:8080/api/v1/connectors/oauth/callback"},
            "OAUTH_EXTRA_REDIRECT_URIS",
        ),
        (
            {
                "OAUTH_EXTRA_REDIRECT_URIS": f"{CB},https://abc.ngrok-free.app/api/v1/connectors/oauth/callback"
            },
            "OAUTH_EXTRA_REDIRECT_URIS",
        ),
        ({"GITHUB_CLIENT_ID": ""}, "GITHUB_CLIENT_ID"),
    ],
)
def test_production_urls_must_be_https_agree_and_never_point_at_a_dev_machine(
    override: dict[str, str], fragment: str
) -> None:
    assert any(fragment in p for p in problems(**override)), (override, problems(**override))


def test_a_consistent_production_set_of_urls_passes_and_the_callback_may_be_implied() -> None:
    assert problems(OAUTH_EXTRA_REDIRECT_URIS="https://api.granthan.com/other/ok") == []
    assert (
        problems(OAUTH_CALLBACK_URL="") == []
    )  # implied: {PUBLIC_BASE_URL}/api/v1/connectors/oauth/callback
    make(OAUTH_CALLBACK_URL=CB)  # also builds without raising in production mode
