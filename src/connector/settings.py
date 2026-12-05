"""Settings (pydantic-settings) and the production guard.

In production (ENV=prod) the service refuses to start with a development default or a missing secret.
`validate_production()` collects every problem, and secret VALUES are never put in the message.
"""

import base64
import binascii
import re
from functools import lru_cache
from pathlib import Path
from urllib.parse import urlparse

from pydantic import model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

DEV_DATABASE_URL = "postgresql+asyncpg://postgres:1234@127.0.0.1:5433/connector_db"
DEV_ENCRYPTION_KEYS = "dev1:ZGV2LW9ubHktY29ubmVjdG9yLWtleS0wMTIzNDU2Nzg="
DEV_GATEWAY_SECRET = "dev-gateway-secret"
DEV_INTERNAL_TOKENS = "llm:dev-llm-connector-token,admin:dev-admin-token"
DEV_BILLING_TOKEN = "dev-billing-token"
DEV_PUBLIC_BASE_URL = "http://127.0.0.1:8080"
DEV_FRONTEND_URL = "http://127.0.0.1:3000"
_KEY_ID = re.compile(r"^[a-z0-9]{1,8}$")
_LOCAL_HOSTS = {"localhost", "127.0.0.1", "0.0.0.0", "::1"}
CALLBACK_PATH = "/api/v1/connectors/oauth/callback"


def _dev_host(host: str | None) -> bool:
    """A host that must never appear in a production URL: localhost, loopback, an ngrok tunnel, or a *.local name."""
    h = (host or "").lower()
    return not h or h in _LOCAL_HOSTS or h.endswith(".local") or "ngrok" in h


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        hide_input_in_errors=True, env_file=".env", env_file_encoding="utf-8", extra="ignore"
    )

    # --- Service ---
    ENV: str = "dev"  # "prod" turns on the production guard
    SERVICE_PORT: int = 8011
    FORWARDED_ALLOW_IPS: str = "127.0.0.1"
    READY_PROBE_TIMEOUT_SECONDS: float = 2.0
    WORKER_HEALTH_PORT: int = (
        8012  # the worker's /healthz /readyz /metrics (never published on the host by compose)
    )
    WORKER_HEALTH_HOST: str = "127.0.0.1"  # 0.0.0.0 inside a container

    # --- Infrastructure (shared graphgpt-* containers in dev) ---
    DATABASE_URL: str = DEV_DATABASE_URL
    MIGRATION_DATABASE_URL: str = ""  # DDL role; empty means "use DATABASE_URL" (dev only)
    DB_POOL_SIZE: int = 10
    DB_MAX_OVERFLOW: int = 10
    DB_POOL_TIMEOUT_SECONDS: float = 10.0
    DB_POOL_RECYCLE_SECONDS: int = 1800
    DB_STATEMENT_TIMEOUT_MS: int = 3000
    VALKEY_URL: str = "redis://127.0.0.1:6379/3"
    KAFKA_BOOTSTRAP_SERVERS: str = "127.0.0.1:9092"
    KAFKA_CONSUMER_GROUP: str = "connector-service"
    KAFKA_USER_CONSUMER_GROUP: str = "connector-user"
    KAFKA_USER_DELETED_TOPIC: str = (
        "user.deleted"  # consumed; tests point this at a throwaway topic
    )
    KAFKA_DLQ_TOPIC: str = "connector.dlq"

    # --- Catalogue ---
    CATALOG_PATH: str = "config/catalog.yaml"
    CONNECTOR_DISABLED_APPS: str = ""  # comma-separated app ids

    # --- Secrets and callers ---
    CONNECTOR_ENCRYPTION_KEYS: str = (
        DEV_ENCRYPTION_KEYS  # "k2:<b64 32 bytes>,k1:<b64>"; first encrypts
    )
    GATEWAY_SHARED_SECRET: str = DEV_GATEWAY_SECRET  # comma-separated to rotate
    INTERNAL_SERVICE_TOKENS: str = DEV_INTERNAL_TOKENS  # name:token,name:token

    # --- Public addresses ---
    PUBLIC_BASE_URL: str = DEV_PUBLIC_BASE_URL
    FRONTEND_URL: str = DEV_FRONTEND_URL

    # --- OAuth ---
    # The redirect_uri sent to every app. Empty means {PUBLIC_BASE_URL}/api/v1/connectors/oauth/callback (the gateway).
    # In dev, until the gateway route exists: http://127.0.0.1:8011/connectors/v1/oauth/callback
    OAUTH_CALLBACK_URL: str = ""
    # Extra redirect URIs registered with a dynamically registered client (comma-separated), e.g. the gateway callback
    # as well as the direct one in dev, so one registration serves both.
    OAUTH_EXTRA_REDIRECT_URIS: str = ""
    OUTBOUND_TIMEOUT_S: float = 10.0

    # --- Apps ---
    GITHUB_CLIENT_ID: str = ""  # GitHub is disabled when empty
    GITHUB_CLIENT_SECRET: str = ""
    NOTION_CLIENT_ID: str = ""  # empty: dynamic client registration
    NOTION_CLIENT_SECRET: str = ""

    # --- Billing ---
    BILLING_GRPC_TARGET: str = "127.0.0.1:50061"
    BILLING_GRPC_TLS: bool = False  # plain text on a private network (as the other services do); true when services span hosts
    BILLING_GRPC_CA_FILE: str = (
        ""  # the CA that signed billing's certificate; empty = the system roots
    )
    CONN_BILLING_TOKEN: str = DEV_BILLING_TOKEN

    # --- Limits ---
    TOOL_RESULT_MAX_CHARS: int = 24000
    MAX_TOOLS_PER_USER: int = 12
    TOOL_CALL_DEADLINE_S: float = 12.0
    MCP_CALL_TIMEOUT_S: float = 10.0
    APP_MAX_CONCURRENCY: int = 50
    RATE_TOOL_CALLS_PER_MIN: int = 30
    RATE_CONNECTS_PER_HOUR: int = 10
    RATE_TOOL_LISTS_PER_MIN: int = 120
    MCP_SESSION_POOL: bool = False
    AUDIT_RETENTION_MONTHS: int = 3

    # --- Observability ---
    SENTRY_DSN: str = ""
    OTEL_EXPORTER_OTLP_ENDPOINT: str = ""

    @property
    def is_production(self) -> bool:
        return self.ENV.strip().lower() in {"prod", "production"}

    @property
    def oauth_callback_url(self) -> str:
        return (
            self.OAUTH_CALLBACK_URL.strip()
            or f"{self.PUBLIC_BASE_URL.rstrip('/')}/api/v1/connectors/oauth/callback"
        )

    @property
    def registration_redirect_uris(self) -> tuple[str, ...]:
        """Every redirect URI a new client is registered with: the callback first, then the extras (no duplicates)."""
        extras = [u.strip() for u in self.OAUTH_EXTRA_REDIRECT_URIS.split(",") if u.strip()]
        return tuple(dict.fromkeys([self.oauth_callback_url, *extras]))

    @property
    def disabled_apps(self) -> frozenset[str]:
        return frozenset(a.strip() for a in self.CONNECTOR_DISABLED_APPS.split(",") if a.strip())

    def validate_production(self) -> list[str]:
        """Everything wrong with this configuration for production. Empty list = fine."""
        problems: list[str] = []

        def require(name: str, value: str, dev_value: str = "") -> bool:
            if not value.strip():
                problems.append(f"{name} must be set")
                return False
            if dev_value and value == dev_value:
                problems.append(f"{name} must not be the development default")
                return False
            return True

        if (
            require("DATABASE_URL", self.DATABASE_URL, DEV_DATABASE_URL)
            and ":1234@" in self.DATABASE_URL
        ):
            problems.append("DATABASE_URL must not use the development password")
        if not self.MIGRATION_DATABASE_URL.strip():
            problems.append(
                "MIGRATION_DATABASE_URL must be set (the DDL role, not the runtime role)"
            )
        require("VALKEY_URL", self.VALKEY_URL)
        require("KAFKA_BOOTSTRAP_SERVERS", self.KAFKA_BOOTSTRAP_SERVERS)

        if require(
            "CONNECTOR_ENCRYPTION_KEYS", self.CONNECTOR_ENCRYPTION_KEYS, DEV_ENCRYPTION_KEYS
        ):
            problems.extend(_encryption_key_problems(self.CONNECTOR_ENCRYPTION_KEYS))

        secrets = [s.strip() for s in self.GATEWAY_SHARED_SECRET.split(",") if s.strip()]
        if not secrets or DEV_GATEWAY_SECRET in secrets:
            problems.append("GATEWAY_SHARED_SECRET must be set to non-development secrets")
        elif any(len(s) < 32 for s in secrets):
            problems.append("GATEWAY_SHARED_SECRET values must be at least 32 characters")

        if (
            not self.INTERNAL_SERVICE_TOKENS.strip()
            or self.INTERNAL_SERVICE_TOKENS == DEV_INTERNAL_TOKENS
        ):
            problems.append("INTERNAL_SERVICE_TOKENS must be set to non-development tokens")
        else:
            names: list[str] = []
            for pair in self.INTERNAL_SERVICE_TOKENS.split(","):
                name, _, token = pair.strip().partition(":")
                names.append(name)
                if not name or len(token) < 32:
                    problems.append(
                        "INTERNAL_SERVICE_TOKENS entries must be name:token with tokens of at least 32 characters"
                    )
                    break
            if len(names) != len(set(names)):
                problems.append("INTERNAL_SERVICE_TOKENS names must be unique")

        public = urlparse(self.PUBLIC_BASE_URL)
        if public.scheme != "https" or _dev_host(public.hostname):
            problems.append(
                "PUBLIC_BASE_URL must be an https URL that is not localhost, a tunnel or *.local"
            )
        frontend = urlparse(self.FRONTEND_URL)
        if frontend.scheme != "https" or _dev_host(frontend.hostname):
            problems.append(
                "FRONTEND_URL must be an https URL that is not localhost, a tunnel or *.local"
            )

        callback = urlparse(self.oauth_callback_url)
        if callback.scheme != "https" or _dev_host(callback.hostname):
            problems.append(
                "OAUTH_CALLBACK_URL must be an https URL that is not localhost, a tunnel or *.local"
            )
        elif callback.path != CALLBACK_PATH:
            problems.append(f"OAUTH_CALLBACK_URL path must be exactly {CALLBACK_PATH}")
        if callback.hostname and public.hostname and callback.hostname != public.hostname:
            problems.append("OAUTH_CALLBACK_URL must be on the same host as PUBLIC_BASE_URL")
        for extra in self.registration_redirect_uris[1:]:
            parts = urlparse(extra)
            if parts.scheme != "https" or _dev_host(parts.hostname):
                problems.append(
                    "OAUTH_EXTRA_REDIRECT_URIS entries must be https URLs that are not localhost, a tunnel or *.local"
                )
                break

        github_enabled = "github" not in self.disabled_apps
        if github_enabled and (
            not self.GITHUB_CLIENT_ID.strip() or not self.GITHUB_CLIENT_SECRET.strip()
        ):
            problems.append(
                "GITHUB_CLIENT_ID and GITHUB_CLIENT_SECRET must be set while GitHub is enabled"
            )

        require("BILLING_GRPC_TARGET", self.BILLING_GRPC_TARGET)
        if (
            self.BILLING_GRPC_TLS
            and self.BILLING_GRPC_CA_FILE
            and not Path(self.BILLING_GRPC_CA_FILE).is_file()
        ):
            problems.append(
                "BILLING_GRPC_CA_FILE must be a readable file while BILLING_GRPC_TLS is true"
            )
        if (
            require("CONN_BILLING_TOKEN", self.CONN_BILLING_TOKEN, DEV_BILLING_TOKEN)
            and len(self.CONN_BILLING_TOKEN) < 32
        ):
            problems.append("CONN_BILLING_TOKEN must be at least 32 characters")
        return problems

    @model_validator(mode="after")
    def _refuse_unsafe_production(self) -> "Settings":
        if self.is_production:
            problems = self.validate_production()
            if problems:
                raise ValueError("Unsafe production configuration: " + "; ".join(problems))
        return self


def _encryption_key_problems(raw: str) -> list[str]:
    problems: list[str] = []
    seen: set[str] = set()
    for item in raw.split(","):
        key_id, _, b64 = item.strip().partition(":")
        if not _KEY_ID.match(key_id):
            problems.append("CONNECTOR_ENCRYPTION_KEYS key ids must match ^[a-z0-9]{1,8}$")
            continue
        if key_id in seen:
            problems.append("CONNECTOR_ENCRYPTION_KEYS key ids must be unique")
        seen.add(key_id)
        try:
            if len(base64.b64decode(b64, validate=True)) != 32:
                problems.append("CONNECTOR_ENCRYPTION_KEYS keys must decode to exactly 32 bytes")
        except (binascii.Error, ValueError):
            problems.append("CONNECTOR_ENCRYPTION_KEYS keys must be base64")
    return problems


@lru_cache
def get_settings() -> Settings:
    return Settings()
