"""Print the connector-service `.env` lines for running locally, through the ngrok tunnel, or in production.

    uv run python -m scripts.oauth_env local [--tunnel-domain <domain>]
    uv run python -m scripts.oauth_env tunnel <ngrok-domain>
    uv run python -m scripts.oauth_env prod <app-domain> [--api-domain <domain>]
    add --no-db to skip the check of Notion's registration

It prints only URLs, never a secret. It changes nothing: copy the lines into `.env` yourself. Below them, as comments, it
prints what to set on the GitHub OAuth app (an app has ONE callback, so local, tunnel and production each need their own
app), which origin to add in the Google console, and, when the database is reachable, a warning if Notion's registered client
lacks one of the redirect URIs (a client's redirect URIs are fixed at registration: add the URI, then register a new client).
"""

import argparse
import asyncio
import re
import sys
from dataclasses import dataclass, field

CALLBACK_PATH = "/api/v1/connectors/oauth/callback"
DIRECT_CALLBACK = "http://127.0.0.1:8011/connectors/v1/oauth/callback"  # the service itself, used by scripts.dev_connect
GATEWAY_CALLBACK = f"http://127.0.0.1:8080{CALLBACK_PATH}"  # through the local gateway
LOCAL_ORIGINS = ["http://localhost", "http://localhost:3000", "http://127.0.0.1:3000"]
HOST = re.compile(r"^(?=.{1,253}$)([a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z]{2,}$")


@dataclass(frozen=True)
class EnvPlan:
    mode: str
    frontend_url: str
    public_base_url: str
    callback: str
    extras: list[str]
    github_app: str
    github_callback: str
    google_origins: list[str]
    notes: list[str] = field(default_factory=list)

    @property
    def redirect_uris(self) -> list[str]:
        return list(dict.fromkeys([self.callback, *self.extras]))

    def env_lines(self) -> list[str]:
        return [
            f"FRONTEND_URL={self.frontend_url}",
            f"PUBLIC_BASE_URL={self.public_base_url}",
            f"OAUTH_CALLBACK_URL={self.callback}",
            f"OAUTH_EXTRA_REDIRECT_URIS={','.join(self.extras)}",
        ]


def clean_domain(value: str) -> str:
    domain = value.strip().lower().removeprefix("https://").removeprefix("http://").strip("/")
    if not HOST.match(domain):
        raise ValueError(
            f"{value!r} is not a domain name (no scheme, path or port: for example example.ngrok-free.app)"
        )
    return domain


def build(
    mode: str,
    domain: str | None = None,
    api_domain: str | None = None,
    tunnel_domain: str | None = None,
) -> EnvPlan:
    if mode == "local":
        tunnel = clean_domain(tunnel_domain) if tunnel_domain else None
        extras = [GATEWAY_CALLBACK, *([f"https://{tunnel}{CALLBACK_PATH}"] if tunnel else [])]
        notes = [
            "Notion registers once with every callback you will use: pass --tunnel-domain so the tunnel's is included."
        ]
        return EnvPlan(
            "local", "http://127.0.0.1:3000", "http://127.0.0.1:8080", DIRECT_CALLBACK, extras,
            "GranthanAI Connector (dev)", DIRECT_CALLBACK, LOCAL_ORIGINS, notes,
        )  # fmt: skip
    if mode == "tunnel":
        if not domain:
            raise ValueError("tunnel needs your ngrok domain")
        d = clean_domain(domain)
        callback = f"https://{d}{CALLBACK_PATH}"
        return EnvPlan(
            "tunnel", f"https://{d}", f"https://{d}", callback, [DIRECT_CALLBACK, GATEWAY_CALLBACK],
            "GranthanAI Connector (tunnel): a second GitHub app", callback, [*LOCAL_ORIGINS, f"https://{d}"],
            ["The tunnel only forwards /api to the gateway, so connecting works only once the gateway route exists (Prompt G).",
             "Stop the tunnel when you are not testing: it makes your dev stack reachable from the internet."],
        )  # fmt: skip
    if mode == "prod":
        if not domain:
            raise ValueError("prod needs the app domain")
        app = clean_domain(domain)
        api = clean_domain(api_domain) if api_domain else app
        callback = f"https://{api}{CALLBACK_PATH}"
        return EnvPlan(
            "prod", f"https://{app}", f"https://{api}", callback, [],
            "GranthanAI Connector (production)", callback, [f"https://{app}"],
            ["Use the PRODUCTION Google client (its own client id in GOOGLE_CLIENT_IDS) and a separate Notion registration.",
             "Set ENV=prod: the service then refuses to start if any URL above is not https or points at a dev host."],
        )  # fmt: skip
    raise ValueError(f"unknown mode {mode!r}: use local, tunnel or prod")


def notion_warning(plan: EnvPlan, registered: list[str] | None) -> str:
    """What to tell the owner about Notion's registered redirect URIs (None: not checked)."""
    if registered is None:
        return "Notion registration: not checked (database not reachable, or --no-db)."
    if not registered:
        return "Notion registration: no client yet. Register ONCE after these URLs are final: uv run python -m scripts.oauth_client register --app notion"
    missing = [u for u in plan.redirect_uris if u not in registered]
    if not missing:
        return "Notion registration: the current client already has every redirect URI above."
    return (
        "WARNING Notion registration: the current client was registered WITHOUT: "
        + ", ".join(missing)
        + ". Existing connections keep the old client; to use these URLs run uv run python -m scripts.oauth_client register --app notion"
        + " (new connections then use the new client)."
    )


async def registered_notion_uris() -> list[str] | None:
    """The current Notion client's redirect URIs from the database, or None when it cannot be read."""
    try:
        from connector.platform.db.engine import make_engine
        from connector.platform.db.uow import SqlUnitOfWork
        from connector.platform.settings import get_settings

        engine = make_engine(get_settings())
        try:
            async with asyncio.timeout(5):
                async with SqlUnitOfWork(engine) as uow:
                    rec = await uow.oauth_clients.get("notion")
        finally:
            await engine.dispose()
    except Exception:
        return None
    return list(rec.redirect_uris) if rec is not None else []


def render(plan: EnvPlan, notion: str) -> str:
    lines = [f"# connector-service .env for: {plan.mode}", *plan.env_lines(), ""]
    lines += [
        f"# GitHub: {plan.github_app}; set its callback to {plan.github_callback}",
        "#   (a GitHub OAuth app has ONE callback; CONNECTOR_GITHUB_CLIENT_ID and CONNECTOR_GITHUB_CLIENT_SECRET in .env must be that app's)",
        "# Google console, Authorized JavaScript origins: " + ", ".join(plan.google_origins),
        f"# {notion}",
        *[f"# note: {n}" for n in plan.notes],
    ]
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("mode", choices=["local", "tunnel", "prod"])
    parser.add_argument("domain", nargs="?")
    parser.add_argument("--api-domain")
    parser.add_argument("--tunnel-domain")
    parser.add_argument("--no-db", action="store_true")
    args = parser.parse_args(argv)
    try:
        plan = build(args.mode, args.domain, args.api_domain, args.tunnel_domain)
    except ValueError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    registered = None if args.no_db else asyncio.run(registered_notion_uris())
    print(render(plan, notion_warning(plan, registered)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
