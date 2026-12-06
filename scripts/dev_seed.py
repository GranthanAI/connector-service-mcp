"""Dev helper: insert a connection with dummy, correctly sealed tokens for a user, without any OAuth round trip.

    uv run python -m scripts.dev_seed --user <uuid>                 # a Notion-style connection (no revoke call)
    uv run python -m scripts.dev_seed --user <uuid> --app notion --audit-rows 3

Notion has `revoke_kind: none`, so purging or disconnecting such a connection never calls anything outside this
machine. GitHub's catalogue entry revokes at GitHub; seeding it is refused unless you pass --allow-revoke-call
(a later purge would then send the dummy token to api.github.com). Refuses to run unless ENV=dev. Prints ids only,
never a token.
"""

import argparse
import asyncio
import sys
import uuid
from datetime import timedelta

from connector.connections.domain import ConnStatus
from connector.connectors.domain import revokes_at_app
from connector.platform.aad import aad_credentials
from connector.platform.records import ConnectionRecord, CredentialRecord, ToolCallRecord
from connector.platform.settings import get_settings
from connector.platform.wiring import build_container


async def seed(user: uuid.UUID, app_id: str, audit_rows: int, allow_revoke_call: bool) -> int:
    settings = get_settings()
    if settings.ENV.strip().lower() != "dev":
        print("refusing: ENV is not dev", file=sys.stderr)
        return 2
    container = build_container(settings)
    try:
        app = container.catalog.app(app_id)
        if revokes_at_app(app) and not allow_revoke_call:
            print(
                f"refusing: {app_id} revokes at the app, so a purge would call it with a dummy token. "
                "Use --app notion, or pass --allow-revoke-call.",
                file=sys.stderr,
            )
            return 2
        now = container.clock.now()
        conn_id = container.ids.new()
        async with container.uow_factory() as uow:
            await uow.connections.insert(
                ConnectionRecord(
                    conn_id,
                    user,
                    app_id,
                    ConnStatus.ACTIVE,
                    container.catalog.version,
                    now,
                    account_label="dev-seed account",
                    account_ref="dev-seed",
                    first_authorized_at=now,
                )  # fmt: skip
            )
            await uow.credentials.upsert(
                CredentialRecord(
                    conn_id,
                    container.cipher.encrypt(
                        b"dev-seed-access", aad_credentials(conn_id, user, "access")
                    ),
                    container.cipher.encrypt(
                        b"dev-seed-refresh", aad_credentials(conn_id, user, "refresh")
                    ),
                    now + timedelta(hours=8),
                    now,
                )
            )
            if audit_rows:
                await uow.tool_calls.insert_many(
                    [
                        ToolCallRecord(
                            container.ids.new(),
                            now - timedelta(seconds=i),
                            user,
                            conn_id,
                            app_id,
                            f"{app_id}__search",
                            "read",
                            "ok",
                            10,
                            20,
                            False,
                            "dev-seed",
                            None,
                        )  # fmt: skip
                        for i in range(audit_rows)
                    ]
                )
            await uow.commit()
        print(f"seeded connection {conn_id} ({app_id}) for user {user}; audit rows: {audit_rows}")
        return 0
    finally:
        await container.close()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--user", required=True, type=uuid.UUID)
    parser.add_argument("--app", default="notion")
    parser.add_argument("--audit-rows", type=int, default=0)
    parser.add_argument("--allow-revoke-call", action="store_true")
    args = parser.parse_args()
    return asyncio.run(seed(args.user, args.app, args.audit_rows, args.allow_revoke_call))


if __name__ == "__main__":
    sys.exit(main())
