"""Queue a `revoke` job: the user's tokens move, still encrypted, into the job's sealed payload so the app can be told
later (with retries). Used by Disconnect, and by CompleteConnect for tokens it must not keep (a lost race)."""

import json
from datetime import datetime
from uuid import UUID

from connector.oauth.domain.tokens import TokenSet
from connector.platform.aad import aad_job_payload
from connector.platform.ports import SecretCipher, UnitOfWork

REVOKE_ATTEMPTS = 6


async def queue_revoke(
    uow: UnitOfWork,
    cipher: SecretCipher,
    now: datetime,
    *,
    ref_id: UUID,
    user_id: UUID,
    app_id: str,
    tokens: TokenSet,
    connection_id: UUID | None = None,
) -> None:
    """`ref_id` makes the job unique (the connection id, or a fresh id for tokens that never became a connection)."""
    dedupe = f"revoke:{ref_id}"
    payload = json.dumps(
        {
            "access_token": tokens.access_token,
            "refresh_token": tokens.refresh_token,
            "expires_at": tokens.expires_at.isoformat() if tokens.expires_at else None,
        }
    ).encode()
    await uow.jobs.enqueue(
        "revoke",
        {
            "connection_id": str(connection_id) if connection_id else None,
            "user_id": str(user_id),
            "app_id": app_id,
        },
        now,
        dedupe_key=dedupe,
        payload_sealed=cipher.encrypt(payload, aad_job_payload("revoke", dedupe)),
        max_attempts=REVOKE_ATTEMPTS,
    )
