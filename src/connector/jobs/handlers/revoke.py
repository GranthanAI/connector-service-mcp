"""The `revoke` job: tell the app to drop the user's tokens (GitHub: delete the OAuth grant).

The sealed payload holds the tokens. It is decrypted only here, used for one call, and deleted when the job ends
either way: on success, or (by the runner) when the last attempt has failed. Attempts: 6, backing off from 1 minute
to about 24 hours. A 404 or 422 from the app counts as done (already revoked).
"""

import json
from datetime import datetime

import structlog

from connector.jobs.handlers import JobContext, job_handler
from connector.oauth.domain.tokens import TokenSet
from connector.platform.aad import aad_job_payload
from connector.platform.errors import AppMisconfigured

log = structlog.get_logger("connector.revoke")


@job_handler("revoke")
async def revoke(ctx: JobContext) -> None:
    job, deps = ctx.job, ctx.deps
    if deps is None:
        raise RuntimeError("the revoke handler needs the OAuth dependencies")
    app_id = str(job.payload.get("app_id", ""))
    connection_id = job.payload.get("connection_id")
    try:
        if job.payload_sealed is not None and job.dedupe_key is not None:
            plain = ctx.cipher.decrypt(
                job.payload_sealed, aad_job_payload(job.kind, job.dedupe_key)
            )
            data = json.loads(plain)
            expires = data.get("expires_at")
            tokens = TokenSet(
                data["access_token"],
                data.get("refresh_token"),
                datetime.fromisoformat(expires) if expires else None,
                None,
            )
            app = deps.catalog.app(app_id)
            if app.revoke_kind is None:
                raise AppMisconfigured("this app has no revoke method")
            client = await deps.clients.client_for(app)
            meta = await deps.discovery.discover(app)
            await deps.token_endpoint.revoke(app, client, meta, tokens)
    except Exception:
        if job.attempts >= job.max_attempts:
            log.error("revoke_gave_up", app_id=app_id, connection_id=connection_id)
        raise
    await ctx.uow.jobs.clear_payload(job.id)
    log.info("revoked", app_id=app_id, connection_id=connection_id)
