"""The `revoke` job. Phase 3 stub: it only proves the sealed payload is readable, deletes it and finishes.

Phase 4 adds the real revoke at the app (GitHub grant API or RFC 7009), with backoff over 24 h and 6 attempts.
The payload (the user's tokens, still encrypted) is deleted when the job ends either way.
"""

import json

import structlog

from connector.app.aad import aad_job_payload
from connector.jobs.handlers import JobContext, job_handler

log = structlog.get_logger("connector.revoke")


@job_handler("revoke")
async def revoke(ctx: JobContext) -> None:
    job = ctx.job
    try:
        if job.payload_sealed is not None and job.dedupe_key is not None:
            plain = ctx.cipher.decrypt(
                job.payload_sealed, aad_job_payload(job.kind, job.dedupe_key)
            )
            json.loads(plain)  # readable and well-formed; nothing is sent anywhere in Phase 3
            log.info("revoke_stub", job_id=job.id, app_id=job.payload.get("app_id"))
    finally:
        await ctx.uow.jobs.clear_payload(job.id)
