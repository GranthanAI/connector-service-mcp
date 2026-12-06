"""The `proactive_refresh` job (every 5 minutes): refresh tokens before anyone needs them.

Two selections, at most 200 connections per run, oldest refresh first:
  (a) used in the last 7 days whose access token expires within 10 minutes, so the first call after a quiet hour does
      not wait for a refresh;
  (b) active connections with a refresh token that has not been refreshed for 21 days. Notion's refresh tokens expire
      after 30 days without a successful refresh, so a connection nobody uses would otherwise log itself out.
Each refresh goes through TokenService (the same per-connection lock, rotation handling and failure rules as a
refresh on demand). One connection failing never stops the others.
"""

from datetime import timedelta

import structlog

from connector.jobs.handlers import JobContext, job_handler
from connector.platform.errors import ConnectorError

log = structlog.get_logger("connector.proactive_refresh")
BATCH = 200
USED_WITHIN = timedelta(days=7)
EXPIRES_WITHIN = timedelta(minutes=10)
IDLE_AFTER = timedelta(days=21)


@job_handler("proactive_refresh")
async def proactive_refresh(ctx: JobContext) -> None:
    deps = ctx.deps
    if deps is None or deps.token_service is None:
        raise RuntimeError("the proactive_refresh handler needs the token service")
    now = ctx.clock.now()
    candidates = await ctx.uow.connections.refresh_candidates(
        used_since=now - USED_WITHIN,
        expiring_before=now + EXPIRES_WITHIN,
        idle_before=now - IDLE_AFTER,
        limit=BATCH,
    )
    refreshed = failed = 0
    for conn in candidates:
        try:
            await deps.token_service.get_fresh_token(conn, force=True)
            refreshed += 1
        except ConnectorError as exc:
            failed += 1
            log.info(
                "proactive_refresh_failed",
                app_id=conn.app_id,
                connection_id=str(conn.id),
                code=exc.code,
            )
        except Exception as exc:
            failed += 1
            log.warning("proactive_refresh_error", app_id=conn.app_id, error=type(exc).__name__)
    log.info(
        "proactive_refresh_done", candidates=len(candidates), refreshed=refreshed, failed=failed
    )
