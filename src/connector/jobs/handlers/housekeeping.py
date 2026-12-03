"""Housekeeping jobs (LLD 11). All are idempotent: running one twice does the same as running it once.

| kind             | when (IST)            | what                                                                      |
| partitions       | daily 02:10           | create tool_calls partitions 3 months ahead; drop those past retention     |
| purge_sweep      | daily 02:30           | purge anything left for tombstoned users (a stale token, a crashed purge)  |
| rekey            | daily 03:00 + manual  | re-encrypt every sealed value that is not on the current key               |
| idempotency_gc   | hourly                | delete idempotency keys past their route's TTL                             |
| table_counts     | weekly                | log row counts (no DDL, no VACUUM: autovacuum does that)                   |
"""

from datetime import timedelta

import structlog

from connector.jobs.handlers import JobContext, job_handler

log = structlog.get_logger("connector.housekeeping")

PARTITIONS_AHEAD = 3
DAY_SECONDS = 86400
# Routes whose idempotency rows live 10 minutes (the OAuth start routes, api/idempotency.py): a scope ends with the
# route template. Every other route keeps its rows 24 hours.
SHORT_TTL_SUFFIXES = {"/connect": 600, "/reconnect": 600}
SWEEP_BATCH = 200
ACTION_BLOB_RETENTION = timedelta(
    days=30
)  # sealed args and results of ended actions; the row itself stays for support


@job_handler("partitions")
async def partitions(ctx: JobContext) -> None:
    deps = ctx.deps
    months = deps.audit_retention_months if deps is not None else 3
    created = await ctx.uow.maintenance.ensure_partitions(PARTITIONS_AHEAD)
    dropped = await ctx.uow.maintenance.drop_partitions(months, ctx.clock.now())
    log.info("partitions_done", created=created, dropped=dropped, retention_months=months)


@job_handler("purge_sweep")
async def purge_sweep(ctx: JobContext) -> None:
    deps = ctx.deps
    if deps is None or deps.purge_user is None:
        raise RuntimeError("the purge_sweep handler needs PurgeUser")
    users = await ctx.uow.deleted_users.needing_sweep(SWEEP_BATCH)
    day = ctx.clock.now().date().isoformat()
    swept = failed = 0
    for user_id in users:
        try:
            result = await deps.purge_user(
                user_id, f"sweep:{day}:{user_id}"
            )  # one inbox row per user and day
        except Exception as exc:  # one user failing never stops the others
            failed += 1
            log.warning("purge_sweep_user_failed", error=type(exc).__name__)
            continue
        swept += 0 if result.already_done else 1
    cleared = await ctx.uow.maintenance.clear_action_blobs(
        ctx.clock.now() - ACTION_BLOB_RETENTION, SWEEP_BATCH * 5
    )
    log.info(
        "purge_sweep_done",
        candidates=len(users),
        swept=swept,
        failed=failed,
        action_blobs_cleared=cleared,
    )
    if failed:
        raise RuntimeError(f"{failed} users could not be swept")  # the job retries with backoff


@job_handler("rekey")
async def rekey(ctx: JobContext) -> None:
    deps = ctx.deps
    if deps is None or deps.rekey is None:
        raise RuntimeError("the rekey handler needs ReencryptOldKeys")
    report = await deps.rekey()
    if report.left:
        log.error("rekey_rows_left", left=report.left)


@job_handler("idempotency_gc")
async def idempotency_gc(ctx: JobContext) -> None:
    deleted = await ctx.uow.maintenance.delete_expired_idempotency(
        ctx.clock.now(), default_ttl_s=DAY_SECONDS, short_suffixes=SHORT_TTL_SUFFIXES
    )
    log.info("idempotency_gc_done", deleted=deleted)


@job_handler("expire_actions")
async def expire_actions(ctx: JobContext) -> None:
    deps = ctx.deps
    if deps is None or deps.expire_actions is None:
        raise RuntimeError("the expire_actions handler needs ExpireActions")
    expired = await deps.expire_actions()
    if expired:
        log.info("actions_expired", count=expired)


@job_handler("stuck_actions")
async def stuck_actions(ctx: JobContext) -> None:
    deps = ctx.deps
    if deps is None or deps.stuck_actions is None:
        raise RuntimeError("the stuck_actions handler needs StuckActions")
    await deps.stuck_actions()


@job_handler("table_counts")
async def table_counts(ctx: JobContext) -> None:
    counts = await ctx.uow.maintenance.table_counts()
    log.info("table_counts", **counts)
