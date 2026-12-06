"""The job runner: claims due jobs with a lease (FOR UPDATE SKIP LOCKED), runs their handlers, retries with backoff.

Backoff after a failed attempt n is 1 minute x 2^(n-1), capped at 6 hours. After `max_attempts` the job is `dead`
and a log line says so. A job whose worker died is re-claimed once its lease ends.
"""

import asyncio
import contextlib
from collections.abc import Callable, Mapping
from datetime import timedelta

import structlog

from connector.jobs.handlers import Handler, JobContext, JobDeps
from connector.platform.ports import Clock, SecretCipher, UnitOfWork
from connector.platform.records import JobRecord

log = structlog.get_logger("connector.jobs")
BASE_BACKOFF_S = 60
MAX_BACKOFF_S = 6 * 3600


def backoff_seconds(attempt: int) -> int:
    """Wait after a failed attempt (1 = the first try): 60, 120, 240 ... capped at 6 h."""
    return int(min(BASE_BACKOFF_S * 2 ** max(attempt - 1, 0), MAX_BACKOFF_S))


class JobRunner:
    def __init__(
        self,
        uow_factory: Callable[[], UnitOfWork],
        clock: Clock,
        cipher: SecretCipher,
        handlers: Mapping[str, Handler],
        *,
        lease_seconds: int = 120,
        batch: int = 5,
        poll_seconds: float = 1.0,
        deps: JobDeps | None = None,
    ) -> None:
        self._deps = deps
        self._uow_factory = uow_factory
        self._clock = clock
        self._cipher = cipher
        self._handlers = handlers
        self._lease = lease_seconds
        self._batch = batch
        self._poll = poll_seconds

    async def run_once(self) -> int:
        """Claim up to `batch` due jobs and run them. Returns how many were run."""
        async with self._uow_factory() as uow:
            claimed = await uow.jobs.claim(
                self._batch, self._clock.now(), self._lease, list(self._handlers)
            )
            await uow.commit()  # the lease is what keeps other workers off these jobs
        for job in claimed:
            await self._execute(job)
        return len(claimed)

    async def _execute(self, job: JobRecord) -> None:
        handler = self._handlers.get(job.kind)
        try:
            if handler is None:
                raise LookupError(f"no handler for job kind {job.kind!r}")
            async with self._uow_factory() as uow:
                await handler(JobContext(job, uow, self._clock, self._cipher, self._deps))
                await uow.jobs.complete(job.id)
                await uow.commit()
        except Exception as exc:
            retry_at = self._clock.now() + timedelta(seconds=backoff_seconds(job.attempts))
            async with self._uow_factory() as uow:
                await uow.jobs.retry_or_die(job.id, f"{type(exc).__name__}: {exc}", retry_at)
                if job.attempts >= job.max_attempts:
                    await uow.jobs.clear_payload(job.id)  # a dead job must not keep sealed tokens
                await uow.commit()
            if job.attempts >= job.max_attempts:
                log.error("job_dead", job_id=job.id, kind=job.kind, attempts=job.attempts)
            else:
                log.warning(
                    "job_failed",
                    job_id=job.id,
                    kind=job.kind,
                    attempt=job.attempts,
                    error=type(exc).__name__,
                )

    async def run(self, stop: asyncio.Event) -> None:
        log.info("job_runner_started")
        while not stop.is_set():
            try:
                ran = await self.run_once()
            except Exception as exc:
                log.warning("job_runner_error", error=type(exc).__name__)
                ran = 0
            if ran == 0:
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(stop.wait(), self._poll)
        log.info("job_runner_stopped")
