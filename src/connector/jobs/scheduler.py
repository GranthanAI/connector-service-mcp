"""Recurring jobs. Every replica ticks; a unique dedupe key per time slot makes each slot enqueue exactly once.

The dedupe key is `{kind}:{slot start}` (the (kind, run_key) of LLD 11). Times for daily jobs are IST.
"""

import asyncio
import contextlib
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, time, timedelta

import structlog

from connector.platform.calendar import IST
from connector.platform.ports import Clock, UnitOfWork

log = structlog.get_logger("connector.scheduler")


@dataclass(frozen=True)
class Recurring:
    kind: str
    every: timedelta | None = None  # every N seconds, aligned to the epoch
    daily_at: str | None = None  # "02:10 IST"

    def __post_init__(self) -> None:
        if (self.every is None) == (self.daily_at is None):
            raise ValueError("give exactly one of every or daily_at")


def _clock_time(spec: str) -> time:
    hhmm, _, zone = spec.partition(" ")
    if zone != "IST":
        raise ValueError(f"only IST times are supported, got {spec!r}")
    hours, minutes = hhmm.split(":")
    return time(int(hours), int(minutes))


def slot_start(job: Recurring, now: datetime) -> datetime:
    """Start of the slot `now` falls in, in UTC."""
    if now.tzinfo is None:
        raise ValueError("now must be timezone-aware")
    if job.every is not None:
        step = int(job.every.total_seconds())
        epoch = int(now.timestamp())
        return datetime.fromtimestamp(epoch - epoch % step, UTC)
    assert job.daily_at is not None
    local = now.astimezone(IST)
    start = datetime.combine(local.date(), _clock_time(job.daily_at), tzinfo=IST)
    if start > local:
        start -= timedelta(days=1)
    return start.astimezone(UTC)


class Scheduler:
    def __init__(
        self,
        uow_factory: Callable[[], UnitOfWork],
        clock: Clock,
        jobs: Sequence[Recurring] = (),
        *,
        max_attempts: Callable[[str], int] = lambda kind: 10,
        tick_seconds: float = 15.0,
    ) -> None:
        self._uow_factory = uow_factory
        self._clock = clock
        self._jobs = list(jobs)
        self._max_attempts = max_attempts
        self._tick = tick_seconds

    async def tick(self) -> int:
        """Enqueue the current slot of every recurring job. Returns how many were newly enqueued."""
        now = self._clock.now()
        enqueued = 0
        async with self._uow_factory() as uow:
            for job in self._jobs:
                slot = slot_start(job, now)
                added = await uow.jobs.enqueue(
                    job.kind,
                    {"slot": slot.isoformat()},
                    now,
                    dedupe_key=f"{job.kind}:{slot.isoformat()}",
                    max_attempts=self._max_attempts(job.kind),
                )
                enqueued += int(added)
            await uow.commit()
        return enqueued

    async def run(self, stop: asyncio.Event) -> None:
        log.info("scheduler_started", jobs=[j.kind for j in self._jobs])
        while not stop.is_set():
            try:
                await self.tick()
            except Exception as exc:
                log.warning("scheduler_error", error=type(exc).__name__)
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(stop.wait(), self._tick)
        log.info("scheduler_stopped")
