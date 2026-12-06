"""Outbox relay: publishes committed outbox rows to Kafka (batches of 200, FOR UPDATE SKIP LOCKED).

Safe with several relays: each locks its own rows, so two relays never publish the same row. A row is marked sent
only after the broker acknowledged it, and the marking commits with the unlocking. Delivery is therefore
at-least-once: a crash between the broker's ack and the commit republishes that batch, and consumers drop the
duplicates through their inbox (event_id). Broker errors roll the batch back, so rows stay unsent and go out after
the broker returns; the loop backs off 1 s, 2 s ... up to 30 s.
"""

import asyncio
import contextlib
import time
from collections.abc import Callable

import structlog

from connector.platform.kafka.producer import KafkaProducer
from connector.platform.observability import OUTBOX_LAG_SECONDS
from connector.platform.ports import Clock, UnitOfWork

log = structlog.get_logger("connector.outbox")
BATCH = 200


class OutboxRelay:
    def __init__(
        self,
        uow_factory: Callable[[], UnitOfWork],
        producer: KafkaProducer,
        clock: Clock,
        *,
        batch_size: int = BATCH,
        idle_sleep: float = 0.2,
        max_backoff: float = 30.0,
    ) -> None:
        self._uow_factory = uow_factory
        self._producer = producer
        self._clock = clock
        self._batch = batch_size
        self._idle = idle_sleep
        self._max_backoff = max_backoff
        self.last_ok_at: float | None = (
            None  # monotonic time of the last loop that ended without an error
        )

    async def relay_once(self) -> int:
        """Publish one batch. Returns how many rows were sent. Raises on a broker error (nothing is marked sent)."""
        async with self._uow_factory() as uow:
            rows = await uow.outbox.fetch_unpublished(self._batch)
            now = self._clock.now()
            created = [r.created_at for r in rows if r.created_at is not None]
            OUTBOX_LAG_SECONDS.set((now - min(created)).total_seconds() if created else 0.0)
            if not rows:
                return 0
            futures = [
                await self._producer.send(
                    r.record.topic, r.record.key.encode(), r.record.payload, r.record.headers
                )
                for r in rows
            ]
            await self._producer.flush()
            await asyncio.gather(*futures)
            await uow.outbox.mark_published([r.id for r in rows], now)
            await uow.commit()
            return len(rows)

    async def run(self, stop: asyncio.Event) -> None:
        delay = 1.0
        log.info("outbox_relay_started")
        while not stop.is_set():
            try:
                sent = await self.relay_once()
                self.last_ok_at = time.monotonic()
                delay = 1.0
                if sent == 0:
                    await _wait(stop, self._idle)
            except Exception as exc:
                log.warning("outbox_relay_failed", error=type(exc).__name__, retry_in_s=delay)
                await _wait(stop, delay)
                delay = min(delay * 2, self._max_backoff)
        log.info("outbox_relay_stopped")


async def _wait(stop: asyncio.Event, seconds: float) -> None:
    with contextlib.suppress(TimeoutError):
        await asyncio.wait_for(stop.wait(), seconds)
