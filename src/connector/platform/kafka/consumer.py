"""KafkaEventConsumer: at-least-once delivery, exactly-once effects (copied from billing-service and adapted).

Handler contract
----------------
* The handler opens its own unit of work and records the `event_id` in `processed_events` inside it (the last
  transaction of its work). A redelivered message then does nothing, or only what is left.
* The offset is committed only after the handler returned. A crash in between redelivers the message.
* A failing message is retried in place with backoff 1, 5, 30, 120, 600 s (5 attempts). The sleeps end at once when
  the consumer is asked to stop; that message is then left uncommitted and redelivered after the restart.
* After the last attempt the message goes to `connector.dlq` (JSON, with the original bytes) and the offset moves on.
  A message that cannot be decoded, or whose user id is malformed, is dead-lettered at once without retries.
* Messages of one partition are handled one at a time, in order.
"""

import asyncio
import contextlib
from collections.abc import Awaitable, Callable

import structlog
from aiokafka import AIOKafkaConsumer, ConsumerRecord, TopicPartition
from aiokafka.structs import OffsetAndMetadata

from connector.platform.kafka import topics as topic_names
from connector.platform.kafka.dlq import build_dlq_message
from connector.platform.kafka.producer import KafkaProducer
from connector.platform.observability import CONSUMER_ERRORS, DLQ_MESSAGES

log = structlog.get_logger("connector.consumer")

MAX_ATTEMPTS = 5
BACKOFF_SECONDS = (1.0, 5.0, 30.0, 120.0, 600.0)  # the delay after attempt 1, 2, ...
LOOP_BACKOFF = (1.0, 30.0)  # after an error in the loop itself: 1 s doubling to 30 s


class KafkaEventConsumer[T]:
    def __init__(
        self,
        *,
        bootstrap_servers: str,
        client_id: str,
        topics: list[str],
        group_id: str,
        decoder: Callable[[str, bytes], T],
        handler: Callable[[T], Awaitable[None]],
        producer: KafkaProducer,
        dlq_topic: str = topic_names.DLQ,
        backoff: tuple[float, ...] = BACKOFF_SECONDS,
        max_attempts: int = MAX_ATTEMPTS,
        loop_backoff: tuple[float, float] = LOOP_BACKOFF,
    ) -> None:
        self._topics = topics
        self._group_id = group_id
        self._decoder = decoder
        self._handler = handler
        self._producer = producer
        self._dlq = dlq_topic
        self._backoff = backoff
        self._max_attempts = max_attempts
        self._loop_backoff = loop_backoff
        self.failing: str | None = (
            None  # the loop error's class name while the loop is failing (for /readyz)
        )
        self._stop: asyncio.Event | None = None
        self.group_id = group_id
        self._consumer = AIOKafkaConsumer(
            *topics,
            bootstrap_servers=bootstrap_servers,
            client_id=client_id,
            group_id=group_id,
            enable_auto_commit=False,
            auto_offset_reset="earliest",
        )

    @property
    def assigned(self) -> bool:
        """True once the group coordinator has given this consumer at least one partition."""
        return bool(self._consumer.assignment())

    async def lag(self) -> dict[tuple[str, int], int]:
        """Messages behind per assigned partition: end offset minus the committed offset (or the start when none)."""
        tps = list(self._consumer.assignment())
        if not tps:
            return {}
        ends = await self._consumer.end_offsets(tps)
        starts = await self._consumer.beginning_offsets(tps)
        out: dict[tuple[str, int], int] = {}
        for tp in tps:
            committed = await self._consumer.committed(tp)
            start = committed if committed is not None else starts[tp]
            out[(tp.topic, tp.partition)] = max(ends[tp] - start, 0)
        return out

    # --- one message ---

    async def _to_dlq(
        self, msg: ConsumerRecord[bytes, bytes], error: BaseException | None, attempts: int
    ) -> None:
        body = build_dlq_message(
            topic=msg.topic,
            partition=msg.partition,
            offset=msg.offset,
            key=msg.key,
            value=msg.value,
            error=error,
            attempts=attempts,
        )
        future = await self._producer.send(self._dlq, msg.key, body.model_dump_json().encode())
        await future
        DLQ_MESSAGES.labels(topic=msg.topic).inc()
        log.warning(
            "dead_lettered",
            topic=msg.topic,
            partition=msg.partition,
            offset=msg.offset,
            error_type=body.error_type,
            attempts=attempts,
        )

    async def _commit(self, msg: ConsumerRecord[bytes, bytes]) -> None:
        tp = TopicPartition(msg.topic, msg.partition)
        await self._consumer.commit({tp: OffsetAndMetadata(msg.offset + 1, "")})

    async def _sleep(self, seconds: float) -> bool:
        """Wait; False when the consumer was asked to stop meanwhile."""
        stop = self._stop
        if stop is None:
            await asyncio.sleep(seconds)
            return True
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(stop.wait(), seconds)
        return not stop.is_set()

    async def process(self, msg: ConsumerRecord[bytes, bytes]) -> bool:
        """Handle one message. False when stopped during a backoff (not committed, redelivered later)."""
        try:
            event = self._decoder(msg.topic, msg.value)
        except Exception as exc:
            log.warning(
                "decode_failed", topic=msg.topic, offset=msg.offset, error=type(exc).__name__
            )
            await self._to_dlq(msg, exc, 1)
            await self._commit(msg)
            return True
        attempts = 0
        while True:
            attempts += 1
            try:
                await self._handler(event)
                break
            except Exception as exc:
                log.warning(
                    "handler_failed",
                    topic=msg.topic,
                    offset=msg.offset,
                    attempt=attempts,
                    error=type(exc).__name__,
                )
                if attempts >= self._max_attempts:
                    await self._to_dlq(msg, exc, attempts)
                    break
                if not await self._sleep(self._backoff[min(attempts - 1, len(self._backoff) - 1)]):
                    return False
        await self._commit(msg)
        return True

    async def _drain_partition(self, records: list[ConsumerRecord[bytes, bytes]]) -> None:
        for msg in records:
            if not await self.process(msg):
                return  # stopped: the rest is redelivered

    # --- loop ---

    async def run(self, stop: asyncio.Event) -> None:
        """Poll until `stop`. Nothing that goes wrong in here ends the task: errors are logged and counted, and the
        loop retries from the last commit after 1 s, doubling to 30 s."""
        self._stop = stop
        delay = self._loop_backoff[0]
        started = False
        try:
            while not stop.is_set():
                try:
                    if not started:
                        await self._consumer.start()
                        started = True
                    batch = await self._consumer.getmany(timeout_ms=500, max_records=100)
                    if batch:
                        await asyncio.gather(*(self._drain_partition(r) for r in batch.values()))
                    if self.failing is not None:
                        log.info(
                            "consumer_loop_recovered", topics=self._topics, group=self._group_id
                        )
                        self.failing = None
                    delay = self._loop_backoff[0]
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    name = type(exc).__name__
                    self.failing = name
                    CONSUMER_ERRORS.labels(
                        topic=",".join(sorted(self._topics))[:120], error=name
                    ).inc()
                    log.error(
                        "consumer_loop_error",
                        topics=self._topics,
                        group=self._group_id,
                        error=name,
                        detail=str(exc)[:300],
                    )
                    if started:
                        with contextlib.suppress(Exception):
                            assigned = self._consumer.assignment()
                            if assigned:
                                await self._consumer.seek_to_committed(*assigned)
                    with contextlib.suppress(TimeoutError):
                        await asyncio.wait_for(stop.wait(), delay)
                    delay = min(delay * 2, self._loop_backoff[1])
        finally:
            with contextlib.suppress(Exception):
                await self._consumer.stop()
