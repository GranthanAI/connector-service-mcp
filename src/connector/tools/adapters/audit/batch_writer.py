"""AuditSink: a buffered writer for the tool-call audit rows (LLD 6.8, D6). Never on the request's hot path.

`record()` is non-blocking: it puts the row on a bounded queue (10,000) and returns. When the queue is full the row is
dropped and `connector_audit_dropped_total` goes up. A background task flushes every second or every 100 rows with
one multi-row INSERT into `tool_calls`, one `last_used_at` update per distinct connection, and (best effort, after the
commit) one `connector.tool.called` Kafka message per row. `stop()` flushes what is queued within 5 seconds.
Rows carry metadata only: never arguments, content or tokens.
"""

import asyncio
import contextlib
from collections.abc import Awaitable, Callable, Sequence

import structlog

from connector.platform.observability import AUDIT_DROPPED
from connector.platform.ports import UnitOfWork
from connector.platform.records import ToolCallRecord

log = structlog.get_logger("connector.audit")
QUEUE_SIZE = 10_000
BATCH_ROWS = 100
FLUSH_EVERY_S = 1.0
STOP_LIMIT_S = 5.0

Publisher = Callable[[Sequence[ToolCallRecord]], Awaitable[None]]


class AuditBatchWriter:
    def __init__(
        self,
        uow_factory: Callable[[], UnitOfWork],
        publisher: Publisher | None = None,
        *,
        queue_size: int = QUEUE_SIZE,
        batch_rows: int = BATCH_ROWS,
        flush_every_s: float = FLUSH_EVERY_S,
    ) -> None:
        self._uow_factory = uow_factory
        self._publisher = publisher
        self._queue: asyncio.Queue[ToolCallRecord] = asyncio.Queue(maxsize=queue_size)
        self._batch_rows = batch_rows
        self._flush_every = flush_every_s
        self._task: asyncio.Task[None] | None = None
        self._stopping = False

    def record(self, row: ToolCallRecord) -> None:
        try:
            self._queue.put_nowait(row)
        except asyncio.QueueFull:
            AUDIT_DROPPED.inc()  # the chat matters more than the audit row; this is alerted on

    @property
    def pending(self) -> int:
        return self._queue.qsize()

    async def start(self) -> None:
        if self._task is None:
            self._stopping = False
            self._task = asyncio.create_task(self._run(), name="audit-writer")

    async def stop(self) -> None:
        """Flush what is queued (within 5 s), then end the background task."""
        self._stopping = True
        task, self._task = self._task, None
        if task is not None:
            try:
                await asyncio.wait_for(task, STOP_LIMIT_S)
            except TimeoutError:
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task
                log.error("audit_flush_timed_out", pending=self._queue.qsize())

    async def flush_now(self) -> int:
        """Write everything currently queued (used by stop and by tests)."""
        written = 0
        while not self._queue.empty():
            batch = self._take(self._batch_rows)
            await self._write(batch)
            written += len(batch)
        return written

    def _take(self, limit: int) -> list[ToolCallRecord]:
        batch: list[ToolCallRecord] = []
        while len(batch) < limit and not self._queue.empty():
            batch.append(self._queue.get_nowait())
        return batch

    async def _run(self) -> None:
        while not self._stopping or not self._queue.empty():
            batch: list[ToolCallRecord] = []
            deadline = asyncio.get_running_loop().time() + self._flush_every
            while len(batch) < self._batch_rows:
                left = deadline - asyncio.get_running_loop().time()
                if left <= 0 or (self._stopping and self._queue.empty()):
                    break
                try:
                    batch.append(await asyncio.wait_for(self._queue.get(), min(left, 0.1)))
                except TimeoutError:
                    continue  # short slices, so stop() is noticed within 0.1 s and a half-full batch is still written
            if batch:
                await self._write(batch)

    async def _write(self, batch: list[ToolCallRecord]) -> None:
        try:
            async with self._uow_factory() as uow:
                await uow.tool_calls.insert_many(batch)
                latest: dict[object, ToolCallRecord] = {}
                for row in batch:
                    if row.connection_id is not None and (
                        row.connection_id not in latest or row.at > latest[row.connection_id].at
                    ):
                        latest[row.connection_id] = row
                for row in latest.values():
                    assert row.connection_id is not None
                    await uow.connections.touch([row.connection_id], row.at)
                await uow.commit()
        except Exception as exc:
            AUDIT_DROPPED.inc(len(batch))  # these rows are lost; the metric says how many
            log.error("audit_write_failed", rows=len(batch), error=type(exc).__name__)
            return
        if self._publisher is not None:
            try:
                await self._publisher(batch)
            except Exception as exc:  # analytics only: a lost message is acceptable
                log.warning("tool_called_publish_failed", rows=len(batch), error=type(exc).__name__)
