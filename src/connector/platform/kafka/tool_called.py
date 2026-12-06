"""connector.tool.called: one analytics message per audited tool call, produced after the audit rows are committed.
Best effort (no outbox): a lost message is acceptable. Metadata only, key = user id."""

from collections.abc import Sequence

from connector.platform.kafka.producer import KafkaProducer
from connector.platform.kafka.schemas import ConnectorToolCalled
from connector.platform.kafka.topics import TOOL_CALLED
from connector.platform.records import ToolCallRecord


class ToolCalledPublisher:
    def __init__(self, producer: KafkaProducer, topic_prefix: str = "") -> None:
        self._producer = producer
        self._topic = topic_prefix + TOOL_CALLED

    async def __call__(self, rows: Sequence[ToolCallRecord]) -> None:
        futures = []
        for row in rows:
            event = ConnectorToolCalled(
                event_id=row.id,
                occurred_at=row.at,
                correlation_id=row.trace_id,
                user_id=row.user_id,
                app_id=row.app_id,
                tool=row.tool,
                risk="write" if row.risk == "write" else "read",
                status=row.status,
                latency_ms=row.latency_ms,
                request_message_id=row.request_message_id,
            )
            key = str(row.user_id).encode() if row.user_id else None
            futures.append(
                await self._producer.send(
                    self._topic,
                    key,
                    event.model_dump_json().encode(),
                    {"event_type": TOOL_CALLED, "event_id": str(row.id)},
                )
            )
        await self._producer.flush()
        for future in futures:
            await future
