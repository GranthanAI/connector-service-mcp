"""OutboxEvent -> outbox row: validated against the strict schema, JSON bytes, key = user id."""

from connector.platform.events import OutboxEvent
from connector.platform.kafka.schemas import EVENT_MODELS
from connector.platform.records import OutboxRecord


class EventCodec:
    def __init__(self, topic_prefix: str = "") -> None:
        """`topic_prefix` is for tests (a throwaway `conn_test_<hex>.` namespace); production uses none."""
        self._prefix = topic_prefix

    def encode(self, event: OutboxEvent) -> OutboxRecord:
        model = EVENT_MODELS[event.event_type](
            event_id=event.event_id,
            occurred_at=event.occurred_at,
            correlation_id=event.correlation_id,
            **event.data,
        )
        return OutboxRecord(
            topic=self._prefix + event.event_type,
            key=str(event.user_id),
            event_type=event.event_type,
            payload=model.model_dump_json().encode(),
            headers={
                "event_type": event.event_type,
                "event_id": str(event.event_id),
                "correlation_id": event.correlation_id or "",
            },
        )
