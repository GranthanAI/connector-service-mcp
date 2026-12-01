"""The dead-letter queue: build, list, replay and drop `connector.dlq` messages (LLD 10, runbook).

A message is parked as a JSON `DlqMessage` (original topic, partition, offset, key, base64 payload, short error,
attempts). Replay re-publishes the original payload to its original topic with the original key. Dropping means
committing past it; Kafka keeps the bytes until retention removes them.
"""

import base64
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime

from connector.adapters.kafka.schemas import DlqMessage

ERROR_MESSAGE_CHARS = 300


def build_dlq_message(
    *,
    topic: str,
    partition: int,
    offset: int,
    key: bytes | None,
    value: bytes,
    error: BaseException | None,
    attempts: int,
    now: datetime | None = None,
) -> DlqMessage:
    return DlqMessage(
        original_topic=topic,
        partition=partition,
        offset=offset,
        key=key.decode("utf-8", "replace") if key is not None else None,
        payload_b64=base64.b64encode(value).decode(),
        error_type=type(error).__name__ if error is not None else "Unknown",
        error_message=safe_error_text(error)[:ERROR_MESSAGE_CHARS],
        failed_at=now or datetime.now(UTC),
        attempts=attempts,
    )


def safe_error_text(error: BaseException | None) -> str:
    """Pydantic's own text quotes the input value, so for validation errors only field names and kinds are kept."""
    if error is None:
        return ""
    errors = getattr(error, "errors", None)
    if callable(errors):
        try:
            return "; ".join(
                f"{'.'.join(str(p) for p in e.get('loc', ()))}: {e.get('type', 'error')}"
                for e in errors()
            )
        except Exception:
            return "invalid message"
    return str(error)


def payload_of(message: DlqMessage) -> bytes:
    return base64.b64decode(message.payload_b64)


Republish = Callable[[str, bytes | None, bytes], Awaitable[None]]


async def replay_message(message: DlqMessage, republish: Republish) -> None:
    """Send the original payload back to its original topic, keyed as before."""
    key = message.key.encode() if message.key is not None else None
    await republish(message.original_topic, key, payload_of(message))
