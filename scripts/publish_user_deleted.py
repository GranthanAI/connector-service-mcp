"""Dev helper: publish a `user.deleted` message in auth-service's exact shape.

    uv run python -m scripts.publish_user_deleted --user <uuid>                    # a fresh event id
    uv run python -m scripts.publish_user_deleted --user <uuid> --event-id <uuid>   # the same event again (a duplicate)

Refuses to run unless ENV=dev. The topic is the REAL `user.deleted`, which billing-service, organisation-service and
others also read: use a user id that no other service knows (a fresh random uuid), so they see a no-op. The message
is the bare JSON auth-service builds, keyed by the user id: {event_type, schema_version "1.0", event_id,
occurred_at "YYYY-MM-DDTHH:MM:SSZ", user_id}; no correlation_id, no producer.
"""

import argparse
import asyncio
import json
import sys
import uuid
from datetime import UTC, datetime

from connector.platform.kafka.producer import KafkaProducer
from connector.platform.kafka.topics import USER_DELETED
from connector.platform.settings import get_settings


def user_deleted_event(user_id: uuid.UUID, event_id: uuid.UUID | None = None) -> dict[str, str]:
    """The same dict auth-service's user_deleted_event returns (app/services/account_deletion_service.py)."""
    return {
        "event_type": "user.deleted",
        "schema_version": "1.0",
        "event_id": str(event_id or uuid.uuid4()),
        "occurred_at": datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "user_id": str(user_id),
    }


async def publish(user_id: uuid.UUID, event_id: uuid.UUID | None) -> int:
    settings = get_settings()
    if settings.ENV.strip().lower() != "dev":
        print("refusing: ENV is not dev", file=sys.stderr)
        return 2
    event = user_deleted_event(user_id, event_id)
    producer = KafkaProducer(settings.KAFKA_BOOTSTRAP_SERVERS, "connector-dev-publish")
    try:
        future = await producer.send(
            USER_DELETED, str(user_id).encode(), json.dumps(event).encode()
        )
        await future
    finally:
        await producer.stop()
    print(f"published {USER_DELETED} event_id={event['event_id']} user_id={user_id}")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--user", required=True, type=uuid.UUID)
    parser.add_argument("--event-id", type=uuid.UUID, default=None)
    args = parser.parse_args()
    return asyncio.run(publish(args.user, args.event_id))


if __name__ == "__main__":
    sys.exit(main())
