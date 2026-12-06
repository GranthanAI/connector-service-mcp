"""The `user.deleted` consumer: auth-service's event -> PurgeUser."""

from connector.connections.use_cases.purge import PurgeUser
from connector.platform.kafka import topics
from connector.platform.kafka.consumer import KafkaEventConsumer
from connector.platform.kafka.producer import KafkaProducer
from connector.platform.kafka.schemas import UserDeleted

GROUP_ID = "connector-user"


def decode_user_deleted(topic: str, payload: bytes) -> UserDeleted:
    """Lenient read of auth-service's message. Bad JSON, a wrong event type or a malformed user id raise here, and
    the consumer dead-letters the message at once instead of retrying it."""
    return UserDeleted.model_validate_json(payload)


def make_user_consumer(
    purge: PurgeUser,
    *,
    bootstrap_servers: str,
    producer: KafkaProducer,
    group_id: str = GROUP_ID,
    topic: str = topics.USER_DELETED,
    dlq_topic: str = topics.DLQ,
    backoff: tuple[float, ...] | None = None,
    client_id: str = "connector-user",
) -> KafkaEventConsumer[UserDeleted]:
    async def handle(event: UserDeleted) -> None:
        await purge(event.user_id, event.event_id)

    if backoff is None:
        return KafkaEventConsumer(
            bootstrap_servers=bootstrap_servers,
            client_id=client_id,
            topics=[topic],
            group_id=group_id,
            decoder=decode_user_deleted,
            handler=handle,
            producer=producer,
            dlq_topic=dlq_topic,
        )
    return KafkaEventConsumer(
        bootstrap_servers=bootstrap_servers,
        client_id=client_id,
        topics=[topic],
        group_id=group_id,
        decoder=decode_user_deleted,
        handler=handle,
        producer=producer,
        dlq_topic=dlq_topic,
        backoff=backoff,
    )
