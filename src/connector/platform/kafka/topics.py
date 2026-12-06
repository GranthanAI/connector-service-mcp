"""Every Kafka topic connector-service produces or consumes, in one place (scripts/topics.txt lists the same)."""

CONNECTED = "connector.connected"
DISCONNECTED = "connector.disconnected"
NEEDS_REAUTH = "connector.needs_reauth"
TOOL_CALLED = "connector.tool.called"
ACTION_DECIDED = "connector.action.decided"
DLQ = "connector.dlq"
USER_DELETED = "user.deleted"  # consumed (auth-service)

PRODUCED_TOPICS = [CONNECTED, DISCONNECTED, NEEDS_REAUTH, TOOL_CALLED, ACTION_DECIDED, DLQ]
CONSUMED_TOPICS = [USER_DELETED]
TOPICS = PRODUCED_TOPICS
