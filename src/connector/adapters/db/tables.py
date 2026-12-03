"""SQLAlchemy Core tables. They must match the migrations; tests/integration/test_migrations.py compares them
with the live schema. Core only, no ORM."""

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql as pg

metadata = sa.MetaData()

conn_status = pg.ENUM("active", "needs_reauth", "revoked", name="conn_status", create_type=False)

oauth_clients = sa.Table(
    "oauth_clients",
    metadata,
    sa.Column("app_id", sa.Text, primary_key=True),
    sa.Column("client_id", sa.Text, primary_key=True),
    sa.Column("client_secret", pg.BYTEA),
    sa.Column("key_id", sa.Text),
    sa.Column("source", sa.Text, nullable=False),
    sa.Column("auth_server_meta", pg.JSONB, nullable=False),
    sa.Column("registered_at", pg.TIMESTAMP(timezone=True), nullable=False),
    sa.Column("redirect_uris", pg.ARRAY(sa.Text), nullable=False, server_default=sa.text("'{}'")),
    sa.Column("issuer", sa.Text, nullable=False, server_default=""),
    sa.Column("is_current", sa.Boolean, nullable=False, server_default=sa.true()),
    sa.Column("broken_at", pg.TIMESTAMP(timezone=True)),
)

connections = sa.Table(
    "connections",
    metadata,
    sa.Column("id", pg.UUID(as_uuid=True), primary_key=True),
    sa.Column("user_id", pg.UUID(as_uuid=True), nullable=False),
    sa.Column("app_id", sa.Text, nullable=False),
    sa.Column("status", conn_status, nullable=False),
    sa.Column("account_label", sa.Text),
    sa.Column("account_ref", sa.Text),
    sa.Column("scopes", sa.Text),
    sa.Column("catalog_version", sa.Text, nullable=False),
    sa.Column("created_at", pg.TIMESTAMP(timezone=True), nullable=False),
    sa.Column("last_used_at", pg.TIMESTAMP(timezone=True)),
    sa.Column("needs_reauth_since", pg.TIMESTAMP(timezone=True)),
    sa.Column("revoked_at", pg.TIMESTAMP(timezone=True)),
    sa.Column("oauth_client_id", sa.Text),
    sa.Column("first_authorized_at", pg.TIMESTAMP(timezone=True)),
)

credentials = sa.Table(
    "credentials",
    metadata,
    sa.Column(
        "connection_id", pg.UUID(as_uuid=True), sa.ForeignKey("connections.id"), primary_key=True
    ),
    sa.Column("access_token", pg.BYTEA, nullable=False),
    sa.Column("refresh_token", pg.BYTEA),
    sa.Column("key_id", sa.Text, nullable=False),
    sa.Column("expires_at", pg.TIMESTAMP(timezone=True)),
    sa.Column("updated_at", pg.TIMESTAMP(timezone=True), nullable=False),
)

connection_events = sa.Table(
    "connection_events",
    metadata,
    sa.Column("id", pg.UUID(as_uuid=True), primary_key=True),
    sa.Column(
        "connection_id", pg.UUID(as_uuid=True), sa.ForeignKey("connections.id"), nullable=False
    ),
    sa.Column("user_id", pg.UUID(as_uuid=True)),
    sa.Column("kind", sa.Text, nullable=False),
    sa.Column("details", pg.JSONB, nullable=False, server_default=sa.text("'{}'")),
    sa.Column("correlation_id", sa.Text),
    sa.Column("at", pg.TIMESTAMP(timezone=True), nullable=False),
)

processed_events = sa.Table(
    "processed_events",
    metadata,
    sa.Column("consumer", sa.Text, primary_key=True),
    sa.Column("event_id", sa.Text, primary_key=True),
    sa.Column(
        "processed_at", pg.TIMESTAMP(timezone=True), nullable=False, server_default=sa.func.now()
    ),
)

deleted_users = sa.Table(
    "deleted_users",
    metadata,
    sa.Column("user_id", pg.UUID(as_uuid=True), primary_key=True),
    sa.Column("event_id", sa.Text, nullable=False),
    sa.Column("deleted_at", pg.TIMESTAMP(timezone=True), nullable=False),
    sa.Column("purged_at", pg.TIMESTAMP(timezone=True)),
)

action_status = pg.ENUM(
    "pending",
    "approved",
    "denied",
    "expired",
    "done",
    "failed",
    name="action_status",
    create_type=False,
)

pending_actions = sa.Table(
    "pending_actions",
    metadata,
    sa.Column("id", pg.UUID(as_uuid=True), primary_key=True),
    sa.Column("user_id", pg.UUID(as_uuid=True), nullable=False),
    sa.Column(
        "connection_id", pg.UUID(as_uuid=True), sa.ForeignKey("connections.id"), nullable=False
    ),
    sa.Column("tool", sa.Text, nullable=False),
    sa.Column("args", pg.BYTEA, nullable=False),
    sa.Column("key_id", sa.Text, nullable=False),
    sa.Column("summary", sa.Text, nullable=False),
    sa.Column("status", action_status, nullable=False),
    sa.Column("result", pg.BYTEA),
    sa.Column("error_code", sa.Text),
    sa.Column("request_message_id", sa.Text),
    sa.Column("conversation_id", sa.Text),
    sa.Column("created_at", pg.TIMESTAMP(timezone=True), nullable=False),
    sa.Column("expires_at", pg.TIMESTAMP(timezone=True), nullable=False),
    sa.Column("decided_at", pg.TIMESTAMP(timezone=True)),
    sa.Column("forced_args_applied", sa.Boolean, nullable=False, server_default=sa.false()),
    sa.Column("result_url", sa.Text),
    sa.Column("call_started_at", pg.TIMESTAMP(timezone=True)),
)

outbox = sa.Table(
    "outbox",
    metadata,
    sa.Column("id", sa.BigInteger, primary_key=True, autoincrement=True),
    sa.Column("topic", sa.Text, nullable=False),
    sa.Column("key", sa.Text, nullable=False),
    sa.Column("event_type", sa.Text, nullable=False),
    sa.Column("payload", pg.BYTEA, nullable=False),
    sa.Column("headers", pg.JSONB, nullable=False, server_default=sa.text("'{}'")),
    sa.Column(
        "created_at", pg.TIMESTAMP(timezone=True), nullable=False, server_default=sa.func.now()
    ),
    sa.Column("published_at", pg.TIMESTAMP(timezone=True)),
)

idempotency_keys = sa.Table(
    "idempotency_keys",
    metadata,
    sa.Column("scope", sa.Text, primary_key=True),
    sa.Column("key", sa.Text, primary_key=True),
    sa.Column("request_hash", sa.Text, nullable=False),
    sa.Column("status_code", sa.Integer),
    sa.Column("response", pg.JSONB),
    sa.Column("locked_until", pg.TIMESTAMP(timezone=True)),
    sa.Column(
        "created_at", pg.TIMESTAMP(timezone=True), nullable=False, server_default=sa.func.now()
    ),
)

jobs = sa.Table(
    "jobs",
    metadata,
    sa.Column("id", sa.BigInteger, primary_key=True, autoincrement=True),
    sa.Column("kind", sa.Text, nullable=False),
    sa.Column("payload", pg.JSONB, nullable=False, server_default=sa.text("'{}'")),
    sa.Column("payload_sealed", pg.BYTEA),
    sa.Column("payload_key_id", sa.Text),
    sa.Column("dedupe_key", sa.Text, unique=True),
    sa.Column("run_at", pg.TIMESTAMP(timezone=True), nullable=False, server_default=sa.func.now()),
    sa.Column("status", sa.Text, nullable=False, server_default="queued"),
    sa.Column("attempts", sa.Integer, nullable=False, server_default="0"),
    sa.Column("max_attempts", sa.Integer, nullable=False, server_default="10"),
    sa.Column("locked_until", pg.TIMESTAMP(timezone=True)),
    sa.Column("last_error", sa.Text),
)

tool_calls = sa.Table(
    "tool_calls",
    metadata,
    sa.Column("id", pg.UUID(as_uuid=True), primary_key=True),
    sa.Column("at", pg.TIMESTAMP(timezone=True), primary_key=True),
    sa.Column("user_id", pg.UUID(as_uuid=True)),
    sa.Column("connection_id", pg.UUID(as_uuid=True)),
    sa.Column("app_id", sa.Text, nullable=False),
    sa.Column("tool", sa.Text, nullable=False),
    sa.Column("risk", sa.Text, nullable=False),
    sa.Column("status", sa.Text, nullable=False),
    sa.Column("latency_ms", sa.Integer, nullable=False),
    sa.Column("result_chars", sa.Integer),
    sa.Column("truncated", sa.Boolean, nullable=False, server_default=sa.false()),
    sa.Column("request_message_id", sa.Text),
    sa.Column("trace_id", sa.Text),
)
