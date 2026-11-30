"""outbox, processed_events, idempotency_keys, jobs (columns copied from billing-service; jobs gains payload_sealed)"""

from alembic import op

revision = "0002_plumbing"
down_revision = "0001_core"
branch_labels = None
depends_on = None

STATEMENTS = [
    """CREATE TABLE processed_events (
  consumer     text NOT NULL,
  event_id     text NOT NULL,
  processed_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (consumer, event_id)
)""",
    """CREATE TABLE outbox (
  id           bigserial PRIMARY KEY,
  topic        text NOT NULL,
  key          text NOT NULL,
  event_type   text NOT NULL,
  payload      bytea NOT NULL,
  headers      jsonb NOT NULL DEFAULT '{}',
  created_at   timestamptz NOT NULL DEFAULT now(),
  published_at timestamptz
)""",
    "CREATE INDEX outbox_unpublished ON outbox (id) WHERE published_at IS NULL",
    """CREATE TABLE idempotency_keys (
  scope        text NOT NULL,
  key          text NOT NULL,
  request_hash text NOT NULL,
  status_code  int,
  response     jsonb,
  locked_until timestamptz,
  created_at   timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (scope, key)
)""",
    """CREATE TABLE jobs (
  id               bigserial PRIMARY KEY,
  kind             text NOT NULL,
  payload          jsonb NOT NULL DEFAULT '{}',
  payload_sealed   bytea,
  payload_key_id   text,
  dedupe_key       text UNIQUE,
  run_at           timestamptz NOT NULL DEFAULT now(),
  status           text NOT NULL DEFAULT 'queued'
                   CHECK (status IN ('queued','running','done','dead')),
  attempts         int NOT NULL DEFAULT 0,
  max_attempts     int NOT NULL DEFAULT 10,
  locked_until     timestamptz,
  last_error       text,
  CHECK ((payload_sealed IS NULL) = (payload_key_id IS NULL))
)""",
    "CREATE INDEX jobs_ready ON jobs (run_at) WHERE status = 'queued'",
    "CREATE INDEX idempotency_keys_created ON idempotency_keys (created_at)",
    """DO $grants$
BEGIN
  IF EXISTS (SELECT FROM pg_roles WHERE rolname = 'connector_app') THEN
    GRANT SELECT, INSERT, UPDATE, DELETE ON processed_events, outbox, idempotency_keys, jobs TO connector_app;
    GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO connector_app;
  END IF;
END
$grants$""",
]


def upgrade() -> None:
    for stmt in STATEMENTS:
        op.execute(stmt)


def downgrade() -> None:
    for table in ("jobs", "idempotency_keys", "outbox", "processed_events"):
        op.execute(f"DROP TABLE IF EXISTS {table}")
