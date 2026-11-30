"""core tables: oauth_clients, connections, credentials, connection_events (LLD 8.1)"""

from alembic import op

revision = "0001_core"
down_revision = None
branch_labels = None
depends_on = None

TABLES = "oauth_clients, connections, credentials, connection_events"

STATEMENTS = [
    "CREATE TYPE conn_status AS ENUM ('active', 'needs_reauth', 'revoked')",
    """CREATE TABLE oauth_clients (
  app_id           text PRIMARY KEY,
  client_id        text NOT NULL,
  client_secret    bytea,
  key_id           text,
  source           text NOT NULL CHECK (source IN ('dcr')),
  auth_server_meta jsonb NOT NULL,
  registered_at    timestamptz NOT NULL
)""",
    """CREATE TABLE connections (
  id                  uuid PRIMARY KEY,
  user_id             uuid NOT NULL,
  app_id              text NOT NULL,
  status              conn_status NOT NULL,
  account_label       text,
  account_ref         text,
  scopes              text,
  catalog_version     text NOT NULL,
  created_at          timestamptz NOT NULL,
  last_used_at        timestamptz,
  needs_reauth_since  timestamptz,
  revoked_at          timestamptz,
  CHECK ((status = 'needs_reauth') = (needs_reauth_since IS NOT NULL)),
  CHECK ((status = 'revoked') = (revoked_at IS NOT NULL))
)""",
    "CREATE UNIQUE INDEX connections_one_live_per_app ON connections (user_id, app_id) WHERE status <> 'revoked'",
    "CREATE INDEX connections_user_live ON connections (user_id) WHERE status <> 'revoked'",
    "CREATE INDEX connections_refresh_scan ON connections (last_used_at) WHERE status = 'active'",
    """CREATE TABLE credentials (
  connection_id   uuid PRIMARY KEY REFERENCES connections (id) ON DELETE CASCADE,
  access_token    bytea NOT NULL,
  refresh_token   bytea,
  key_id          text NOT NULL,
  expires_at      timestamptz,
  updated_at      timestamptz NOT NULL
)""",
    "CREATE INDEX credentials_key_id ON credentials (key_id)",
    "CREATE INDEX credentials_expiring ON credentials (expires_at) WHERE expires_at IS NOT NULL",
    """CREATE TABLE connection_events (
  id             uuid PRIMARY KEY,
  connection_id  uuid NOT NULL REFERENCES connections (id),
  user_id        uuid,
  kind           text NOT NULL,
  details        jsonb NOT NULL DEFAULT '{}',
  correlation_id text,
  at             timestamptz NOT NULL
)""",
    "CREATE INDEX connection_events_conn ON connection_events (connection_id, at DESC)",
    # The roles are created outside migrations (deploy/sql/roles.sql). Grant only when the runtime role exists,
    # so a dev database without roles still migrates. connector_app gets DML, never DDL.
    f"""DO $grants$
BEGIN
  IF EXISTS (SELECT FROM pg_roles WHERE rolname = 'connector_app') THEN
    GRANT SELECT, INSERT, UPDATE, DELETE ON {TABLES} TO connector_app;
  END IF;
END
$grants$""",
]


def upgrade() -> None:
    for stmt in STATEMENTS:
        op.execute(stmt)


def downgrade() -> None:
    for table in ("connection_events", "credentials", "connections", "oauth_clients"):
        op.execute(f"DROP TABLE IF EXISTS {table}")
    op.execute("DROP TYPE IF EXISTS conn_status")
