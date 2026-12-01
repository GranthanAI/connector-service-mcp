"""deleted_users: a tombstone per deleted account (LLD 8.1).

Why: auth-service keeps already issued access tokens valid until they expire, so a deleted user can still reach us
after their purge. A tombstone lets connect, the OAuth callback, tool list and tool call refuse that user, and lets
`purge_sweep` clean up anything that appears after the purge. One small row per deleted user, kept forever.
"""

from alembic import op

revision = "0005_deleted_users"
down_revision = "0004_oauth_client_grants"
branch_labels = None
depends_on = None

STATEMENTS = [
    """CREATE TABLE deleted_users (
  user_id    uuid PRIMARY KEY,
  event_id   text NOT NULL,
  deleted_at timestamptz NOT NULL,
  purged_at  timestamptz
)""",
    "CREATE INDEX deleted_users_unpurged ON deleted_users (deleted_at) WHERE purged_at IS NULL",
    """DO $grants$
BEGIN
  IF EXISTS (SELECT FROM pg_roles WHERE rolname = 'connector_app') THEN
    GRANT SELECT, INSERT, UPDATE ON deleted_users TO connector_app;
  END IF;
END
$grants$""",
]


def upgrade() -> None:
    for stmt in STATEMENTS:
        op.execute(stmt)


def downgrade() -> None:
    op.execute("DROP TABLE IF EXISTS deleted_users")
