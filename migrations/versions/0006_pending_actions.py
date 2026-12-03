"""pending_actions: write actions the user must approve (LLD 8.1), plus forced_args_applied and result_url.

A write tool call never runs at once: it is stored here with its arguments sealed, shown to the user as a card, and runs
only when the user presses Allow. connector_app can SELECT, INSERT and UPDATE; deleting a user's actions (the purge)
goes through a SECURITY DEFINER function, as with tool_calls.
"""

from alembic import op

revision = "0006_pending_actions"
down_revision = "0005_deleted_users"
branch_labels = None
depends_on = None

STATEMENTS = [
    "CREATE TYPE action_status AS ENUM ('pending','approved','denied','expired','done','failed')",
    """CREATE TABLE pending_actions (
  id                  uuid PRIMARY KEY,
  user_id             uuid NOT NULL,
  connection_id       uuid NOT NULL REFERENCES connections (id),
  tool                text NOT NULL,
  args                bytea NOT NULL,
  key_id              text NOT NULL,
  summary             text NOT NULL,
  status              action_status NOT NULL,
  result              bytea,
  error_code          text,
  request_message_id  text,
  conversation_id     text,
  created_at          timestamptz NOT NULL,
  expires_at          timestamptz NOT NULL,
  decided_at          timestamptz,
  forced_args_applied boolean NOT NULL DEFAULT false,
  result_url          text
)""",
    "CREATE INDEX pending_actions_expiry ON pending_actions (expires_at) WHERE status = 'pending'",
    "CREATE INDEX pending_actions_user ON pending_actions (user_id, created_at DESC)",
    "CREATE INDEX pending_actions_writes_today ON pending_actions (user_id, decided_at) WHERE status IN ('approved','done','failed')",
    # one pending action per request message: a second write planned for the same answer is refused (ACTION_ALREADY_PENDING)
    "CREATE UNIQUE INDEX pending_actions_one_per_message ON pending_actions (user_id, request_message_id) "
    "WHERE status = 'pending' AND request_message_id IS NOT NULL",
    # Right to erasure: the purge removes a user's actions through this function (the runtime role has no DELETE).
    """CREATE FUNCTION connector_delete_user_actions(p_user uuid) RETURNS int
LANGUAGE plpgsql SECURITY DEFINER SET search_path = public, pg_temp AS $fn$
DECLARE
  n int;
BEGIN
  DELETE FROM pending_actions WHERE user_id = p_user;
  GET DIAGNOSTICS n = ROW_COUNT;
  RETURN n;
END
$fn$""",
    "REVOKE ALL ON FUNCTION connector_delete_user_actions(uuid) FROM PUBLIC",
    """DO $grants$
BEGIN
  IF EXISTS (SELECT FROM pg_roles WHERE rolname = 'connector_app') THEN
    GRANT SELECT, INSERT, UPDATE ON pending_actions TO connector_app;
    REVOKE DELETE, TRUNCATE ON pending_actions FROM connector_app;
    GRANT EXECUTE ON FUNCTION connector_delete_user_actions(uuid) TO connector_app;
  END IF;
END
$grants$""",
]


def upgrade() -> None:
    for stmt in STATEMENTS:
        op.execute(stmt)


def downgrade() -> None:
    op.execute("DROP FUNCTION IF EXISTS connector_delete_user_actions(uuid)")
    op.execute("DROP TABLE IF EXISTS pending_actions")
    op.execute("DROP TYPE IF EXISTS action_status")
