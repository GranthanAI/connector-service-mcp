"""pending_actions.call_started_at: the moment just before the write request is sent.

An action the user approved whose process then died stays `approved`. The `stuck_actions` job tells the two cases apart:
no call_started_at means the request was never sent (it did not run: NOT_RUN, not a write); a call_started_at means it may
have been sent (OUTCOME_UNKNOWN, counted as a write).
"""

from alembic import op

revision = "0007_action_call_started"
down_revision = "0006_pending_actions"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("ALTER TABLE pending_actions ADD COLUMN call_started_at timestamptz")
    op.execute(
        "CREATE INDEX pending_actions_stuck ON pending_actions (decided_at) WHERE status = 'approved'"
    )


def downgrade() -> None:
    op.execute("DROP INDEX IF EXISTS pending_actions_stuck")
    op.execute("ALTER TABLE pending_actions DROP COLUMN IF EXISTS call_started_at")
