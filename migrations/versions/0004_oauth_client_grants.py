"""OAuth clients per grant: oauth_clients keyed by (app_id, client_id) with one current client per app, and
connections record the client they were granted under (LLD 8.1).

Why: a dynamically registered client must never be silently re-registered. Re-registering orphans the grants made
under the old client, and a refresh with a client id that differs from the original grant is `invalid_grant`.
"""

from alembic import op

revision = "0004_oauth_client_grants"
down_revision = "0003_tool_calls_partitioned"
branch_labels = None
depends_on = None

STATEMENTS = [
    "ALTER TABLE oauth_clients DROP CONSTRAINT oauth_clients_pkey",
    "ALTER TABLE oauth_clients ADD COLUMN redirect_uris text[] NOT NULL DEFAULT '{}'",
    "ALTER TABLE oauth_clients ADD COLUMN issuer text NOT NULL DEFAULT ''",
    "ALTER TABLE oauth_clients ADD COLUMN is_current boolean NOT NULL DEFAULT true",
    "ALTER TABLE oauth_clients ADD COLUMN broken_at timestamptz",
    "ALTER TABLE oauth_clients ADD PRIMARY KEY (app_id, client_id)",
    "ALTER TABLE oauth_clients DROP CONSTRAINT oauth_clients_source_check",
    "ALTER TABLE oauth_clients ADD CONSTRAINT oauth_clients_source_check CHECK (source IN ('dcr', 'manual'))",
    "CREATE UNIQUE INDEX oauth_clients_one_current ON oauth_clients (app_id) WHERE is_current",
    "ALTER TABLE connections ADD COLUMN oauth_client_id text",
    "ALTER TABLE connections ADD COLUMN first_authorized_at timestamptz",
    "UPDATE connections SET first_authorized_at = created_at",
    "CREATE INDEX credentials_updated ON credentials (updated_at)",
]


def upgrade() -> None:
    for stmt in STATEMENTS:
        op.execute(stmt)


def downgrade() -> None:
    op.execute("DROP INDEX IF EXISTS credentials_updated")
    op.execute("ALTER TABLE connections DROP COLUMN first_authorized_at")
    op.execute("ALTER TABLE connections DROP COLUMN oauth_client_id")
    op.execute("DROP INDEX IF EXISTS oauth_clients_one_current")
    op.execute("DELETE FROM oauth_clients WHERE NOT is_current")  # one client per app again
    op.execute("ALTER TABLE oauth_clients DROP CONSTRAINT oauth_clients_source_check")
    op.execute("DELETE FROM oauth_clients WHERE source <> 'dcr'")
    op.execute(
        "ALTER TABLE oauth_clients ADD CONSTRAINT oauth_clients_source_check CHECK (source IN ('dcr'))"
    )
    op.execute("ALTER TABLE oauth_clients DROP CONSTRAINT oauth_clients_pkey")
    for column in ("broken_at", "is_current", "issuer", "redirect_uris"):
        op.execute(f"ALTER TABLE oauth_clients DROP COLUMN {column}")
    op.execute("ALTER TABLE oauth_clients ADD PRIMARY KEY (app_id)")
