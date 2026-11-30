"""tool_calls (monthly range partitions, insert-only for connector_app) and the functions that manage it"""

from alembic import op

revision = "0003_tool_calls_partitioned"
down_revision = "0002_plumbing"
branch_labels = None
depends_on = None

STATEMENTS = [
    """CREATE TABLE tool_calls (
  id                 uuid NOT NULL,
  at                 timestamptz NOT NULL,
  user_id            uuid,
  connection_id      uuid,
  app_id             text NOT NULL,
  tool               text NOT NULL,
  risk               text NOT NULL,
  status             text NOT NULL,
  latency_ms         integer NOT NULL,
  result_chars       integer,
  truncated          boolean NOT NULL DEFAULT false,
  request_message_id text,
  trace_id           text,
  PRIMARY KEY (id, at)
) PARTITION BY RANGE (at)""",
    "CREATE INDEX tool_calls_user_at ON tool_calls (user_id, at DESC)",
    "CREATE INDEX tool_calls_app_status_at ON tool_calls (app_id, status, at DESC)",
    # Partitions are named tool_calls_yYYYYmMM and cover one UTC month. SECURITY DEFINER lets connector_app
    # create them without owning the table.
    """CREATE FUNCTION connector_ensure_tool_call_partitions(months_ahead int) RETURNS int
LANGUAGE plpgsql SECURITY DEFINER SET search_path = public, pg_temp AS $fn$
DECLARE
  base    timestamp := date_trunc('month', now() AT TIME ZONE 'UTC');
  m       int;
  from_ts timestamptz;
  to_ts   timestamptz;
  part    text;
  created int := 0;
BEGIN
  IF months_ahead < 0 OR months_ahead > 24 THEN
    RAISE EXCEPTION 'months_ahead out of range';
  END IF;
  FOR m IN 0..months_ahead LOOP
    from_ts := (base + make_interval(months => m)) AT TIME ZONE 'UTC';
    to_ts   := (base + make_interval(months => m + 1)) AT TIME ZONE 'UTC';
    part    := 'tool_calls_y' || to_char(base + make_interval(months => m), 'YYYY"m"MM');
    IF to_regclass('public.' || quote_ident(part)) IS NULL THEN
      EXECUTE format('CREATE TABLE public.%I PARTITION OF public.tool_calls FOR VALUES FROM (%L) TO (%L)',
                     part, from_ts, to_ts);
      created := created + 1;
    END IF;
  END LOOP;
  RETURN created;
END
$fn$""",
    # Retention: drops whole partitions that end on or before the cutoff. Also SECURITY DEFINER, so the worker
    # (connector_app) can run it without DELETE rights on tool_calls.
    """CREATE FUNCTION connector_drop_tool_call_partitions(p_cutoff timestamptz) RETURNS text[]
LANGUAGE plpgsql SECURITY DEFINER SET search_path = public, pg_temp AS $fn$
DECLARE
  child   record;
  month0  timestamp;
  dropped text[] := '{}';
BEGIN
  FOR child IN
    SELECT c.relname FROM pg_inherits i
    JOIN pg_class c ON c.oid = i.inhrelid
    WHERE i.inhparent = 'public.tool_calls'::regclass
    ORDER BY c.relname
  LOOP
    IF child.relname ~ '^tool_calls_y[0-9]{4}m[0-9]{2}$' THEN
      month0 := to_timestamp(substr(child.relname, 13, 4) || substr(child.relname, 18, 2), 'YYYYMM');
      IF ((month0 + interval '1 month') AT TIME ZONE 'UTC') <= p_cutoff THEN
        EXECUTE format('DROP TABLE public.%I', child.relname);
        dropped := dropped || child.relname;
      END IF;
    END IF;
  END LOOP;
  RETURN dropped;
END
$fn$""",
    # Right to erasure: the only change connector_app can make to existing audit rows is user_id -> NULL.
    """CREATE FUNCTION connector_null_tool_call_user(p_user uuid, p_limit int) RETURNS int
LANGUAGE plpgsql SECURITY DEFINER SET search_path = public, pg_temp AS $fn$
DECLARE
  n int;
BEGIN
  UPDATE tool_calls SET user_id = NULL
  WHERE (id, at) IN (SELECT id, at FROM tool_calls WHERE user_id = p_user LIMIT p_limit);
  GET DIAGNOSTICS n = ROW_COUNT;
  RETURN n;
END
$fn$""",
    "REVOKE ALL ON FUNCTION connector_ensure_tool_call_partitions(int) FROM PUBLIC",
    "REVOKE ALL ON FUNCTION connector_drop_tool_call_partitions(timestamptz) FROM PUBLIC",
    "REVOKE ALL ON FUNCTION connector_null_tool_call_user(uuid, int) FROM PUBLIC",
    "SELECT connector_ensure_tool_call_partitions(3)",
    """DO $grants$
BEGIN
  IF EXISTS (SELECT FROM pg_roles WHERE rolname = 'connector_app') THEN
    GRANT SELECT, INSERT ON tool_calls TO connector_app;
    REVOKE UPDATE, DELETE, TRUNCATE ON tool_calls FROM connector_app;
    GRANT EXECUTE ON FUNCTION connector_ensure_tool_call_partitions(int) TO connector_app;
    GRANT EXECUTE ON FUNCTION connector_drop_tool_call_partitions(timestamptz) TO connector_app;
    GRANT EXECUTE ON FUNCTION connector_null_tool_call_user(uuid, int) TO connector_app;
  END IF;
END
$grants$""",
]


def upgrade() -> None:
    for stmt in STATEMENTS:
        op.execute(stmt)


def downgrade() -> None:
    op.execute("DROP FUNCTION IF EXISTS connector_null_tool_call_user(uuid, int)")
    op.execute("DROP FUNCTION IF EXISTS connector_drop_tool_call_partitions(timestamptz)")
    op.execute("DROP FUNCTION IF EXISTS connector_ensure_tool_call_partitions(int)")
    op.execute("DROP TABLE IF EXISTS tool_calls")  # drops its partitions
