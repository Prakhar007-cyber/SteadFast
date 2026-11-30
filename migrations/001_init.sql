-- 001_init.sql
-- The whole Steadfast schema. Postgres is the only moving part: it is the event store,
-- the task queue and the schedule store. Applied by src/db/migrate.ts under an advisory lock.

-- Per-tenant settings. A tenant without a row uses the engine's default concurrency limit.
CREATE TABLE tenants (
  tenant_id        text PRIMARY KEY,
  max_concurrency  int  NOT NULL CHECK (max_concurrency > 0),
  created_at       timestamptz NOT NULL DEFAULT now()
);

-- One row per workflow run. This is a *projection* of the history (status, result) kept
-- for fast listing. The source of truth is workflow_events.
CREATE TABLE workflow_runs (
  run_id           text PRIMARY KEY,
  tenant_id        text NOT NULL,
  workflow_type    text NOT NULL,
  status           text NOT NULL CHECK (status IN ('running', 'completed', 'failed', 'cancelled')),
  input            jsonb,
  result           jsonb,
  error            jsonb,
  parent_run_id    text REFERENCES workflow_runs(run_id),
  parent_cmd_id    int,
  idempotency_key  text,
  retry_of         text,
  last_seq         int  NOT NULL DEFAULT 0,  -- seq of the newest event; guarded by the row lock
  last_error       text,                     -- e.g. a NonDeterminismError blocking progress
  created_at       timestamptz NOT NULL DEFAULT now(),
  updated_at       timestamptz NOT NULL DEFAULT now(),
  closed_at        timestamptz
);
CREATE UNIQUE INDEX workflow_runs_idempotency ON workflow_runs (tenant_id, idempotency_key)
  WHERE idempotency_key IS NOT NULL;
CREATE INDEX workflow_runs_type_created ON workflow_runs (workflow_type, created_at DESC);
CREATE INDEX workflow_runs_status ON workflow_runs (status);
CREATE INDEX workflow_runs_parent ON workflow_runs (parent_run_id);

-- Append-only event history. (run_id, seq) is the primary key, so two writers can never
-- record the same position twice: a gap-free, duplicate-free history is enforced by the DB.
CREATE TABLE workflow_events (
  run_id      text NOT NULL REFERENCES workflow_runs(run_id),
  seq         int  NOT NULL CHECK (seq > 0),
  type        text NOT NULL,
  payload     jsonb NOT NULL DEFAULT '{}'::jsonb,
  created_at  timestamptz NOT NULL DEFAULT clock_timestamp(),
  PRIMARY KEY (run_id, seq)
);

-- Enforce "append-only" in the database itself, not just by convention.
CREATE FUNCTION workflow_events_append_only() RETURNS trigger AS $$
BEGIN
  RAISE EXCEPTION 'workflow_events is append-only (% not allowed)', TG_OP;
END;
$$ LANGUAGE plpgsql;
CREATE TRIGGER workflow_events_no_update_delete
  BEFORE UPDATE OR DELETE ON workflow_events
  FOR EACH ROW EXECUTE FUNCTION workflow_events_append_only();

-- The task queue. Workers claim rows with FOR UPDATE SKIP LOCKED and hold a lease.
-- A row is deleted in the same transaction that records the task's result.
CREATE TABLE tasks (
  task_id           bigserial PRIMARY KEY,
  kind              text NOT NULL CHECK (kind IN ('workflow_task', 'activity_task', 'timer')),
  run_id            text NOT NULL REFERENCES workflow_runs(run_id),
  tenant_id         text NOT NULL,
  cmd_id            int,
  payload           jsonb NOT NULL DEFAULT '{}'::jsonb,
  attempt           int  NOT NULL DEFAULT 1,
  run_at            timestamptz NOT NULL DEFAULT now(),
  lease_owner       text,
  lease_expires_at  timestamptz,
  heartbeat_details jsonb,
  created_at        timestamptz NOT NULL DEFAULT now()
);
-- At most one pending workflow task per run: replays of the same run never overlap.
CREATE UNIQUE INDEX tasks_one_workflow_task ON tasks (run_id) WHERE kind = 'workflow_task';
-- At most one activity/timer task per command.
CREATE UNIQUE INDEX tasks_one_per_command ON tasks (run_id, kind, cmd_id) WHERE cmd_id IS NOT NULL;
CREATE INDEX tasks_ready ON tasks (run_at) WHERE lease_owner IS NULL;
CREATE INDEX tasks_leased ON tasks (tenant_id) WHERE lease_owner IS NOT NULL;

-- Cron schedules. next_run_at is advanced in the same transaction that starts the run.
CREATE TABLE schedules (
  schedule_id    text PRIMARY KEY,
  tenant_id      text NOT NULL,
  cron           text NOT NULL,
  workflow_type  text NOT NULL,
  input          jsonb,
  enabled        boolean NOT NULL DEFAULT true,
  next_run_at    timestamptz NOT NULL,
  last_run_at    timestamptz,
  last_run_id    text,
  created_at     timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX schedules_due ON schedules (next_run_at) WHERE enabled;

-- Used only by the fake demo activities when running in separate processes (chaos test):
-- each real execution of a side effect writes a row, so we can count at-least-once re-runs.
CREATE TABLE fake_activity_log (
  id               bigserial PRIMARY KEY,
  run_id           text NOT NULL,
  activity         text NOT NULL,
  idempotency_key  text NOT NULL,
  at               timestamptz NOT NULL DEFAULT clock_timestamp()
);
