CREATE TABLE IF NOT EXISTS webhook_events (
  id TEXT PRIMARY KEY,
  idempotency_key TEXT UNIQUE,
  payload_hash TEXT NOT NULL,
  target_url TEXT NOT NULL,
  tenant_id TEXT NOT NULL,
  event_type TEXT NOT NULL,
  payload JSONB NOT NULL,
  status TEXT NOT NULL CHECK (status IN ('pending', 'delivering', 'delivered', 'retrying', 'dead_lettered')),
  attempts INTEGER NOT NULL DEFAULT 0,
  max_attempts INTEGER NOT NULL DEFAULT 5,
  next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  last_error TEXT,
  last_http_status INTEGER,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  delivered_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_outbox_eligible
  ON webhook_events (next_attempt_at ASC)
  WHERE status IN ('pending', 'retrying');

CREATE TABLE IF NOT EXISTS delivery_attempts (
  id BIGSERIAL PRIMARY KEY,
  event_id TEXT NOT NULL REFERENCES webhook_events(id) ON DELETE CASCADE,
  attempt_num INTEGER NOT NULL,
  http_status INTEGER,
  duration_us BIGINT NOT NULL,
  error TEXT,
  attempted_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Atomic Postgres worker claim pattern:
-- UPDATE webhook_events
-- SET status = 'delivering', updated_at = NOW()
-- WHERE id IN (
--   SELECT id FROM webhook_events
--   WHERE status IN ('pending', 'retrying') AND next_attempt_at <= NOW()
--   ORDER BY next_attempt_at ASC
--   FOR UPDATE SKIP LOCKED
--   LIMIT $1
-- )
-- RETURNING *;
