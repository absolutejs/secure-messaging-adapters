CREATE TABLE IF NOT EXISTS absolute_messaging_checkpoint (
 tenant_digest TEXT PRIMARY KEY,
 token UUID NOT NULL,
 record TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS absolute_messaging_checkpoint_history (
 token UUID PRIMARY KEY,
 tenant_digest TEXT NOT NULL,
 previous UUID,
 record TEXT NOT NULL,
 review TEXT,
 recorded_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
