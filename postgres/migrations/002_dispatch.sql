ALTER TABLE absolute_secure_messaging_outbox ADD COLUMN IF NOT EXISTS enqueue_order BIGINT GENERATED ALWAYS AS IDENTITY;
CREATE UNIQUE INDEX IF NOT EXISTS absolute_secure_messaging_enqueue_idx
 ON absolute_secure_messaging_outbox(tenant_digest, enqueue_order);
CREATE TABLE IF NOT EXISTS absolute_secure_messaging_dispatch (
 tenant_digest TEXT NOT NULL, queue_digest TEXT NOT NULL, state TEXT NOT NULL,
 PRIMARY KEY(tenant_digest,queue_digest)
);
CREATE TABLE IF NOT EXISTS absolute_secure_messaging_review (
 review_order BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
 tenant_digest TEXT NOT NULL, queue_digest TEXT NOT NULL, evidence TEXT NOT NULL,
 reviewed_at timestamptz NOT NULL DEFAULT now()
);
