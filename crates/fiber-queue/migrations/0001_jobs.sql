CREATE TABLE IF NOT EXISTS queue_jobs (
    sequence INTEGER PRIMARY KEY,
    id TEXT NOT NULL UNIQUE DEFAULT (lower(hex(randomblob(16)))),
    namespace_id TEXT NOT NULL,
    delivery_key TEXT NOT NULL CHECK (length(CAST(delivery_key AS BLOB)) BETWEEN 1 AND 128),
    payload BLOB NOT NULL CHECK (length(payload) <= 65536),
    attempt INTEGER NOT NULL DEFAULT 0 CHECK (attempt >= 0),
    lease_until_ms INTEGER NOT NULL DEFAULT 0
) STRICT;

CREATE INDEX IF NOT EXISTS queue_jobs_by_subscription
    ON queue_jobs (namespace_id, delivery_key, sequence);
