BEGIN IMMEDIATE;

ALTER TABLE workflows ADD COLUMN queue_concurrency INTEGER NOT NULL DEFAULT 1
    CHECK (queue_concurrency BETWEEN 1 AND 16
           AND (queue_key IS NOT NULL OR queue_concurrency = 1));

PRAGMA user_version = 8;

COMMIT;
