BEGIN IMMEDIATE;

ALTER TABLE http_workflows
    ADD COLUMN kv_enabled INTEGER NOT NULL DEFAULT 0 CHECK (kv_enabled IN (0, 1));

PRAGMA user_version = 4;

COMMIT;
