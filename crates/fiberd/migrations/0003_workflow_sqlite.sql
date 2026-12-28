BEGIN IMMEDIATE;

ALTER TABLE http_workflows
    ADD COLUMN sqlite_enabled INTEGER NOT NULL DEFAULT 0 CHECK (sqlite_enabled IN (0, 1));

PRAGMA user_version = 3;

COMMIT;
