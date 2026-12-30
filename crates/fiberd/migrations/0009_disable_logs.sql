BEGIN IMMEDIATE;

ALTER TABLE namespaces ADD COLUMN disable_logs INTEGER NOT NULL DEFAULT 0
    CHECK (disable_logs IN (0, 1));

ALTER TABLE workflows ADD COLUMN disable_logs INTEGER NOT NULL DEFAULT 0
    CHECK (disable_logs IN (0, 1));

PRAGMA user_version = 9;

COMMIT;
