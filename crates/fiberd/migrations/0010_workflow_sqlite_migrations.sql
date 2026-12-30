BEGIN IMMEDIATE;

ALTER TABLE workflows ADD COLUMN sqlite_migrations_path TEXT
    CHECK (sqlite_migrations_path IS NULL OR (sqlite_enabled = 1 AND sqlite_migrations_path <> ''));

PRAGMA user_version = 10;

COMMIT;
