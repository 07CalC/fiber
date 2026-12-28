-- SQLite requires foreign-key enforcement to be off while replacing a parent
-- table. The IDs are preserved, so existing environment and route rows still
-- reference the same namespaces.
PRAGMA foreign_keys = OFF;

BEGIN IMMEDIATE;

CREATE TABLE namespaces_with_names (
    id TEXT PRIMARY KEY CHECK (id <> ''),
    name TEXT NOT NULL CHECK (trim(name, char(9, 10, 11, 12, 13, 32)) <> '')
) STRICT;

INSERT INTO namespaces_with_names (id, name)
SELECT id,
       CASE WHEN trim(id, char(9, 10, 11, 12, 13, 32)) = '' THEN 'Unnamed namespace'
            ELSE id END
FROM namespaces;

DROP TABLE namespaces;
ALTER TABLE namespaces_with_names RENAME TO namespaces;

PRAGMA user_version = 2;

COMMIT;

PRAGMA foreign_keys = ON;
