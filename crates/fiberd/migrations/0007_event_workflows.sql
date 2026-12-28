PRAGMA foreign_keys = ON;

BEGIN IMMEDIATE;

ALTER TABLE workflows RENAME TO previous_workflows;

CREATE TABLE workflows (
    namespace_id TEXT NOT NULL REFERENCES namespaces(id),
    workflow_id TEXT NOT NULL CHECK (workflow_id <> ''),
    revision TEXT NOT NULL CHECK (revision <> ''),
    route_path TEXT UNIQUE CHECK (
        substr(route_path, 1, 1) = '/' AND instr(route_path, '?') = 0
        AND instr(route_path, '#') = 0
    ),
    cron_expression TEXT CHECK (trim(cron_expression) <> ''),
    queue_key TEXT CHECK (length(CAST(queue_key AS BLOB)) BETWEEN 1 AND 128),
    event_name TEXT CHECK (length(CAST(event_name AS BLOB)) BETWEEN 1 AND 128),
    component_path TEXT NOT NULL CHECK (component_path <> ''),
    working_directory TEXT NOT NULL CHECK (working_directory <> ''),
    database_path TEXT NOT NULL CHECK (database_path <> ''),
    sqlite_enabled INTEGER NOT NULL DEFAULT 0 CHECK (sqlite_enabled IN (0, 1)),
    kv_enabled INTEGER NOT NULL DEFAULT 0 CHECK (kv_enabled IN (0, 1)),
    queue_enabled INTEGER NOT NULL DEFAULT 0 CHECK (queue_enabled IN (0, 1)),
    events_enabled INTEGER NOT NULL DEFAULT 0 CHECK (events_enabled IN (0, 1)),
    PRIMARY KEY (namespace_id, workflow_id),
    UNIQUE (namespace_id, queue_key),
    CHECK ((route_path IS NOT NULL) + (cron_expression IS NOT NULL)
           + (queue_key IS NOT NULL) + (event_name IS NOT NULL) = 1)
) STRICT;

INSERT INTO workflows (
    namespace_id, workflow_id, revision, route_path, cron_expression, queue_key,
    component_path, working_directory, database_path, sqlite_enabled, kv_enabled, queue_enabled
)
SELECT namespace_id, workflow_id, revision, route_path, cron_expression, queue_key,
       component_path, working_directory, database_path, sqlite_enabled, kv_enabled, queue_enabled
FROM previous_workflows;

DROP TABLE previous_workflows;

PRAGMA user_version = 7;

COMMIT;
