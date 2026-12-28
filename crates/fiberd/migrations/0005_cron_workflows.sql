PRAGMA foreign_keys = ON;

BEGIN IMMEDIATE;

CREATE TABLE workflows (
    namespace_id TEXT NOT NULL REFERENCES namespaces(id),
    workflow_id TEXT NOT NULL CHECK (workflow_id <> ''),
    revision TEXT NOT NULL CHECK (revision <> ''),
    route_path TEXT UNIQUE CHECK (
        substr(route_path, 1, 1) = '/' AND instr(route_path, '?') = 0
        AND instr(route_path, '#') = 0
    ),
    cron_expression TEXT CHECK (trim(cron_expression) <> ''),
    component_path TEXT NOT NULL CHECK (component_path <> ''),
    working_directory TEXT NOT NULL CHECK (working_directory <> ''),
    database_path TEXT NOT NULL CHECK (database_path <> ''),
    sqlite_enabled INTEGER NOT NULL DEFAULT 0 CHECK (sqlite_enabled IN (0, 1)),
    kv_enabled INTEGER NOT NULL DEFAULT 0 CHECK (kv_enabled IN (0, 1)),
    PRIMARY KEY (namespace_id, workflow_id),
    CHECK ((route_path IS NOT NULL) <> (cron_expression IS NOT NULL))
) STRICT;

INSERT INTO workflows (
    namespace_id, workflow_id, revision, route_path, component_path,
    working_directory, database_path, sqlite_enabled, kv_enabled
)
SELECT namespace_id, workflow_id, revision, route_path, component_path,
       working_directory, database_path, sqlite_enabled, kv_enabled
FROM http_workflows;

DROP TABLE http_workflows;

PRAGMA user_version = 5;

COMMIT;
