PRAGMA foreign_keys = ON;

BEGIN;

CREATE TABLE namespaces (
    id TEXT PRIMARY KEY CHECK (id <> '')
) STRICT;

CREATE TABLE namespace_environment (
    namespace_id TEXT NOT NULL REFERENCES namespaces(id),
    name TEXT NOT NULL CHECK (name <> ''),
    value TEXT NOT NULL,
    PRIMARY KEY (namespace_id, name)
) STRICT;

-- One active HTTP revision per workflow. Paths are unique on the v1 listener.
CREATE TABLE http_workflows (
    namespace_id TEXT NOT NULL REFERENCES namespaces(id),
    workflow_id TEXT NOT NULL CHECK (workflow_id <> ''),
    revision TEXT NOT NULL CHECK (revision <> ''),
    route_path TEXT NOT NULL UNIQUE CHECK (
        substr(route_path, 1, 1) = '/' AND instr(route_path, '?') = 0
        AND instr(route_path, '#') = 0
    ),
    component_path TEXT NOT NULL CHECK (component_path <> ''),
    working_directory TEXT NOT NULL CHECK (working_directory <> ''),
    database_path TEXT NOT NULL CHECK (database_path <> ''),
    PRIMARY KEY (namespace_id, workflow_id)
) STRICT;

PRAGMA user_version = 1;

COMMIT;
