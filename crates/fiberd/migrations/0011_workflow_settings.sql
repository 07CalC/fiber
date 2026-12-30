BEGIN IMMEDIATE;

ALTER TABLE namespaces ADD COLUMN description TEXT;
ALTER TABLE workflows ADD COLUMN name TEXT;
ALTER TABLE workflows ADD COLUMN description TEXT;
ALTER TABLE workflows ADD COLUMN memory_bytes INTEGER CHECK (memory_bytes > 0);
ALTER TABLE workflows ADD COLUMN timeout_ms INTEGER CHECK (timeout_ms > 0);

CREATE TABLE workflow_environment (
    namespace_id TEXT NOT NULL,
    workflow_id TEXT NOT NULL,
    name TEXT NOT NULL CHECK (name <> '' AND instr(name, '=') = 0 AND instr(name, char(0)) = 0),
    value TEXT NOT NULL CHECK (instr(value, char(0)) = 0),
    PRIMARY KEY (namespace_id, workflow_id, name),
    FOREIGN KEY (namespace_id, workflow_id) REFERENCES workflows(namespace_id, workflow_id) ON DELETE CASCADE
) STRICT;

PRAGMA user_version = 11;

COMMIT;
