CREATE TABLE IF NOT EXISTS workflow_kv (
    namespace_id TEXT NOT NULL,
    workflow_id TEXT NOT NULL,
    key TEXT NOT NULL CHECK (length(CAST(key AS BLOB)) BETWEEN 1 AND 1024),
    value BLOB NOT NULL CHECK (length(value) <= 65536),
    PRIMARY KEY (namespace_id, workflow_id, key)
) STRICT;
