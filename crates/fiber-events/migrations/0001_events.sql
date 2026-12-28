PRAGMA foreign_keys = ON;

BEGIN IMMEDIATE;

CREATE TABLE IF NOT EXISTS published_events (
    sequence INTEGER PRIMARY KEY,
    id TEXT NOT NULL UNIQUE DEFAULT (lower(hex(randomblob(16)))),
    namespace_id TEXT NOT NULL,
    name TEXT NOT NULL CHECK (length(CAST(name AS BLOB)) BETWEEN 1 AND 128),
    payload BLOB NOT NULL CHECK (length(payload) <= 65536),
    published_at_ms INTEGER NOT NULL DEFAULT (CAST(unixepoch('subsec') * 1000 AS INTEGER))
) STRICT;

CREATE TABLE IF NOT EXISTS event_deliveries (
    event_id TEXT NOT NULL REFERENCES published_events(id),
    workflow_id TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'leased', 'started', 'failed')),
    attempt INTEGER NOT NULL DEFAULT 0 CHECK (attempt >= 0),
    available_at_ms INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (event_id, workflow_id)
) STRICT;

CREATE INDEX IF NOT EXISTS events_by_subscription ON published_events (namespace_id, name, sequence);
CREATE INDEX IF NOT EXISTS deliveries_by_workflow ON event_deliveries (workflow_id, status, available_at_ms);

COMMIT;
