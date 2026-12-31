BEGIN IMMEDIATE;

CREATE TABLE deployment_releases (
    id TEXT PRIMARY KEY,
    namespace_id TEXT NOT NULL,
    registry_path TEXT NOT NULL UNIQUE,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
) STRICT;

CREATE TABLE deployment_status (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    desired_id TEXT REFERENCES deployment_releases(id),
    serving_id TEXT REFERENCES deployment_releases(id),
    activation_error TEXT
) STRICT;

INSERT INTO deployment_status (singleton) VALUES (1);

PRAGMA user_version = 12;

COMMIT;
