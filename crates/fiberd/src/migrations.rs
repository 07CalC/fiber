use anyhow::{Context, Result, ensure};
use rusqlite::Connection;

const MIGRATIONS: &[&str] = &[
    include_str!("../migrations/0001_http_registry.sql"),
    include_str!("../migrations/0002_namespace_names.sql"),
    include_str!("../migrations/0003_workflow_sqlite.sql"),
    include_str!("../migrations/0004_workflow_kv.sql"),
    include_str!("../migrations/0005_cron_workflows.sql"),
    include_str!("../migrations/0006_queue_workflows.sql"),
    include_str!("../migrations/0007_event_workflows.sql"),
];

pub(crate) const SCHEMA_VERSION: i64 = MIGRATIONS.len() as i64;

/// Apply missing master schema migrations on a writable connection.
///
/// Call outside a transaction, before serving or writing deployments, and
/// serialize this operation with other writers to the master database.
pub fn migrate_master_database(connection: &Connection) -> Result<()> {
    let version: i64 = connection.pragma_query_value(None, "user_version", |row| row.get(0))?;
    ensure!(
        (0..=SCHEMA_VERSION).contains(&version),
        "Unsupported master database schema version {version}; latest is {SCHEMA_VERSION}"
    );
    for (index, migration) in MIGRATIONS.iter().enumerate().skip(version as usize) {
        connection.execute_batch(migration).with_context(|| {
            format!("Could not apply master database migration {:04}", index + 1)
        })?;
    }
    Ok(())
}
