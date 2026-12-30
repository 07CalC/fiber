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
    include_str!("../migrations/0008_queue_concurrency.sql"),
    include_str!("../migrations/0009_disable_logs.sql"),
];

pub(crate) const SCHEMA_VERSION: i64 = MIGRATIONS.len() as i64;
pub(crate) const SCHEMA_WITHOUT_QUEUE_CONCURRENCY: i64 = 7;
pub(crate) const SCHEMA_WITHOUT_LOG_POLICY: i64 = 8;

/// Apply missing master schema migrations on a writable connection.
///
/// Call outside a transaction, before serving or writing deployments, and
/// serialize this operation with other writers to the master database.
///
/// # Errors
///
/// Returns an error if the connection is already in a transaction, the schema
/// version is unsupported, or a migration fails. A failed migration is rolled
/// back if its transaction is still open; earlier committed migrations remain.
pub fn migrate_master_database(connection: &Connection) -> Result<()> {
    ensure!(
        connection.is_autocommit(),
        "Master database migrations require a connection outside a transaction"
    );
    let version: i64 = connection
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .context("Could not read the master database schema version")?;
    ensure!(
        (0..=SCHEMA_VERSION).contains(&version),
        "Unsupported master database schema version {version}; latest is {SCHEMA_VERSION}"
    );
    let foreign_keys: bool = connection
        .pragma_query_value(None, "foreign_keys", |row| row.get(0))
        .context("Could not read the master database foreign-key setting")?;
    for (index, migration) in MIGRATIONS.iter().enumerate().skip(version as usize) {
        if let Err(error) = connection.execute_batch(migration) {
            let error = anyhow::Error::new(error).context(format!(
                "Could not apply master database migration {:04}",
                index + 1
            ));
            let rollback = if connection.is_autocommit() {
                Ok(())
            } else {
                connection.execute_batch("ROLLBACK")
            };
            if let Err(cleanup) =
                rollback.and_then(|()| connection.pragma_update(None, "foreign_keys", foreign_keys))
            {
                return Err(error.context(format!(
                    "Could not restore the connection after migration failure: {cleanup}"
                )));
            }
            return Err(error);
        }
    }
    Ok(())
}
