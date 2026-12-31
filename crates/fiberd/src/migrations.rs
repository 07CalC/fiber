use std::{fs, path::Path};

use anyhow::{Context, Result, ensure};
use rusqlite::Connection;

use crate::Registry;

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
    include_str!("../migrations/0010_workflow_sqlite_migrations.sql"),
    include_str!("../migrations/0011_workflow_settings.sql"),
    include_str!("../migrations/0012_deployments.sql"),
    include_str!("../migrations/0013_release_outcomes.sql"),
];

pub(crate) const SCHEMA_VERSION: i64 = MIGRATIONS.len() as i64;
pub(crate) const SCHEMA_WITHOUT_QUEUE_CONCURRENCY: i64 = 7;
pub(crate) const SCHEMA_WITHOUT_LOG_POLICY: i64 = 8;
pub(crate) const SCHEMA_WITHOUT_SQLITE_MIGRATIONS: i64 = 9;
pub(crate) const SCHEMA_WITHOUT_WORKFLOW_SETTINGS: i64 = 10;
pub(crate) const SCHEMA_WITHOUT_RELEASE_OUTCOMES: i64 = 12;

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

/// Apply configured SQLite migrations before activating a staged deployment.
///
/// Pass the loaded candidate registry and its database path. The deployment
/// layer owns this blocking operation and must provision workflow database
/// parent directories and coordinate activation with any running daemon.
/// # Errors
/// Returns an error if a path or migration is invalid or cannot be applied.
/// Each workflow database commits independently.
pub fn migrate_workflow_databases(registry: &Registry, database: &Path) -> Result<()> {
    migrate_selected_databases(registry, database, |_| true)
}

/// Apply migrations for a single namespace in a candidate registry.
///
/// Pass the service's master database path to identify its protected databases.
/// # Errors
/// Returns an error if a path or migration is invalid or cannot be applied.
pub fn migrate_namespace_databases(
    registry: &Registry,
    database: &Path,
    namespace: &str,
) -> Result<()> {
    migrate_selected_databases(registry, database, |id| id == namespace)
}

fn migrate_selected_databases(
    registry: &Registry,
    database: &Path,
    selected: impl Fn(&str) -> bool,
) -> Result<()> {
    let mut workflows: Vec<_> = registry
        .workflows()
        .filter(|workflow| selected(&workflow.namespace_id))
        .filter_map(|workflow| Some((workflow, workflow.sqlite_migrations_path.as_deref()?)))
        .collect();
    if workflows.is_empty() {
        return Ok(());
    }
    let master = fs::canonicalize(database)?;
    let resources = master.with_file_name("resources.sqlite");
    workflows.sort_unstable_by_key(|(workflow, _)| (&workflow.namespace_id, &workflow.workflow_id));
    for (workflow, directory) in workflows {
        let path = &workflow.database_path;
        let result = (|| {
            let parent = path
                .parent()
                .filter(|parent| !parent.as_os_str().is_empty())
                .unwrap_or_else(|| Path::new("."));
            let file = path
                .file_name()
                .context("Workflow database must be a file path")?;
            let absolute = fs::canonicalize(parent)?.join(file);
            ensure!(
                absolute != master && absolute != resources,
                "Workflow migrations require a database separate from service databases"
            );
            fiber_sqlite::migrate(path, directory)
        })();
        result.with_context(|| {
            format!(
                "Could not migrate SQLite database '{}' for workflow '{}/{}'",
                path.display(),
                workflow.namespace_id,
                workflow.workflow_id,
            )
        })?;
    }
    Ok(())
}
