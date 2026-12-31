use std::{
    fs,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use anyhow::{Context, Result, ensure};
use rusqlite::{
    Connection, OpenFlags, OptionalExtension, TransactionBehavior,
    config::DbConfig,
    hooks::{AuthAction, AuthContext, Authorization},
    params,
};
use sha2::{Digest, Sha256};

struct Migration {
    version: i64,
    name: String,
    sql: String,
    checksum: [u8; 32],
}

/// Create or upgrade a workflow database from numbered SQL files in a directory.
///
/// Pending migrations and their history are committed together. Deployment
/// tools should call this on a blocking thread before running the workflow.
/// # Errors
/// Returns an error on invalid filenames or SQL, a mismatch with applied
/// history, or a filesystem or SQLite failure.
pub fn migrate(database: &Path, directory: &Path) -> Result<()> {
    let migrations = read_migrations(directory)?;
    let mut connection = Connection::open_with_flags(
        database,
        OpenFlags::SQLITE_OPEN_CREATE
            | OpenFlags::SQLITE_OPEN_READ_WRITE
            | OpenFlags::SQLITE_OPEN_NOFOLLOW,
    )
    .with_context(|| format!("Could not open workflow database '{}'", database.display()))?;
    connection.set_db_config(DbConfig::SQLITE_DBCONFIG_ENABLE_FKEY, true)?;
    connection.set_db_config(DbConfig::SQLITE_DBCONFIG_DEFENSIVE, true)?;
    let running_script = Arc::new(AtomicBool::new(false));
    connection.authorizer(Some({
        let running_script = Arc::clone(&running_script);
        move |context: AuthContext<'_>| {
            if running_script.load(Ordering::Relaxed) {
                authorize_script(context)
            } else {
                Authorization::Allow
            }
        }
    }))?;

    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    transaction.execute_batch(
        "CREATE TABLE IF NOT EXISTS main._fiber_migrations (
             version INTEGER PRIMARY KEY,
             name TEXT NOT NULL,
             checksum BLOB NOT NULL
         ) STRICT",
    )?;

    let pending = pending(&transaction, &migrations)?;
    for migration in pending {
        running_script.store(true, Ordering::Relaxed);
        let result = transaction.execute_batch(&migration.sql);
        running_script.store(false, Ordering::Relaxed);
        result.with_context(|| format!("Could not apply migration '{}'", migration.name))?;
        transaction.execute(
            "INSERT INTO main._fiber_migrations (version, name, checksum) VALUES (?1, ?2, ?3)",
            params![
                migration.version,
                migration.name,
                migration.checksum.as_slice()
            ],
        )?;
    }
    transaction
        .commit()
        .context("Could not commit workflow migrations")
}

/// List unapplied SQL files and verify applied history without writing the database.
///
/// # Errors
/// Returns an error if the migrations or recorded history cannot be read or
/// if an applied migration was changed, moved, or removed.
pub fn pending_migrations(database: &Path, directory: &Path) -> Result<Vec<String>> {
    let migrations = read_migrations(directory)?;
    if !database.try_exists()? {
        return Ok(migrations
            .into_iter()
            .map(|migration| migration.name)
            .collect());
    }
    let connection = Connection::open_with_flags(
        database,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NOFOLLOW,
    )?;
    let history_exists = connection
        .query_row(
            "SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = '_fiber_migrations'",
            [],
            |_| Ok(()),
        )
        .optional()?
        .is_some();
    let pending = if history_exists {
        pending(&connection, &migrations)?
    } else {
        migrations.iter()
    };
    Ok(pending.map(|migration| migration.name.clone()).collect())
}

fn pending<'a>(
    connection: &Connection,
    migrations: &'a [Migration],
) -> Result<std::slice::Iter<'a, Migration>> {
    let mut pending = migrations.iter();
    {
        let mut history = connection.prepare(
            "SELECT version, name, checksum FROM main._fiber_migrations ORDER BY version",
        )?;
        let mut applied = history.query([])?;
        while let Some(row) = applied.next()? {
            let version: i64 = row.get(0)?;
            let name: String = row.get(1)?;
            let checksum: Vec<u8> = row.get(2)?;
            let migration = pending
                .next()
                .filter(|migration| migration.version == version)
                .with_context(|| {
                    format!("Applied migration '{name}' is missing or out of order")
                })?;
            ensure!(
                migration.name == name && migration.checksum.as_slice() == checksum,
                "Applied migration '{name}' has changed"
            );
        }
    }

    Ok(pending)
}

fn read_migrations(directory: &Path) -> Result<Vec<Migration>> {
    let mut migrations = Vec::new();
    for entry in fs::read_dir(directory).with_context(|| {
        format!(
            "Could not read migration directory '{}'",
            directory.display()
        )
    })? {
        let path = entry?.path();
        if path.extension().is_none_or(|extension| extension != "sql") {
            continue;
        }
        ensure!(
            path.is_file(),
            "Migration '{}' must be a file",
            path.display()
        );
        let name = path
            .file_name()
            .and_then(|name| name.to_str())
            .with_context(|| format!("Migration filename must be UTF-8: '{}'", path.display()))?;
        let version = name
            .strip_suffix(".sql")
            .and_then(|stem| stem.split_once('_'))
            .filter(|(number, description)| {
                !description.is_empty() && number.bytes().all(|digit| digit.is_ascii_digit())
            })
            .and_then(|(number, _)| number.parse::<i64>().ok())
            .filter(|version| *version > 0)
            .with_context(|| format!("Expected <version>_<name>.sql for migration '{name}'"))?;
        let sql = fs::read_to_string(&path)
            .with_context(|| format!("Could not read migration '{}'", path.display()))?;
        migrations.push(Migration {
            version,
            name: name.into(),
            checksum: Sha256::digest(sql.as_bytes()).into(),
            sql,
        });
    }
    migrations.sort_unstable_by_key(|migration| migration.version);
    for pair in migrations.windows(2) {
        ensure!(
            pair[0].version != pair[1].version,
            "Migrations '{}' and '{}' use the same version",
            pair[0].name,
            pair[1].name,
        );
    }
    Ok(migrations)
}

pub(super) fn is_history_table(name: &str) -> bool {
    name.eq_ignore_ascii_case("_fiber_migrations")
}

fn authorize_script(context: AuthContext<'_>) -> Authorization {
    use AuthAction::*;

    match context.action {
        Transaction { .. } | Savepoint { .. } | Attach { .. } | Detach { .. } | Pragma { .. } => {
            Authorization::Deny
        }
        Read { table_name, .. }
        | Insert { table_name }
        | Update { table_name, .. }
        | Delete { table_name }
        | DropTable { table_name }
        | AlterTable { table_name, .. }
        | CreateTrigger { table_name, .. }
        | CreateTempTrigger { table_name, .. }
            if is_history_table(table_name) =>
        {
            Authorization::Deny
        }
        _ => Authorization::Allow,
    }
}
