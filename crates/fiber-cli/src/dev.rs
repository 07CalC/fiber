use std::{
    fs::{self, File},
    io::ErrorKind,
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, OpenFlags, params};

use crate::manifest::{Manifest, Trigger};

const NAMESPACE: &str = "dev";
const CREATE_DATABASE: OpenFlags = OpenFlags::SQLITE_OPEN_CREATE
    .union(OpenFlags::SQLITE_OPEN_READ_WRITE)
    .union(OpenFlags::SQLITE_OPEN_NOFOLLOW);

pub(crate) struct Deployment {
    pub(crate) state_directory: PathBuf,
    pub(crate) database: PathBuf,
    pub(crate) route: Option<String>,
    // Keep other instances from replacing this project's deployment while serving.
    _lock: File,
}

pub(crate) fn prepare(project: &Path) -> Result<Deployment> {
    let manifest = Manifest::load(project)?;
    let state_directory = project.join(".fiber");
    ensure_directory(&state_directory)?;
    let lock = File::options()
        .write(true)
        .create(true)
        .truncate(false)
        .open(state_directory.join("dev.lock"))
        .context("Could not open the dev project lock")?;
    lock.try_lock().context(
        "Could not lock .fiber; check whether fiber dev is already running in this project",
    )?;

    let service_dir = state_directory.join("service");
    let workflows_dir = state_directory.join("workflows");
    let workflow_dir = workflows_dir.join(&manifest.id);
    let files_dir = workflow_dir.join("files");
    for directory in [&service_dir, &workflows_dir, &workflow_dir, &files_dir] {
        ensure_directory(directory)?;
    }
    let workflow_db = workflow_dir.join("workflow.sqlite");
    if manifest.permissions.sqlite {
        Connection::open_with_flags(&workflow_db, CREATE_DATABASE)
            .with_context(|| format!("Could not initialize '{}'", workflow_db.display()))?;
    }

    let database = service_dir.join("master.sqlite");
    let route =
        write_deployment(&database, &manifest, &files_dir, &workflow_db).with_context(|| {
            format!(
                "Could not prepare dev deployment in '{}'",
                database.display()
            )
        })?;
    Ok(Deployment {
        state_directory,
        database,
        route,
        _lock: lock,
    })
}

fn ensure_directory(path: &Path) -> Result<()> {
    match fs::create_dir(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == ErrorKind::AlreadyExists => {
            ensure!(
                fs::symlink_metadata(path)?.is_dir(),
                "'{}' must be a directory",
                path.display()
            );
            Ok(())
        }
        Err(error) => Err(error).with_context(|| format!("Could not create '{}'", path.display())),
    }
}

fn write_deployment(
    database: &Path,
    manifest: &Manifest,
    files_dir: &Path,
    workflow_db: &Path,
) -> Result<Option<String>> {
    let mut connection = Connection::open_with_flags(database, CREATE_DATABASE)?;
    fiberd::migrate_master_database(&connection)?;
    connection.pragma_update(None, "foreign_keys", true)?;

    let (route, cron, queue, event) = match &manifest.trigger {
        Trigger::Http { path } => (Some(path), None, None, None),
        Trigger::Cron { expression } => (None, Some(expression), None, None),
        Trigger::Queue { key } => (None, None, Some(key), None),
        Trigger::Event { name } => (None, None, None, Some(name)),
    };
    let transaction = connection.transaction()?;
    transaction.execute(
        "INSERT INTO namespaces (id, name) VALUES (?1, 'Development') ON CONFLICT (id) DO NOTHING",
        [NAMESPACE],
    )?;
    // The manifest is the only active dev workflow. Keep its resources, even if
    // the developer switches to a different workflow ID and comes back later.
    transaction.execute("DELETE FROM workflows WHERE namespace_id = ?1", [NAMESPACE])?;
    let permissions = &manifest.permissions;
    transaction.execute(
        "INSERT INTO workflows (
             namespace_id, workflow_id, revision, route_path, cron_expression,
             queue_key, event_name, component_path, working_directory, database_path,
             sqlite_enabled, kv_enabled, queue_enabled, events_enabled
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)",
        params![
            NAMESPACE,
            manifest.id,
            manifest.revision,
            route,
            cron,
            queue,
            event,
            registry_path(&manifest.component)?,
            registry_path(files_dir)?,
            registry_path(workflow_db)?,
            permissions.sqlite,
            permissions.kv,
            permissions.queue,
            permissions.events,
        ],
    )?;
    transaction.commit()?;
    Ok(route.cloned())
}

fn registry_path(path: &Path) -> Result<&str> {
    path.to_str()
        .with_context(|| format!("Path '{}' must be UTF-8", path.display()))
}
