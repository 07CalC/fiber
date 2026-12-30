mod banner;

use std::{
    fs::{self, File},
    io::ErrorKind,
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, ensure};
use fiber_log::Logger;
use fiber_manifest::{LOCAL_NAMESPACE, Project, Trigger, WorkflowManifest};
use fiberd::{Registry, Service};
use rusqlite::{Connection, OpenFlags, Transaction, params};
use tempfile::NamedTempFile;

const STATE_DIRECTORY: &str = ".fiber";
const SERVICE_DIRECTORY: &str = "service";
const MASTER_DATABASE: &str = "master.sqlite";
const WORKFLOW_DATABASE: &str = "workflow.sqlite";

const CREATE_DATABASE: OpenFlags = OpenFlags::SQLITE_OPEN_CREATE
    .union(OpenFlags::SQLITE_OPEN_READ_WRITE)
    .union(OpenFlags::SQLITE_OPEN_NOFOLLOW);

pub(crate) struct Deployment {
    project: Project,
    // Keep other instances from replacing this project's deployment while serving.
    _lock: File,
}

pub(crate) fn master_database(project: &Path) -> PathBuf {
    project
        .join(STATE_DIRECTORY)
        .join(SERVICE_DIRECTORY)
        .join(MASTER_DATABASE)
}

pub(crate) fn migrate(directory: &Path) -> Result<()> {
    let directory = directory.canonicalize()?;
    let project = Project::load(&directory)?;
    let mut workflows = project
        .workflows
        .iter()
        .filter_map(|workflow| Some((workflow, workflow.sqlite_migrations_path()?)))
        .peekable();
    if workflows.peek().is_none() {
        println!("No workflow SQLite migrations configured.");
        return Ok(());
    }

    let state_directory = directory.join(STATE_DIRECTORY);
    ensure_directory(&state_directory)?;
    let workflows_dir = workflows_directory(&state_directory, &project.namespace_id)?;
    for (workflow, migrations) in workflows {
        let workflow_dir = workflows_dir.join(&workflow.id);
        ensure_directory(&workflow_dir)?;
        let database = workflow_dir.join(WORKFLOW_DATABASE);
        fiber_sqlite::migrate(&database, &migrations).with_context(|| {
            format!(
                "Could not migrate SQLite database '{}' for workflow '{}/{}'",
                database.display(),
                project.namespace_id,
                workflow.id
            )
        })?;
        println!(
            "SQLite migrations up to date for {}/{}",
            project.namespace_id, workflow.id
        );
    }
    Ok(())
}

pub(crate) async fn load(
    directory: PathBuf,
    project: Project,
    verbose: bool,
) -> Result<(Service, Deployment)> {
    let database = master_database(&directory);
    let (deployment, snapshot) = tokio::task::spawn_blocking(move || prepare(&directory, project))
        .await
        .context("Dev project setup task failed")??;
    let registry = Registry::load(snapshot.path()).await?;
    let logger = if registry.logs_disabled() {
        Logger::disabled()
    } else if verbose {
        Logger::verbose_dev_console()?
    } else {
        Logger::dev_console()?
    };
    let service = Service::load_registry(snapshot.path(), registry, logger).await?;

    tokio::task::spawn_blocking(move || {
        snapshot
            .persist(&database)
            .with_context(|| format!("Could not publish dev registry '{}'", database.display()))
    })
    .await
    .context("Dev registry publish task failed")??;
    Ok((service, deployment))
}

fn prepare(directory: &Path, mut project: Project) -> Result<(Deployment, NamedTempFile)> {
    for workflow in &mut project.workflows {
        workflow.resolve_component()?;
    }
    let state_directory = directory.join(STATE_DIRECTORY);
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

    let service_dir = state_directory.join(SERVICE_DIRECTORY);
    ensure_directory(&service_dir)?;
    let workflows_dir = workflows_directory(&state_directory, &project.namespace_id)?;

    // The candidate must be beside the active registry so fiberd opens the
    // same resources.sqlite while preparing it. A failed load drops the candidate.
    let snapshot = tempfile::Builder::new()
        .prefix(".master-")
        .suffix(".sqlite")
        .tempfile_in(&service_dir)
        .with_context(|| {
            format!(
                "Could not stage a dev registry in '{}'",
                service_dir.display()
            )
        })?;
    write_deployment(snapshot.path(), &project, &workflows_dir)
        .context("Could not prepare the dev registry")?;
    let deployment = Deployment {
        project,
        _lock: lock,
    };
    Ok((deployment, snapshot))
}

fn workflows_directory(state_directory: &Path, namespace: &str) -> Result<PathBuf> {
    let workflows = if namespace == LOCAL_NAMESPACE {
        state_directory.join("workflows")
    } else {
        let namespaces = state_directory.join("namespaces");
        ensure_directory(&namespaces)?;
        let namespace_dir = namespaces.join(namespace);
        ensure_directory(&namespace_dir)?;
        namespace_dir.join("workflows")
    };
    ensure_directory(&workflows)?;
    Ok(workflows)
}

fn write_deployment(database: &Path, project: &Project, workflows_dir: &Path) -> Result<()> {
    let mut connection = Connection::open_with_flags(database, CREATE_DATABASE)?;
    fiberd::migrate_master_database(&connection)?;
    connection.pragma_update(None, "foreign_keys", true)?;

    let transaction = connection.transaction()?;
    transaction.execute(
        "INSERT INTO namespaces (id, name, disable_logs, description) VALUES (?1, ?2, ?3, ?4)",
        params![
            project.namespace_id,
            project.namespace_name,
            project.disable_logs,
            project.description,
        ],
    )?;
    for (name, entry) in project.namespace_environment(true) {
        transaction.execute(
            "INSERT INTO namespace_environment (namespace_id, name, value) VALUES (?1, ?2, ?3)",
            params![project.namespace_id, name, entry.value],
        )?;
    }
    for workflow in &project.workflows {
        write_workflow(&transaction, project, workflows_dir, workflow)
            .with_context(|| format!("Could not deploy '{}'", workflow.path.display()))?;
    }
    transaction.commit()?;
    Ok(())
}

fn write_workflow(
    transaction: &Transaction<'_>,
    project: &Project,
    workflows_dir: &Path,
    manifest: &WorkflowManifest,
) -> Result<()> {
    let namespace = &project.namespace_id;
    let workflow_dir = workflows_dir.join(&manifest.id);
    let files_dir = workflow_dir.join("files");
    ensure_directory(&workflow_dir)?;
    ensure_directory(&files_dir)?;
    let workflow_db = workflow_dir.join(WORKFLOW_DATABASE);
    if manifest.permissions.sqlite {
        Connection::open_with_flags(&workflow_db, CREATE_DATABASE)
            .with_context(|| format!("Could not initialize '{}'", workflow_db.display()))?;
    }

    let (route, cron, queue, event, concurrency) = match &manifest.trigger {
        Trigger::Http { path } => (Some(path), None, None, None, 1),
        Trigger::Cron { expression } => (None, Some(expression), None, None, 1),
        Trigger::Queue { key, concurrency } => (None, None, Some(key), None, *concurrency),
        Trigger::Event { name } => (None, None, None, Some(name), 1),
    };
    let permissions = &manifest.permissions;
    let sqlite_migrations = manifest.sqlite_migrations_path();
    let sqlite_migrations = sqlite_migrations
        .as_deref()
        .map(registry_path)
        .transpose()?;
    let runtime = project.runtime_for(manifest);
    let memory_bytes = manifest
        .runtime
        .memory_bytes
        .or(project.runtime_defaults.memory_bytes)
        .map(|_| runtime.memory.value as i64);
    let timeout_ms = manifest
        .runtime
        .timeout_ms
        .or(project.runtime_defaults.timeout_ms)
        .map(|_| runtime.timeout.value as i64);
    transaction.execute(
        "INSERT INTO workflows (
             namespace_id, workflow_id, revision, route_path, cron_expression,
             queue_key, event_name, component_path, working_directory, database_path,
             sqlite_enabled, kv_enabled, queue_enabled, events_enabled, queue_concurrency,
             disable_logs, sqlite_migrations_path, name, description, memory_bytes, timeout_ms
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19, ?20, ?21)",
        params![
            namespace,
            manifest.id,
            manifest.revision.as_deref().unwrap_or("dev"),
            route,
            cron,
            queue,
            event,
            registry_path(&manifest.component)?,
            registry_path(&files_dir)?,
            registry_path(&workflow_db)?,
            permissions.sqlite,
            permissions.kv,
            permissions.queue,
            permissions.events,
            concurrency as i64,
            manifest.disable_logs,
            sqlite_migrations,
            manifest.name,
            manifest.description,
            memory_bytes,
            timeout_ms,
        ],
    )?;
    for (name, entry) in manifest.workflow_environment(true) {
        transaction.execute(
            "INSERT INTO workflow_environment (namespace_id, workflow_id, name, value) VALUES (?1, ?2, ?3, ?4)",
            params![namespace, manifest.id, name, entry.value],
        )?;
    }
    Ok(())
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

fn registry_path(path: &Path) -> Result<&str> {
    path.to_str()
        .with_context(|| format!("Path '{}' must be UTF-8", path.display()))
}
