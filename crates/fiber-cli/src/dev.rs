use std::{
    fs::{self, File},
    io::ErrorKind,
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, ensure};
use fiber_log::Logger;
use fiberd::Service;
use rusqlite::{Connection, OpenFlags, Transaction, params};
use tempfile::NamedTempFile;

use crate::manifest::{LOCAL_NAMESPACE, Project, Trigger, WorkflowManifest};

const CREATE_DATABASE: OpenFlags = OpenFlags::SQLITE_OPEN_CREATE
    .union(OpenFlags::SQLITE_OPEN_READ_WRITE)
    .union(OpenFlags::SQLITE_OPEN_NOFOLLOW);

pub(crate) struct Deployment {
    pub(crate) state_directory: PathBuf,
    pub(crate) namespace: String,
    pub(crate) routes: Vec<String>,
    // Keep other instances from replacing this project's deployment while serving.
    _lock: File,
}

pub(crate) async fn load(directory: PathBuf) -> Result<(Service, Deployment)> {
    let (deployment, snapshot) = tokio::task::spawn_blocking(move || prepare(&directory))
        .await
        .context("Dev project setup task failed")??;
    let service = Service::load_with_logger(snapshot.path(), Logger::dev_console()?).await?;

    let database = deployment.state_directory.join("service/master.sqlite");
    tokio::task::spawn_blocking(move || {
        snapshot
            .persist(&database)
            .with_context(|| format!("Could not publish dev registry '{}'", database.display()))
    })
    .await
    .context("Dev registry publish task failed")??;
    Ok((service, deployment))
}

fn prepare(directory: &Path) -> Result<(Deployment, NamedTempFile)> {
    let project = Project::load(directory)?;
    let state_directory = directory.join(".fiber");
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
    ensure_directory(&service_dir)?;
    // Keep the standalone layout for the existing local namespace.
    let workflows_dir = if project.namespace_id == LOCAL_NAMESPACE {
        state_directory.join("workflows")
    } else {
        let namespaces_dir = state_directory.join("namespaces");
        ensure_directory(&namespaces_dir)?;
        let namespace_dir = namespaces_dir.join(&project.namespace_id);
        ensure_directory(&namespace_dir)?;
        namespace_dir.join("workflows")
    };
    ensure_directory(&workflows_dir)?;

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
    let routes = write_deployment(snapshot.path(), &project, &workflows_dir)
        .context("Could not prepare the dev registry")?;
    let deployment = Deployment {
        state_directory,
        namespace: project.namespace_id,
        routes,
        _lock: lock,
    };
    Ok((deployment, snapshot))
}

fn write_deployment(
    database: &Path,
    project: &Project,
    workflows_dir: &Path,
) -> Result<Vec<String>> {
    let mut connection = Connection::open_with_flags(database, CREATE_DATABASE)?;
    fiberd::migrate_master_database(&connection)?;
    connection.pragma_update(None, "foreign_keys", true)?;

    let transaction = connection.transaction()?;
    transaction.execute(
        "INSERT INTO namespaces (id, name) VALUES (?1, ?2)",
        params![project.namespace_id, project.namespace_name],
    )?;
    let mut routes = Vec::new();
    for workflow in &project.workflows {
        let route = write_workflow(&transaction, &project.namespace_id, workflows_dir, workflow)
            .with_context(|| format!("Could not deploy '{}'", workflow.path.display()))?;
        routes.extend(route);
    }
    transaction.commit()?;
    Ok(routes)
}

fn write_workflow(
    transaction: &Transaction<'_>,
    namespace: &str,
    workflows_dir: &Path,
    manifest: &WorkflowManifest,
) -> Result<Option<String>> {
    let workflow_dir = workflows_dir.join(&manifest.id);
    let files_dir = workflow_dir.join("files");
    ensure_directory(&workflow_dir)?;
    ensure_directory(&files_dir)?;
    let workflow_db = workflow_dir.join("workflow.sqlite");
    if manifest.permissions.sqlite {
        Connection::open_with_flags(&workflow_db, CREATE_DATABASE)
            .with_context(|| format!("Could not initialize '{}'", workflow_db.display()))?;
    }

    let (route, cron, queue, event) = match &manifest.trigger {
        Trigger::Http { path } => (Some(path), None, None, None),
        Trigger::Cron { expression } => (None, Some(expression), None, None),
        Trigger::Queue { key } => (None, None, Some(key), None),
        Trigger::Event { name } => (None, None, None, Some(name)),
    };
    let permissions = &manifest.permissions;
    transaction.execute(
        "INSERT INTO workflows (
             namespace_id, workflow_id, revision, route_path, cron_expression,
             queue_key, event_name, component_path, working_directory, database_path,
             sqlite_enabled, kv_enabled, queue_enabled, events_enabled
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)",
        params![
            namespace,
            manifest.id,
            manifest.revision,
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
        ],
    )?;
    Ok(route.cloned())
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
