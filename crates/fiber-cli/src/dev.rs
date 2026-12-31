mod banner;

use std::{
    fs::File,
    path::{Path, PathBuf},
};

use anyhow::{Context, Result};
use fiber_log::Logger;
use fiber_manifest::{LOCAL_NAMESPACE, Project};
use fiberd::{Registry, Service};
use rusqlite::Connection;
use tempfile::NamedTempFile;

use fiber_deploy::registry_writer::{
    CREATE_DATABASE, WorkflowFiles, ensure_directory, provision_database, write_namespace,
};

const STATE_DIRECTORY: &str = ".fiber";
const SERVICE_DIRECTORY: &str = "service";
const MASTER_DATABASE: &str = "master.sqlite";
const WORKFLOW_DATABASE: &str = "workflow.sqlite";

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
    write_namespace(&transaction, project, true, None, |workflow| {
        let workflow_dir = workflows_dir.join(&workflow.id);
        let files = WorkflowFiles {
            component: workflow.component.clone(),
            migrations: workflow.sqlite_migrations_path(),
            working_directory: workflow_dir.join("files"),
            database: workflow_dir.join(WORKFLOW_DATABASE),
        };
        ensure_directory(&workflow_dir)?;
        ensure_directory(&files.working_directory)?;
        if workflow.permissions.sqlite {
            provision_database(&files.database)?;
        }
        Ok(files)
    })?;
    transaction.commit()?;
    Ok(())
}
