use std::{
    fs,
    io::ErrorKind,
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, ensure};
use fiber_manifest::{Project, Trigger, WorkflowManifest};
use rusqlite::{Connection, OpenFlags, Transaction, params};

pub(crate) const CREATE_DATABASE: OpenFlags = OpenFlags::SQLITE_OPEN_CREATE
    .union(OpenFlags::SQLITE_OPEN_READ_WRITE)
    .union(OpenFlags::SQLITE_OPEN_NOFOLLOW);

pub(crate) struct WorkflowFiles {
    pub component: PathBuf,
    pub migrations: Option<PathBuf>,
    pub working_directory: PathBuf,
    pub database: PathBuf,
}

pub(crate) fn write_namespace(
    transaction: &Transaction<'_>,
    project: &Project,
    dev: bool,
    revision: Option<&str>,
    mut files: impl FnMut(&WorkflowManifest) -> Result<WorkflowFiles>,
) -> Result<()> {
    let namespace = &project.namespace_id;
    transaction.execute("DELETE FROM workflows WHERE namespace_id = ?1", [namespace])?;
    transaction.execute(
        "DELETE FROM namespace_environment WHERE namespace_id = ?1",
        [namespace],
    )?;
    transaction.execute(
        "INSERT INTO namespaces (id, name, disable_logs, description) VALUES (?1, ?2, ?3, ?4)
         ON CONFLICT(id) DO UPDATE SET name = excluded.name, disable_logs = excluded.disable_logs,
             description = excluded.description",
        params![
            namespace,
            project.namespace_name,
            project.disable_logs,
            project.description
        ],
    )?;
    for (name, entry) in project.namespace_environment(dev) {
        transaction.execute(
            "INSERT INTO namespace_environment (namespace_id, name, value) VALUES (?1, ?2, ?3)",
            params![namespace, name, entry.value],
        )?;
    }
    for workflow in &project.workflows {
        let result = files(workflow).and_then(|files| {
            write_workflow(transaction, project, workflow, &files, dev, revision)
        });
        result.with_context(|| format!("Could not deploy '{}'", workflow.path.display()))?;
    }
    Ok(())
}

fn write_workflow(
    transaction: &Transaction<'_>,
    project: &Project,
    workflow: &WorkflowManifest,
    files: &WorkflowFiles,
    dev: bool,
    revision: Option<&str>,
) -> Result<()> {
    let namespace = &project.namespace_id;
    let (route, cron, queue, event, concurrency) = match &workflow.trigger {
        Trigger::Http { path } => (Some(path), None, None, None, 1),
        Trigger::Cron { expression } => (None, Some(expression), None, None, 1),
        Trigger::Queue { key, concurrency } => (None, None, Some(key), None, *concurrency),
        Trigger::Event { name } => (None, None, None, Some(name), 1),
    };
    let permissions = &workflow.permissions;
    let migrations = files.migrations.as_deref().map(registry_path).transpose()?;
    let runtime = project.runtime_for(workflow);
    let memory_bytes = workflow
        .runtime
        .memory_bytes
        .or(project.runtime_defaults.memory_bytes)
        .map(|_| runtime.memory.value as i64);
    let timeout_ms = workflow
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
            namespace, workflow.id, revision.or(workflow.revision.as_deref()).unwrap_or("dev"),
            route, cron, queue, event, registry_path(&files.component)?,
            registry_path(&files.working_directory)?, registry_path(&files.database)?,
            permissions.sqlite, permissions.kv, permissions.queue, permissions.events, concurrency as i64,
            workflow.disable_logs, migrations, workflow.name, workflow.description, memory_bytes, timeout_ms,
        ],
    )?;
    for (name, entry) in workflow.workflow_environment(dev) {
        transaction.execute(
            "INSERT INTO workflow_environment (namespace_id, workflow_id, name, value) VALUES (?1, ?2, ?3, ?4)",
            params![namespace, workflow.id, name, entry.value],
        )?;
    }
    Ok(())
}

pub(crate) fn provision_database(path: &Path) -> Result<()> {
    Connection::open_with_flags(path, CREATE_DATABASE)
        .with_context(|| format!("Could not initialize '{}'", path.display()))?;
    Ok(())
}

pub(crate) fn ensure_directory(path: &Path) -> Result<()> {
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
