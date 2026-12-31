use std::{
    collections::BTreeMap,
    fs::{self, OpenOptions},
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, bail, ensure};
use fiber_manifest::{Permissions, Project, Trigger};
use fiber_runtime::WorkflowRuntime;
use fiberd::{
    Registry, Workflow,
    deployment::{self, DeploymentStatus, Release},
    migrate_master_database, migrate_namespace_databases,
};
use rusqlite::{Connection, OpenFlags};
use tokio::task::spawn_blocking;

use crate::registry_writer::{
    CREATE_DATABASE, WorkflowFiles, ensure_directory, provision_database, write_namespace,
};

pub(crate) const USAGE: &str = "Usage: fiber deploy <plan|apply> <project> --database <master.sqlite> [--allow sqlite,kv,queue,events]\n\
                                \x20      fiber deploy status --database <master.sqlite>";

pub(crate) async fn run(arguments: &[&str]) -> Result<()> {
    match arguments {
        ["status", "--database", database] => show_status(deployment::status(Path::new(database))?),
        [
            mode @ ("plan" | "apply"),
            project,
            "--database",
            database,
            options @ ..,
        ] => {
            let allowed = match options {
                [] => Permissions::default(),
                ["--allow", resources] => parse_resources(resources)?,
                _ => bail!("{USAGE}"),
            };
            let master = master_path(Path::new(database))?;
            let mut project = Project::load(Path::new(project))?;
            ensure!(project.is_namespace, "Deploy from a namespace manifest");
            for workflow in &mut project.workflows {
                check_resources(&workflow.id, &workflow.permissions, &allowed)?;
                workflow.resolve_component()?;
            }
            if *mode == "plan" {
                let plan = Plan::load(project, &master).await?;
                spawn_blocking(move || plan.preview(&master)).await??;
            } else {
                apply(project, &master).await?;
            }
        }
        _ => bail!("{USAGE}"),
    }
    Ok(())
}

fn master_path(path: &Path) -> Result<PathBuf> {
    let path = std::path::absolute(path)?;
    let filename = path
        .file_name()
        .context("The master registry must be a file path")?;
    let parent = path.parent().context("Missing registry directory")?;
    Ok(parent
        .canonicalize()
        .context("Could not locate the master registry directory")?
        .join(filename))
}

fn parse_resources(resources: &str) -> Result<Permissions> {
    let mut allowed = Permissions::default();
    for resource in resources.split(',') {
        match resource.trim() {
            "sqlite" => allowed.sqlite = true,
            "kv" => allowed.kv = true,
            "queue" => allowed.queue = true,
            "events" => allowed.events = true,
            unknown => bail!("Unknown resource '{unknown}'"),
        }
    }
    Ok(allowed)
}

fn check_resources(workflow: &str, requested: &Permissions, allowed: &Permissions) -> Result<()> {
    for (resource, requested, allowed) in [
        ("sqlite", requested.sqlite, allowed.sqlite),
        ("kv", requested.kv, allowed.kv),
        ("queue", requested.queue, allowed.queue),
        ("events", requested.events, allowed.events),
    ] {
        ensure!(
            !requested || allowed,
            "Workflow '{workflow}' requests {resource}; authorize it with --allow"
        );
    }
    Ok(())
}

struct Plan {
    project: Project,
    base_path: Option<PathBuf>,
    base: Option<Registry>,
    status: DeploymentStatus,
}

impl Plan {
    async fn load(project: Project, master: &Path) -> Result<Self> {
        let exists = master.try_exists()?;
        let status = if exists {
            deployment::status(master)?
        } else {
            DeploymentStatus::default()
        };
        let base_path = status
            .serving
            .as_ref()
            .map(|release| release.registry_path.clone())
            .or_else(|| exists.then(|| master.to_owned()));
        let base = match &base_path {
            Some(path) => Some(Registry::load(path).await?),
            None => None,
        };
        for workflow in &project.workflows {
            if let Trigger::Http { path } = &workflow.trigger
                && let Some(route) = base.as_ref().and_then(|registry| registry.resolve(path))
            {
                ensure!(
                    route.namespace.id == project.namespace_id,
                    "HTTP route '{path}' is already deployed by namespace '{}'",
                    route.namespace.id,
                );
            }
        }
        Ok(Self {
            project,
            base_path,
            base,
            status,
        })
    }

    fn previous_workflows(&self) -> BTreeMap<&str, &Workflow> {
        self.base
            .iter()
            .flat_map(Registry::deployments)
            .filter(|(workflow, _)| workflow.namespace_id == self.project.namespace_id)
            .map(|(workflow, _)| (workflow.workflow_id.as_str(), workflow))
            .collect()
    }

    fn preview(&self, master: &Path) -> Result<()> {
        let previous = self.previous_workflows();
        let runtime = WorkflowRuntime::new()?;
        let mut migrations = BTreeMap::new();
        for workflow in &self.project.workflows {
            validate_component(
                &runtime,
                &workflow.id,
                &workflow.trigger,
                &workflow.component,
            )?;
            if let Some(directory) = workflow.sqlite_migrations_path() {
                let database = previous.get(workflow.id.as_str()).map_or_else(
                    || {
                        workflow_directory(master, &self.project.namespace_id, &workflow.id)
                            .join("workflow.sqlite")
                    },
                    |workflow| workflow.database_path.clone(),
                );
                let pending = fiber_sqlite::pending_migrations(&database, &directory)
                    .with_context(|| format!("Could not plan migrations for '{}'", workflow.id))?;
                migrations.insert(workflow.id.as_str(), pending);
            }
        }
        println!("Namespace: {}", self.project.namespace_id);
        for workflow in &self.project.workflows {
            let action = if previous.contains_key(workflow.id.as_str()) {
                "Update"
            } else {
                "Add"
            };
            let trigger = workflow.trigger.kind();
            let (kind, target) = match trigger {
                fiberd::WorkflowTrigger::Http(path) => ("http", path),
                fiberd::WorkflowTrigger::Queue(key) => ("queue", key),
                fiberd::WorkflowTrigger::Cron(expression) => ("cron", expression),
                fiberd::WorkflowTrigger::Event(name) => ("event", name),
            };
            println!(
                "{action} {} ({kind} {target:?}, resources: {})",
                workflow.id,
                workflow.permissions.label()
            );
            if let Some(pending) = migrations.get(workflow.id.as_str()) {
                for filename in pending {
                    println!("  Pending SQL: {filename}");
                }
            }
        }
        for id in previous.keys() {
            if !self
                .project
                .workflows
                .iter()
                .any(|workflow| workflow.id == *id)
            {
                println!("Retire {id}");
            }
        }
        Ok(())
    }

    fn stage(&self, master: &Path, release_dir: &Path, id: &str) -> Result<()> {
        let candidate = release_dir.join("registry.sqlite");
        if let Some(source) = &self.base_path {
            let connection = Connection::open_with_flags(
                source,
                OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NOFOLLOW,
            )?;
            connection.execute(
                "VACUUM INTO ?1",
                [candidate.to_str().context("Release path must be UTF-8")?],
            )?;
        }
        let runtime = WorkflowRuntime::new()?;
        let previous = self.previous_workflows();
        let mut files = Vec::new();
        for workflow in &self.project.workflows {
            let artifacts = release_dir.join(&workflow.id);
            ensure_directory(&artifacts)?;
            let component = artifacts.join("component.wasm");
            fs::copy(&workflow.component, &component)?;
            validate_component(&runtime, &workflow.id, &workflow.trigger, &component)?;
            let migrations = if let Some(source) = workflow.sqlite_migrations_path() {
                let destination = artifacts.join("migrations");
                copy_migrations(&source, &destination)?;
                Some(destination)
            } else {
                None
            };
            let state = workflow_directory(master, &self.project.namespace_id, &workflow.id);
            let (working_directory, database) = previous.get(workflow.id.as_str()).map_or_else(
                || (state.join("files"), state.join("workflow.sqlite")),
                |workflow| {
                    (
                        workflow.working_directory.clone(),
                        workflow.database_path.clone(),
                    )
                },
            );
            files.push(WorkflowFiles {
                component,
                migrations,
                working_directory,
                database,
            });
        }
        let mut connection = Connection::open_with_flags(&candidate, CREATE_DATABASE)?;
        migrate_master_database(&connection)?;
        connection.pragma_update(None, "foreign_keys", true)?;
        let transaction = connection.transaction()?;
        let mut staged = files.into_iter();
        write_namespace(&transaction, &self.project, false, Some(id), |_| {
            staged.next().context("Missing staged workflow files")
        })?;
        transaction.commit()?;
        Ok(())
    }
}

async fn apply(project: Project, master: &Path) -> Result<()> {
    let lock = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(false)
        .open(master.with_extension("deploy.lock"))?;
    lock.try_lock()
        .context("Another deployment is being prepared for this registry")?;
    let plan = Plan::load(project, master).await?;
    ensure!(
        !plan.status.pending(),
        "A release is waiting for fiberd to activate it"
    );
    let releases = master.with_file_name("releases");
    ensure_directory(&releases)?;
    let directory = tempfile::Builder::new()
        .prefix("release-")
        .tempdir_in(releases)?;
    let release_path = directory.path().to_owned();
    let id = release_path
        .file_name()
        .and_then(|name| name.to_str())
        .context("Could not derive a release ID")?
        .to_owned();
    let worker_master = master.to_owned();
    let revision = id.clone();
    let plan = spawn_blocking(move || {
        plan.stage(&worker_master, &release_path, &revision)?;
        Ok::<_, anyhow::Error>(plan)
    })
    .await??;
    let registry_path = directory.path().join("registry.sqlite");
    let candidate = Registry::load(&registry_path).await?;
    let release = Release {
        id,
        namespace_id: plan.project.namespace_id.clone(),
        registry_path,
    };
    let worker_master = master.to_owned();
    let staged_id = release.id.clone();
    spawn_blocking(move || {
        let connection = Connection::open_with_flags(&worker_master, CREATE_DATABASE)?;
        migrate_master_database(&connection)?;
        drop(connection);
        for (workflow, _) in candidate
            .deployments()
            .filter(|(workflow, _)| workflow.namespace_id == release.namespace_id)
        {
            fs::create_dir_all(&workflow.working_directory)?;
            if workflow.sqlite_enabled {
                let directory = workflow
                    .database_path
                    .parent()
                    .context("Missing workflow database directory")?;
                fs::create_dir_all(directory)?;
                if workflow.sqlite_migrations_path.is_none() {
                    provision_database(&workflow.database_path)?;
                }
            }
        }
        migrate_namespace_databases(&candidate, &worker_master, &release.namespace_id)?;
        deployment::publish(
            &worker_master,
            &release,
            plan.status
                .serving
                .as_ref()
                .map(|release| release.id.as_str()),
        )?;
        let _ = directory.keep();
        Ok::<_, anyhow::Error>(())
    })
    .await??;
    println!("Published {staged_id} for activation.");
    Ok(())
}

fn workflow_directory(master: &Path, namespace: &str, workflow: &str) -> PathBuf {
    master
        .with_file_name("namespaces")
        .join(namespace)
        .join("workflows")
        .join(workflow)
}

fn copy_migrations(source: &Path, destination: &Path) -> Result<()> {
    ensure_directory(destination)?;
    for entry in
        fs::read_dir(source).with_context(|| format!("Could not read {}", source.display()))?
    {
        let entry = entry?;
        let path = entry.path();
        if path.extension().is_some_and(|extension| extension == "sql") {
            ensure!(
                path.is_file(),
                "Migration '{}' must be a file",
                path.display()
            );
            fs::copy(&path, destination.join(entry.file_name()))?;
        }
    }
    Ok(())
}

fn validate_component(
    runtime: &WorkflowRuntime,
    id: &str,
    trigger: &Trigger,
    path: &Path,
) -> Result<()> {
    let result = match trigger {
        Trigger::Http { .. } => runtime.compile(path).map(|_| ()),
        Trigger::Queue { .. } => runtime.compile_queue(path).map(|_| ()),
        Trigger::Cron { .. } => runtime.compile_cron(path).map(|_| ()),
        Trigger::Event { .. } => runtime.compile_event(path).map(|_| ()),
    };
    result.with_context(|| format!("Cannot prepare workflow '{id}' from '{}'", path.display()))
}

fn show_status(status: DeploymentStatus) {
    for (label, release) in [("Desired", status.desired), ("Serving", status.serving)] {
        match release {
            Some(release) => println!("{label}: {} ({})", release.id, release.namespace_id),
            None => println!("{label}: none recorded"),
        }
    }
    if let Some(error) = status.activation_error {
        println!("Activation error: {error}");
    }
}
