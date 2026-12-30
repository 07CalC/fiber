use std::{
    env,
    io::{self, Write},
};

use anyhow::{Context, Result, ensure};
use fiber_queue::{JobState, inspect_job};
use fiberd::{Registry, Workflow, WorkflowTrigger};

use fiber_manifest::Permissions;

use crate::dev::master_database;

pub(crate) async fn run(job_id: Option<&str>) -> Result<()> {
    let project = env::current_dir().context("Could not determine the project directory")?;
    let database = master_database(&project);
    ensure!(
        database
            .try_exists()
            .with_context(|| format!("Could not locate '{}'", database.display()))?,
        "No local deployment in '{}'; run `fiber dev` here first",
        project.display()
    );
    let registry = Registry::load(&database).await?;
    let mut deployments: Vec<_> = registry.deployments().collect();
    let (first, _) = deployments
        .first()
        .copied()
        .context("No deployed workflows")?;
    let namespace = &first.namespace_id;
    ensure!(
        deployments
            .iter()
            .all(|(workflow, _)| workflow.namespace_id == *namespace),
        "A local deployment must contain workflows from one namespace"
    );

    if let Some(id) = job_id {
        let resources = database.with_file_name("resources.sqlite");
        let job_namespace = namespace.clone();
        let job_id = id.to_owned();
        let job = tokio::task::spawn_blocking(move || inspect_job(&resources, &job_namespace, &job_id))
            .await
            .context("Queue inspection task failed")?
            .with_context(|| format!("Could not inspect queue job {id:?} in namespace {namespace:?}"))?
            .with_context(|| {
                format!(
                    "No outstanding queue job {id:?} in namespace {namespace:?}; acknowledged jobs are removed"
                )
            })?;
        let consumer = deployments
            .iter()
            .find_map(|(workflow, trigger)| match trigger {
                WorkflowTrigger::Queue(key) if *key == job.key.as_str() => {
                    Some(&workflow.workflow_id)
                }
                _ => None,
            });

        let mut output = io::stdout().lock();
        writeln!(output, "Job: {id}")?;
        writeln!(output, "Namespace: {namespace}")?;
        if let Some(description) = registry
            .namespace(namespace)
            .and_then(|namespace| namespace.description.as_deref())
        {
            writeln!(output, "Description: {}", description.escape_debug())?;
        }
        writeln!(output, "Delivery key: {:?}", job.key)?;
        writeln!(output, "Attempts: {}", job.attempt)?;
        match job.state {
            JobState::Pending => writeln!(output, "Status: pending")?,
            JobState::Leased { remaining } => writeln!(
                output,
                "Status: leased (expires in {} ms unless renewed or acknowledged)",
                remaining.as_millis()
            )?,
            JobState::ReadyToRetry => writeln!(output, "Status: ready to retry (lease expired)")?,
        }
        match consumer {
            Some(workflow) => writeln!(output, "Consumer: {workflow}")?,
            None => writeln!(output, "Consumer: none deployed for this delivery key")?,
        }
    } else {
        deployments.sort_unstable_by_key(|(workflow, _)| workflow.workflow_id.as_str());
        let mut output = io::stdout().lock();
        writeln!(output, "Namespace: {namespace}")?;
        writeln!(output, "Workflows:")?;
        for (workflow, trigger) in deployments {
            write_workflow(&mut output, workflow, trigger, &registry)?;
        }
    }
    Ok(())
}

fn write_workflow(
    output: &mut impl Write,
    workflow: &Workflow,
    trigger: WorkflowTrigger<'_>,
    registry: &Registry,
) -> io::Result<()> {
    let (kind, target) = match trigger {
        WorkflowTrigger::Http(path) => ("http", path),
        WorkflowTrigger::Cron(expression) => ("cron", expression),
        WorkflowTrigger::Queue(key) => ("queue", key),
        WorkflowTrigger::Event(name) => ("event", name),
    };
    let permissions = Permissions {
        sqlite: workflow.sqlite_enabled,
        kv: workflow.kv_enabled,
        queue: workflow.queue_enabled,
        events: workflow.events_enabled,
    };

    writeln!(
        output,
        "  {} (revision {:?})",
        workflow.workflow_id, workflow.revision
    )?;
    writeln!(output, "    Trigger: {kind} {target:?}")?;
    writeln!(output, "    Permissions: {}", permissions.label())?;
    if workflow.disable_logs {
        writeln!(output, "    Logging: disabled")?;
    }
    if let WorkflowTrigger::Queue(key) = trigger
        && let Some(concurrency) = registry.queue_concurrency(&workflow.namespace_id, key)
    {
        writeln!(output, "    Concurrency: {concurrency}")?;
    }
    if let Some(name) = &workflow.name {
        writeln!(output, "    Name: {}", name.escape_debug())?;
    }
    if let Some(description) = &workflow.description {
        writeln!(output, "    Description: {}", description.escape_debug())?;
    }
    if workflow.memory_bytes.is_some() || workflow.timeout_ms.is_some() {
        writeln!(
            output,
            "    Runtime: {} B, {} ms",
            workflow.memory_limit(),
            trigger.timeout_ms(workflow.timeout_ms)
        )?;
    }
    writeln!(
        output,
        "    Files: {}",
        workflow.working_directory.display()
    )
}
