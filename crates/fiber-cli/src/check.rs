use std::{
    env,
    fmt::Display,
    io::{self, Write},
};

use anyhow::{Context, Result, ensure};
use fiber_manifest::{Project, Setting, Trigger};

pub(crate) fn run() -> Result<()> {
    let directory = env::current_dir().context("Could not determine the project directory")?;
    let project = Project::load(&directory)?;
    for workflow in &project.workflows {
        if let Some(migrations) = workflow.sqlite_migrations_path() {
            ensure!(
                migrations.is_dir(),
                "Invalid SQLite migration directory '{}' in '{}'",
                migrations.display(),
                workflow.path.display(),
            );
        }
    }
    let mut output = io::stdout().lock();
    writeln!(
        output,
        "Namespace: {} ({})",
        project.namespace_name.escape_debug(),
        project.namespace_id
    )?;
    if let Some(description) = &project.description {
        writeln!(output, "Description: {}", description.escape_debug())?;
    }
    let address_source = if project.dev.listen.is_some() {
        "manifest [dev]"
    } else {
        "CLI default"
    };
    writeln!(
        output,
        "Dev listen: {} ({address_source})",
        project.dev_address(None)
    )?;

    for workflow in &project.workflows {
        writeln!(output, "\nWorkflow: {}", workflow.id)?;
        if let Some(name) = &workflow.name {
            writeln!(output, "  Name: {}", name.escape_debug())?;
        }
        if let Some(description) = &workflow.description {
            writeln!(output, "  Description: {}", description.escape_debug())?;
        }
        writeln!(output, "  Manifest: {}", workflow.path.display())?;
        writeln!(
            output,
            "  Component: {}",
            workflow.path.with_file_name(&workflow.component).display()
        )?;
        match &workflow.trigger {
            Trigger::Http { path } => writeln!(output, "  Trigger: HTTP {path}")?,
            Trigger::Cron { expression } => writeln!(output, "  Trigger: cron {expression:?}")?,
            Trigger::Queue { key, concurrency } => writeln!(
                output,
                "  Trigger: queue {key:?} (concurrency {concurrency})"
            )?,
            Trigger::Event { name } => writeln!(output, "  Trigger: event {name:?}")?,
        }
        writeln!(output, "  Resources: {}", workflow.permissions.label())?;
        if let Some(path) = workflow.sqlite_migrations_path() {
            writeln!(output, "  SQLite migrations: {}", path.display())?;
        }
        let logging = if project.disable_logs {
            "disabled (namespace)"
        } else if workflow.disable_logs {
            "disabled (workflow)"
        } else {
            "enabled"
        };
        writeln!(output, "  Logging: {logging}")?;
        let runtime = project.runtime_for(workflow);
        write_limit(&mut output, "Memory", runtime.memory, "B")?;
        write_limit(&mut output, "Timeout", runtime.timeout, "ms")?;

        let mut environment = project.namespace_environment(true);
        environment.extend(workflow.workflow_environment(true));
        if !environment.is_empty() {
            writeln!(output, "  Dev environment:")?;
            for (name, entry) in environment {
                writeln!(
                    output,
                    "    {name:?} = {:?} ({})",
                    entry.value, entry.source
                )?;
            }
        }
    }
    Ok(())
}

fn write_limit(
    output: &mut impl Write,
    name: &str,
    setting: Setting<impl Display>,
    unit: &str,
) -> io::Result<()> {
    let cap = if setting.capped {
        ", capped by daemon"
    } else {
        ""
    };
    writeln!(
        output,
        "  {name}: {} {unit} ({}{cap})",
        setting.value, setting.source
    )
}
