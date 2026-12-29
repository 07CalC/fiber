use std::{
    env,
    fmt::Display,
    io::{self, IsTerminal, Write},
    net::SocketAddr,
};

use super::Deployment;
use crate::manifest::{Project, Trigger};

impl Deployment {
    pub(crate) fn print_banner(&self, address: SocketAddr) -> io::Result<()> {
        let stdout = io::stdout();
        let color = stdout.is_terminal()
            && env::var_os("NO_COLOR").is_none()
            && env::var_os("TERM").as_deref() != Some("dumb".as_ref());
        let mut output = stdout.lock();
        write_banner(&mut output, &self.project, address, color)?;
        output.flush()
    }
}

fn write_banner(
    mut output: impl Write,
    project: &Project,
    address: SocketAddr,
    color: bool,
) -> io::Result<()> {
    let version = env!("CARGO_PKG_VERSION");
    let namespace = if project.namespace_id == project.namespace_name {
        project.namespace_id.clone()
    } else {
        format!(
            "{} ({})",
            project.namespace_name.escape_debug(),
            project.namespace_id
        )
    };
    writeln!(
        output,
        "  {}\n",
        styled(format_args!("◆ fiber dev v{version}"), color, "1;96")
    )?;
    writeln!(
        output,
        "    {} {}",
        styled("Local:", color, "1;97"),
        styled(format_args!("http://{address}"), color, "96")
    )?;
    writeln!(
        output,
        "    {} {namespace}\n",
        styled("Namespace:", color, "1;97")
    )?;

    let mut rows: Vec<_> = project
        .workflows
        .iter()
        .map(|workflow| (workflow, workflow.permissions.label()))
        .collect();
    rows.sort_unstable_by_key(|(workflow, _)| workflow.id.as_str());
    let workflow_width = rows
        .iter()
        .map(|(workflow, _)| workflow.id.len())
        .max()
        .unwrap_or_default()
        .max("Workflow".len());
    let permissions_width = rows
        .iter()
        .map(|(_, permissions)| permissions.len())
        .max()
        .unwrap_or_default()
        .max("Permissions".len());
    writeln!(
        output,
        "    {}",
        styled(
            format_args!(
                "{:<workflow_width$}  {:<permissions_width$}  Trigger",
                "Workflow", "Permissions"
            ),
            color,
            "1;97",
        )
    )?;
    for (workflow, permissions) in rows {
        let trigger = match &workflow.trigger {
            Trigger::Http { path } => format!("HTTP {path}"),
            Trigger::Queue { key, concurrency } => {
                format!("Queue {key:?} (concurrency: {concurrency})")
            }
            Trigger::Cron { expression } => format!("Cron {expression:?}"),
            Trigger::Event { name } => format!("Event {name:?}"),
        };
        writeln!(
            output,
            "    {}  {}  {}",
            styled(
                format_args!("{:<workflow_width$}", workflow.id),
                color,
                "1;97"
            ),
            styled(
                format_args!("{permissions:<permissions_width$}"),
                color,
                "95"
            ),
            styled(trigger, color, "96")
        )?;
    }
    writeln!(output)
}

fn styled(text: impl Display, color: bool, sgr: &str) -> String {
    if color {
        format!("\x1b[{sgr}m{text}\x1b[0m")
    } else {
        text.to_string()
    }
}
