use std::{
    path::{Path, PathBuf},
    time::Duration,
};

use anyhow::{Context, Result, bail, ensure};
use fiber_manifest::Project;
use fiberd::deployment::{self, ActivationOutcome};
use tokio::time;

pub(crate) const USAGE: &str = "Usage: fiber deploy plan [project] --database <master.sqlite> [--allow <resources>]\n\
                                \x20      fiber deploy apply [project] --database <master.sqlite> [--allow <resources>] [--wait]\n\
                                \x20      fiber deploy status --database <master.sqlite>\n\
                                \x20      fiber deploy history --database <master.sqlite> [--namespace <id>]\n\
                                \n\
                                plan    Validate the release and show pending SQLite migrations.\n\
                                apply   Apply migrations and publish a release for fiberd.\n\
                                status  Show the daemon and activation state.\n\
                                history Show recent releases and their activation outcomes.\n\
                                \n\
                                [project]            Namespace directory, defaults to the current directory.\n\
                                --allow <resources>  Comma-separated grants: sqlite, kv, queue, events.\n\
                                --wait               Require a running daemon and wait up to 3 minutes for activation.\n\
                                --namespace <id>     Show releases for only this namespace (history).";

const ACTIVATION_TIMEOUT: Duration = Duration::from_secs(180);
const HISTORY_LIMIT: usize = 20;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    Plan,
    Apply,
    Status,
    History,
}

#[derive(Default)]
struct Options<'a> {
    project: Option<&'a str>,
    database: Option<&'a str>,
    resources: Option<&'a str>,
    namespace: Option<&'a str>,
    wait: bool,
}

impl<'a> Options<'a> {
    fn parse(mode: Mode, arguments: &[&'a str]) -> Result<Self> {
        let mut options = Self::default();
        let mut arguments = arguments.iter().copied();
        while let Some(argument) = arguments.next() {
            let (flag, inline) = if argument.starts_with("--") {
                argument
                    .split_once('=')
                    .map_or((argument, None), |(key, value)| (key, Some(value)))
            } else {
                (argument, None)
            };
            let field = match flag {
                "--database" => &mut options.database,
                "--namespace" if mode == Mode::History => &mut options.namespace,
                "--allow" if matches!(mode, Mode::Plan | Mode::Apply) => &mut options.resources,
                "--wait" if mode == Mode::Apply && inline.is_none() => {
                    ensure!(!options.wait, "Pass --wait only once");
                    options.wait = true;
                    continue;
                }
                _ if argument.starts_with('-') => {
                    bail!("Unexpected option '{argument}'. See fiber deploy --help")
                }
                _ => {
                    ensure!(
                        matches!(mode, Mode::Plan | Mode::Apply),
                        "{} takes no project directory",
                        match mode {
                            Mode::Status => "status",
                            Mode::History => "history",
                            Mode::Plan | Mode::Apply => unreachable!(),
                        }
                    );
                    ensure!(options.project.is_none(), "Pass only one project directory");
                    options.project = Some(argument);
                    continue;
                }
            };
            ensure!(field.is_none(), "Pass {flag} only once");
            *field = Some(
                inline
                    .or_else(|| arguments.next().filter(|value| !value.starts_with('-')))
                    .filter(|value| !value.is_empty())
                    .with_context(|| format!("Missing value for {flag}"))?,
            );
        }
        Ok(options)
    }
}

pub(crate) async fn run(arguments: &[&str]) -> Result<()> {
    let (mode, arguments) = match arguments {
        ["plan", rest @ ..] => (Mode::Plan, rest),
        ["apply", rest @ ..] => (Mode::Apply, rest),
        ["status", rest @ ..] => (Mode::Status, rest),
        ["history", rest @ ..] => (Mode::History, rest),
        _ => bail!("{USAGE}"),
    };
    if arguments.contains(&"--help") || arguments.contains(&"-h") {
        println!("{USAGE}");
        return Ok(());
    }
    let options = Options::parse(mode, arguments)?;
    let database = options
        .database
        .context("Pass --database <master.sqlite>")?;
    let master = master_path(Path::new(database))?;
    if mode == Mode::Status {
        return show_status(&master);
    }
    if mode == Mode::History {
        return show_history(&master, options.namespace);
    }
    let allowed = options
        .resources
        .map(fiber_deploy::parse_resources)
        .transpose()?
        .unwrap_or_default();
    let mut project = Project::load(Path::new(options.project.unwrap_or(".")))?;
    fiber_deploy::authorize(&mut project, &allowed)?;
    if mode == Mode::Plan {
        print!("{}", fiber_deploy::preview(project, &master).await?);
    } else {
        apply(project, &master, options.wait).await?;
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
        .with_context(|| format!("Create the registry directory '{}' first", parent.display()))?
        .join(filename))
}

async fn apply(project: Project, master: &Path, wait: bool) -> Result<()> {
    if wait {
        ensure!(
            deployment::daemon_running(master)?,
            "Start fiberd with this registry before using --wait. The first deploy can be published without --wait"
        );
    }
    let mut publisher = fiber_deploy::Publisher::acquire(master)?;
    let release = publisher
        .publish(project, None, async |_| Ok(()), || Ok(()))
        .await?;
    println!(
        "Published {} for namespace '{}'.",
        release.id, release.namespace_id
    );
    if wait {
        wait_for_activation(master, &release.id).await?;
        println!("Active release: {}", release.id);
    } else {
        println!("Check activation with fiber deploy status using the same --database.");
    }
    Ok(())
}

async fn wait_for_activation(master: &Path, release: &str) -> Result<()> {
    time::timeout(ACTIVATION_TIMEOUT, async {
        loop {
            let status = deployment::status(master)?;
            if status.serving.is_some_and(|serving| serving.id == release) {
                return Ok(());
            }
            if let Some(error) = status.activation_error {
                bail!("Release {release} failed to activate: {error}");
            }
            ensure!(
                deployment::daemon_running(master)?,
                "fiberd stopped while release {release} was pending. Restart fiberd to resume activation"
            );
            time::sleep(Duration::from_millis(250)).await;
        }
    })
    .await
    .with_context(|| format!(
        "Timed out waiting for {release}. The release is published. Check fiber deploy status using the same --database"
    ))?
}

fn show_status(master: &Path) -> Result<()> {
    if !master.try_exists()? {
        println!(
            "No registry at '{}'. Run fiber deploy apply to create it.",
            master.display()
        );
        return Ok(());
    }
    let status = deployment::status(master)?;
    let running = deployment::daemon_running(master)?;
    println!("Daemon: {}", if running { "running" } else { "stopped" });
    let state = if status.pending() {
        "pending"
    } else if status.activation_error.is_some() {
        "failed"
    } else if status.serving.is_some() {
        if running { "active" } else { "last activated" }
    } else {
        "no managed release"
    };
    println!("Activation: {state}");
    for (label, release) in [
        ("Desired", status.desired),
        ("Last activated", status.serving),
    ] {
        match release {
            Some(release) => println!("{label}: {} ({})", release.id, release.namespace_id),
            None => println!("{label}: none recorded"),
        }
    }
    if let Some(error) = status.activation_error {
        println!("Activation error: {error}");
    }
    Ok(())
}

fn show_history(master: &Path, namespace: Option<&str>) -> Result<()> {
    if !master.try_exists()? {
        println!(
            "No registry at '{}'. Run fiber deploy apply to create it.",
            master.display()
        );
        return Ok(());
    }
    let mut releases =
        deployment::history(master, namespace, HISTORY_LIMIT + 1).with_context(|| {
            format!(
                "Could not read deployment history from '{}'",
                master.display()
            )
        })?;
    let truncated = releases.len() > HISTORY_LIMIT;
    releases.truncate(HISTORY_LIMIT);
    if releases.is_empty() {
        match namespace {
            Some(namespace) => println!("No releases recorded for namespace '{namespace}'."),
            None => println!(
                "No deployment releases recorded in '{}'. Run fiber deploy apply to publish a release.",
                master.display()
            ),
        }
        return Ok(());
    }
    println!("Release ID  Namespace  Published  Outcome");
    for release in releases {
        let outcome = match release.outcome {
            ActivationOutcome::Pending => "pending".to_owned(),
            ActivationOutcome::Activated => "activated".to_owned(),
            ActivationOutcome::Failed(error) if error.is_empty() => "failed".to_owned(),
            ActivationOutcome::Failed(error) => format!("failed: {error}"),
            ActivationOutcome::Unknown => "unknown".to_owned(),
        };
        println!(
            "{}  {}  {}  {}",
            release.id, release.namespace_id, release.created_at, outcome
        );
    }
    if truncated {
        match namespace {
            Some(namespace) => {
                println!("Showing the latest {HISTORY_LIMIT} releases for namespace '{namespace}'.")
            }
            None => println!(
                "Showing the latest {HISTORY_LIMIT} releases; use --namespace <id> to filter."
            ),
        }
    }
    Ok(())
}
