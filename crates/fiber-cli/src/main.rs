//! Create and run local Fiber workflow projects.

use std::{env, path::Path};

use anyhow::{Context, Result, bail};
use fiber_manifest::Project;
use tokio::net::TcpListener;

mod check;
mod deploy;
mod dev;
mod init;
mod inspect;
mod remote;

const USAGE: &str = "Usage: fiber <command>\n\
                     \n\
                     fiber init [directory]  Create a Rust workflow namespace.\n\
                     fiber dev [options]     Run a local workflow or namespace.\n\
                     fiber deploy          Plan or publish a namespace release.\n\
                     fiber check            Validate manifests and show effective local settings.\n\
                     fiber migrate           Apply local workflow SQLite migrations.\n\
                     fiber inspect [job ID]  Inspect deployed workflows or a local queue job.";

const INIT_USAGE: &str = "Usage: fiber init [directory]\n\
                          \n\
                          Create a Rust workflow namespace in the given directory.\n\
                          Defaults to the current directory.";

const DEV_USAGE: &str = "Usage: fiber dev [--listen <address>] [--verbose]\n\
                     \n\
                     Run the workflow or namespace declared in ./fiber.toml.\n\
                     \n\
                     --listen <address>  Override the manifest's local listen address.\n\
                     --verbose           Show full invocation details.";

const MIGRATE_USAGE: &str = "Usage: fiber migrate\n\
                         \n\
                         Apply pending SQLite migrations for the workflows in ./fiber.toml.";

const CHECK_USAGE: &str = "Usage: fiber check\n\
                         \n\
                         Validate ./fiber.toml and show effective local settings.";

const INSPECT_USAGE: &str = "Usage: fiber inspect [job <id>]\n\
                         \n\
                         Run from the directory where you started fiber dev.\n\
                         With no arguments, list workflows in the last successful deployment.\n\
                         Use fiber inspect job <id> to look up an outstanding queue job.";

#[tokio::main]
async fn main() -> Result<()> {
    let arguments = env::args_os()
        .skip(1)
        .map(|arg| arg.into_string().ok().context("Arguments must be UTF-8"))
        .collect::<Result<Vec<_>>>()?;
    let arguments: Vec<_> = arguments.iter().map(String::as_str).collect();
    match arguments.as_slice() {
        [] | ["--help" | "-h"] => println!("{USAGE}"),
        ["init", "--help" | "-h"] => println!("{INIT_USAGE}"),
        ["dev", "--help" | "-h"] => println!("{DEV_USAGE}"),
        ["deploy"] | ["deploy", "--help" | "-h"] => {
            println!("{}\n\n{}", deploy::USAGE, remote::USAGE)
        }
        ["deploy", arguments @ ..] if remote_deploy(arguments) => remote::run(arguments).await?,
        ["deploy", arguments @ ..] => deploy::run(arguments).await?,
        ["check", "--help" | "-h"] => println!("{CHECK_USAGE}"),
        ["migrate", "--help" | "-h"] => println!("{MIGRATE_USAGE}"),
        ["init"] => init::run(Path::new("."))?,
        ["init", directory] if !directory.starts_with('-') => init::run(Path::new(directory))?,
        ["init", ..] => bail!("{INIT_USAGE}"),
        ["dev", options @ ..] => run_dev(options).await?,
        ["check"] => check::run()?,
        ["check", ..] => bail!("{CHECK_USAGE}"),
        ["migrate"] => {
            let project =
                env::current_dir().context("Could not determine the project directory")?;
            tokio::task::spawn_blocking(move || dev::migrate(&project))
                .await
                .context("Local migration task failed")??;
        }
        ["migrate", ..] => bail!("{MIGRATE_USAGE}"),
        ["inspect", "--help" | "-h"] | ["inspect", "job", "--help" | "-h"] => {
            println!("{INSPECT_USAGE}");
        }
        ["inspect"] => inspect::run(None).await?,
        ["inspect", "job", id] if !id.starts_with('-') && !id.is_empty() => {
            inspect::run(Some(id)).await?;
        }
        ["inspect", ..] => bail!("{INSPECT_USAGE}"),
        _ => bail!("{USAGE}"),
    }
    Ok(())
}

async fn run_dev(mut options: &[&str]) -> Result<()> {
    let mut address = None;
    let mut verbose = false;
    while !options.is_empty() {
        match options {
            ["--listen", value, rest @ ..] if address.is_none() && !value.starts_with('-') => {
                address = Some(
                    value
                        .parse()
                        .with_context(|| format!("Invalid listen address '{value}'"))?,
                );
                options = rest;
            }
            ["--verbose", rest @ ..] if !verbose => {
                verbose = true;
                options = rest;
            }
            _ => bail!("{DEV_USAGE}"),
        }
    }
    let directory = env::current_dir().context("Could not determine the project directory")?;
    let project = Project::load(&directory)?;
    let address = project.dev_address(address);
    let listener = TcpListener::bind(address)
        .await
        .with_context(|| format!("Could not listen on {address}"))?;
    let (service, deployment) = dev::load(directory, project, verbose).await?;

    deployment
        .print_banner(listener.local_addr()?)
        .context("Could not print the dev startup banner")?;
    service
        .serve(listener, async {
            if let Err(error) = tokio::signal::ctrl_c().await {
                eprintln!("[fiber]: Could not listen for shutdown: {error}");
            }
        })
        .await
        .context("Dev service failed")
}

fn remote_deploy(arguments: &[&str]) -> bool {
    let has_option = |name: &str| {
        arguments
            .iter()
            .any(|arg| *arg == name || arg.split_once('=').is_some_and(|(flag, _)| flag == name))
    };
    arguments.first() == Some(&"bundle")
        || has_option("--server")
        || (!has_option("--database") && std::env::var_os("FIBER_SERVER").is_some())
}
