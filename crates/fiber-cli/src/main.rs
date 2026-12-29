//! Create and run local Fiber workflow projects.

use std::{env, net::SocketAddr, path::Path};

use anyhow::{Context, Result, bail};
use tokio::net::TcpListener;

mod dev;
mod init;
mod manifest;

const USAGE: &str = "Usage: fiber <command>\n\
                     \n\
                     fiber init [directory]          Create a Rust workflow namespace.\n\
                     fiber dev [--listen <address>]  Run a local workflow or namespace.";

const INIT_USAGE: &str = "Usage: fiber init [directory]\n\
                          \n\
                          Create a Rust workflow namespace in the given directory.\n\
                          Defaults to the current directory.";

const DEV_USAGE: &str = "Usage: fiber dev [--listen <address>]\n\
                     \n\
                     Run the workflow or namespace declared in ./fiber.toml.\n\
                     The default listen address is 127.0.0.1:3000.";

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
        ["init"] => init::run(Path::new("."))?,
        ["init", directory] if !directory.starts_with('-') => init::run(Path::new(directory))?,
        ["init", ..] => bail!("{INIT_USAGE}"),
        ["dev"] => serve_dev(SocketAddr::from(([127, 0, 0, 1], 3000))).await?,
        ["dev", "--listen", address] => {
            let address = address
                .parse()
                .with_context(|| format!("Invalid listen address '{address}'"))?;
            serve_dev(address).await?;
        }
        ["dev", ..] => bail!("{DEV_USAGE}"),
        _ => bail!("{USAGE}"),
    }
    Ok(())
}

async fn serve_dev(address: SocketAddr) -> Result<()> {
    let project = env::current_dir().context("Could not determine the project directory")?;
    let listener = TcpListener::bind(address)
        .await
        .with_context(|| format!("Could not listen on {address}"))?;
    let (service, deployment) = dev::load(project).await?;

    let address = listener.local_addr()?;
    println!("fiber dev listening on http://{address}");
    println!("Namespace: {}", deployment.namespace);
    for route in &deployment.routes {
        println!("Workflow: http://{address}{route}");
    }
    println!("State: {}", deployment.state_directory.display());
    service
        .serve(listener, async {
            if let Err(error) = tokio::signal::ctrl_c().await {
                eprintln!("Could not listen for shutdown: {error}");
            }
        })
        .await
        .context("Dev service failed")
}
