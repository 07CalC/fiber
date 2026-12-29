use std::{env, net::SocketAddr};

use anyhow::{Context, Result, bail};
use fiber_log::Logger;
use fiberd::Service;
use tokio::net::TcpListener;

mod dev;
mod manifest;

const USAGE: &str = "Usage: fiber dev [--listen <address>]\n\
                     \n\
                     Start a local fiberd service for ./fiber.toml.\n\
                     The default listen address is 127.0.0.1:3000.";

#[tokio::main]
async fn main() -> Result<()> {
    let arguments = env::args_os()
        .skip(1)
        .map(|arg| arg.into_string().ok().context("Arguments must be UTF-8"))
        .collect::<Result<Vec<_>>>()?;
    let arguments: Vec<_> = arguments.iter().map(String::as_str).collect();
    let address = match arguments.as_slice() {
        ["dev"] => SocketAddr::from(([127, 0, 0, 1], 3000)),
        ["dev", "--listen", address] => address
            .parse()
            .with_context(|| format!("Invalid listen address '{address}'"))?,
        [] | ["--help" | "-h"] | ["dev", "--help" | "-h"] => {
            println!("{USAGE}");
            return Ok(());
        }
        _ => bail!("{USAGE}"),
    };

    let project = env::current_dir().context("Could not determine the project directory")?;
    let listener = TcpListener::bind(address)
        .await
        .with_context(|| format!("Could not listen on {address}"))?;
    let deployment = tokio::task::spawn_blocking(move || dev::prepare(&project))
        .await
        .context("Dev project setup task failed")??;
    let service = Service::load_with_logger(&deployment.database, Logger::dev_console()?).await?;

    let address = listener.local_addr()?;
    println!("fiber dev listening on http://{address}");
    if let Some(route) = &deployment.route {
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
