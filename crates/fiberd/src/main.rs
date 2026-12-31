//! Serve deployed workflows and write production logs beside the registry.

use std::{env, io, net::SocketAddr, path::PathBuf};

use anyhow::{Context, Result, ensure};
use fiberd::serve_deployments;

const USAGE: &str = "Usage: fiberd <master.sqlite> [listen-address]";

#[tokio::main]
async fn main() -> Result<()> {
    let mut arguments = env::args_os().skip(1);
    let database = arguments.next().context(USAGE)?;
    if matches!(database.to_str(), Some("--help" | "-h")) {
        println!("{USAGE}\n\nDefault listen address: 127.0.0.1:3000");
        return Ok(());
    }
    let database = PathBuf::from(database);
    let address: SocketAddr = arguments
        .next()
        .map(|address| {
            address
                .to_str()
                .context("Listen address must be text")?
                .parse()
                .context("Invalid listen address")
        })
        .transpose()?
        .unwrap_or_else(|| SocketAddr::from(([127, 0, 0, 1], 3000)));
    ensure!(arguments.next().is_none(), "{USAGE}");

    serve_deployments(&database, address, async {
        if let Err(error) = shutdown_signal().await {
            eprintln!("Could not listen for shutdown: {error}");
        }
    })
    .await
}

#[cfg(unix)]
async fn shutdown_signal() -> io::Result<()> {
    use tokio::signal::unix::{SignalKind, signal};

    let mut terminate = signal(SignalKind::terminate())?;
    tokio::select! {
        result = tokio::signal::ctrl_c() => result,
        _ = terminate.recv() => Ok(()),
    }
}

#[cfg(not(unix))]
async fn shutdown_signal() -> io::Result<()> {
    tokio::signal::ctrl_c().await
}
