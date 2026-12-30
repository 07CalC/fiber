//! Serve deployed workflows from a master registry.

//! Serve deployed workflows and write production logs beside the registry.

use std::{
    env, io,
    net::SocketAddr,
    path::{Path, PathBuf},
    process::ExitCode,
};

use anyhow::{Context, Result, ensure};
use fiber_log::Logger;
use fiberd::{Registry, Service};
use serde_json::json;
use tokio::net::TcpListener;

const USAGE: &str = "Usage: fiberd <master.sqlite> [listen-address]";

#[tokio::main]
async fn main() -> Result<ExitCode> {
    let mut arguments = env::args_os().skip(1);
    let database = arguments.next().context(USAGE)?;
    if matches!(database.to_str(), Some("--help" | "-h")) {
        println!("{USAGE}\n\nDefault listen address: 127.0.0.1:3000");
        return Ok(ExitCode::SUCCESS);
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

    let registry = Registry::load(&database).await;
    let logger = if registry.as_ref().is_ok_and(Registry::logs_disabled) {
        Logger::disabled()
    } else {
        let directory = database
            .parent()
            .filter(|path| !path.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."))
            .join("logs");
        Logger::files(&directory)
            .with_context(|| format!("Could not open logs in '{}'", directory.display()))?
    };
    let result = match registry {
        Ok(registry) => run(&database, registry, address, &logger).await,
        Err(error) => Err(error),
    };
    let exit = match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            logger
                .service("daemon_failed", json!({"error": format!("{error:#}")}))
                .await;
            ExitCode::FAILURE
        }
    };
    logger.flush().await?;
    Ok(exit)
}

async fn run(
    database: &Path,
    registry: Registry,
    address: SocketAddr,
    logger: &Logger,
) -> Result<()> {
    let listener = TcpListener::bind(address)
        .await
        .with_context(|| format!("Could not listen on {address}"))?;
    let service = Service::load_registry(database, registry, logger.clone()).await?;
    service
        .serve(listener, async {
            if let Err(error) = shutdown_signal().await {
                logger
                    .service(
                        "shutdown_signal_failed",
                        json!({"error": error.to_string()}),
                    )
                    .await;
            }
        })
        .await?;
    Ok(())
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
