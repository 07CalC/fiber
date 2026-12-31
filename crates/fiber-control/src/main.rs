//! Serve Fiber's management API and embedded workflow runtime.

use std::{
    env, fs, io,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    path::{Path, PathBuf},
    time::Duration,
};

use anyhow::{Context, Result, bail, ensure};
use fiber_deploy::Publisher;
use fiber_manifest::Permissions;
use tokio::{
    net::TcpListener,
    sync::watch,
    task::{JoinHandle, spawn_blocking},
    time,
};

mod api;
mod auth;
mod deployments;

use auth::Auth;
use deployments::Deployments;

const USAGE: &str = "Usage: fiber-control <data-directory> [--management <address>] [--listen <address>] [--allow <resources>]\n\
                     \n\
                     --management  Management listener, defaults to 127.0.0.1:8080.\n\
                     --listen      Workflow listener, defaults to 127.0.0.1:3000.\n\
                     --allow       Host grants, comma-separated: sqlite, kv, queue, events.";

struct Config {
    data: PathBuf,
    management: SocketAddr,
    workflow: SocketAddr,
    allowed: Permissions,
}

impl Config {
    fn parse(arguments: Vec<String>) -> Result<Self> {
        let mut arguments = arguments.iter().map(String::as_str);
        let data = arguments
            .next()
            .filter(|value| !value.starts_with('-'))
            .context(USAGE)?;
        let mut management = None;
        let mut workflow = None;
        let mut allowed = None;
        while let Some(flag) = arguments.next() {
            let value = arguments
                .next()
                .filter(|value| !value.starts_with('-'))
                .with_context(|| format!("Missing value for {flag}"))?;
            match flag {
                "--management" if management.is_none() => {
                    management = Some(
                        value
                            .parse::<SocketAddr>()
                            .context("Invalid management address")?,
                    );
                }
                "--listen" if workflow.is_none() => {
                    workflow = Some(
                        value
                            .parse::<SocketAddr>()
                            .context("Invalid workflow address")?,
                    );
                }
                "--allow" if allowed.is_none() => {
                    allowed = Some(fiber_deploy::parse_resources(value)?)
                }
                _ => bail!("Unexpected or repeated option '{flag}'"),
            }
        }
        let management = management.unwrap_or(loopback(8080));
        ensure!(
            management.ip().is_loopback(),
            "Bind the management listener to loopback and use an HTTPS reverse proxy for remote access"
        );
        Ok(Self {
            data: data.into(),
            management,
            workflow: workflow.unwrap_or(loopback(3000)),
            allowed: allowed.unwrap_or_default(),
        })
    }
}

fn loopback(port: u16) -> SocketAddr {
    SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port)
}

#[tokio::main]
async fn main() -> Result<()> {
    let arguments: Vec<String> = env::args().skip(1).collect();
    if arguments.is_empty()
        || arguments
            .iter()
            .any(|argument| matches!(argument.as_str(), "-h" | "--help"))
    {
        println!("{USAGE}");
        return Ok(());
    }
    let config = Config::parse(arguments)?;
    let management = TcpListener::bind(config.management)
        .await
        .with_context(|| format!("Could not bind management listener {}", config.management))?;
    let workflow = TcpListener::bind(config.workflow)
        .await
        .with_context(|| format!("Could not bind workflow listener {}", config.workflow))?;
    let management_address = management.local_addr()?;
    let workflow_address = workflow.local_addr()?;

    let (auth, deployments, publisher, bootstrap_key) =
        spawn_blocking(move || open_data(&config.data, config.allowed)).await??;
    let (stopping, shutdown) = watch::channel(false);
    let (runtime, mut workflow_task) =
        fiberd::start_embedded(deployments.master(), workflow, stopped(shutdown.clone())).await?;
    let mut runner = tokio::spawn(deployments.clone().run(publisher, runtime));
    let mut management_task = tokio::spawn(async move {
        axum::serve(management, api::router(auth, deployments))
            .with_graceful_shutdown(stopped(shutdown))
            .await
            .context("Management listener failed")
    });

    println!("Management: http://{management_address}");
    println!("Workflows:  http://{workflow_address}");
    if bootstrap_key.exists() {
        println!("Bootstrap API key file: {}", bootstrap_key.display());
    }
    let outcome = tokio::select! {
        result = shutdown_signal() => result.context("Could not listen for shutdown"),
        result = &mut workflow_task => ended("Workflow runtime", result),
        result = &mut management_task => ended("Management listener", result),
        result = &mut runner => ended("Deployment runner", result),
    };
    stopping.send_replace(true);
    runner.abort(); // Durable operations resume on the next start.
    drain(&mut management_task).await;
    drain(&mut workflow_task).await;
    outcome
}

fn open_data(data: &Path, allowed: Permissions) -> Result<(Auth, Deployments, Publisher, PathBuf)> {
    let mut builder = fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder.create(data)?;
    let data = data.canonicalize()?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = fs::metadata(&data)?.permissions().mode();
        ensure!(
            mode & 0o027 == 0,
            "Use a private data directory (mode 0700 or 0750)"
        );
    }
    let master = data.join("master.sqlite");
    let publisher = Publisher::acquire(&master)?;
    fiber_deploy::initialize(&master)?;
    let database = data.join("control.sqlite");
    let bootstrap_key = data.join("credentials/admin.key");
    let auth = Auth::open(&database, &bootstrap_key)?;
    let deployments = Deployments::open(database, master, data, allowed)?;
    Ok((auth, deployments, publisher, bootstrap_key))
}

async fn stopped(mut shutdown: watch::Receiver<bool>) {
    let _ = shutdown.wait_for(|stopping| *stopping).await;
}

fn ended(
    component: &str,
    result: std::result::Result<Result<()>, tokio::task::JoinError>,
) -> Result<()> {
    result.with_context(|| format!("{component} task failed"))??;
    bail!("{component} stopped unexpectedly")
}

async fn drain(task: &mut JoinHandle<Result<()>>) {
    if !task.is_finished()
        && time::timeout(Duration::from_secs(10), &mut *task)
            .await
            .is_err()
    {
        task.abort();
    }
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
