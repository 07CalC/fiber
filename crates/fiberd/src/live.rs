use std::{
    fs::OpenOptions, future::Future, net::SocketAddr, path::Path, sync::Arc, time::Duration,
};

use anyhow::{Context, Result};
use fiber_log::Logger;
use serde_json::json;
use tokio::{net::TcpListener, sync::watch, task::spawn_blocking};

use crate::{
    Registry, Service,
    deployment::{self, Release},
    server::Background,
};

const POLL_INTERVAL: Duration = Duration::from_millis(250);

/// Serve the current registry and automatically adopt published releases.
///
/// The listener stays open across activations. Each request holds the runtime
/// snapshot selected at its start, and background workers drain before handoff.
/// # Errors
/// Returns an error if the serving registry cannot load, another daemon owns
/// this registry, or the listener fails.
pub async fn serve_deployments(
    master: &Path,
    address: SocketAddr,
    shutdown: impl Future<Output = ()>,
) -> Result<()> {
    let master = master
        .canonicalize()
        .context("Could not locate master registry")?;
    let lock = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(false)
        .open(master.with_extension("daemon.lock"))?;
    lock.try_lock()
        .context("Another fiberd is serving this registry")?;
    let status = read_status(&master).await?;
    let snapshot = status
        .serving
        .as_ref()
        .map_or(master.as_path(), |release| release.registry_path.as_path());
    let mut file_logger = None;
    let service = Arc::new(prepare(&master, snapshot, &mut file_logger).await?);
    let listener = TcpListener::bind(address)
        .await
        .with_context(|| format!("Could not listen on {address}"))?;
    service
        .logger()
        .service(
            "listening",
            json!({"address": listener.local_addr()?.to_string()}),
        )
        .await;

    let background = service.start_background();
    let (active, http_state) = watch::channel(service);
    let mut live = Live {
        active,
        background,
        serving: status.serving.map(|release| release.id),
        file_logger,
    };
    let transport_logger = Logger::disabled();
    let serve = fiber_http::serve_with_logger(
        listener,
        move |request| {
            let service = http_state.borrow().clone();
            async move { service.handle(request).await }
        },
        shutdown,
        &transport_logger,
    );
    let result = tokio::select! {
        result = serve => result,
        () = live.follow(&master) => unreachable!("deployment watcher exited"),
    };
    let current = live.active.borrow().clone();
    live.background.stop(current.logger()).await;
    current
        .logger()
        .service(
            "service_stopped",
            json!({"error": result.as_ref().err().map(ToString::to_string)}),
        )
        .await;
    if let Some(logger) = live.file_logger {
        logger.flush().await?;
    }
    result.context("HTTP service failed")
}

struct Live {
    active: watch::Sender<Arc<Service>>,
    background: Background,
    serving: Option<String>,
    file_logger: Option<Logger>,
}

impl Live {
    async fn follow(&mut self, master: &Path) {
        loop {
            tokio::time::sleep(POLL_INTERVAL).await;
            if let Err(error) = self.poll(master).await {
                let current = self.active.borrow().clone();
                current
                    .logger()
                    .service(
                        "deployment_watch_failed",
                        json!({"error": format!("{error:#}")}),
                    )
                    .await;
            }
        }
    }

    async fn poll(&mut self, master: &Path) -> Result<()> {
        let status = read_status(master).await?;
        if !status.pending() {
            return Ok(());
        }
        let desired = status.desired.context("Missing desired release")?;
        if self.serving.as_deref() != Some(&desired.id)
            && let Err(error) = self.activate(master, &desired).await
        {
            return record(master, desired.id, Some(format!("{error:#}"))).await;
        }
        record(master, desired.id, None).await
    }

    async fn activate(&mut self, master: &Path, release: &Release) -> Result<()> {
        let candidate =
            Arc::new(prepare(master, &release.registry_path, &mut self.file_logger).await?);
        let previous = self.active.borrow().clone();
        self.background.stop_admitting();
        previous
            .logger()
            .service("deployment_draining", json!({"release": release.id}))
            .await;
        self.background.drain(previous.logger()).await;
        self.active.send_replace(candidate.clone());
        self.background = candidate.start_background();
        self.serving = Some(release.id.clone());
        Ok(())
    }
}

async fn prepare(
    master: &Path,
    snapshot: &Path,
    file_logger: &mut Option<Logger>,
) -> Result<Service> {
    let registry = Registry::load(snapshot).await?;
    let logger = if registry.logs_disabled() {
        Logger::disabled()
    } else {
        if file_logger.is_none() {
            let directory = master.with_file_name("logs");
            *file_logger =
                Some(Logger::files(&directory).with_context(|| {
                    format!("Could not open logs in '{}'", directory.display())
                })?);
        }
        file_logger
            .as_ref()
            .cloned()
            .context("File logger was not initialized")?
    };
    Service::load_registry(master, registry, logger).await
}

async fn read_status(master: &Path) -> Result<deployment::DeploymentStatus> {
    let master = master.to_owned();
    spawn_blocking(move || deployment::status(&master)).await?
}

async fn record(master: &Path, release: String, error: Option<String>) -> Result<()> {
    let master = master.to_owned();
    spawn_blocking(move || deployment::record_activation(&master, &release, error.as_deref()))
        .await?
}
