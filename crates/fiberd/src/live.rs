use std::{
    collections::HashMap,
    fs::{File, OpenOptions},
    future::Future,
    io,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, MutexGuard},
    time::Duration,
};

use anyhow::{Context, Result, anyhow, bail};
use fiber_log::Logger;
use serde_json::json;
use tokio::{
    net::TcpListener,
    sync::watch,
    task::{JoinError, JoinHandle, JoinSet, spawn_blocking},
};

use crate::{
    Registry, Service,
    deployment::{self, Release},
    server::{Background, BackgroundCapacity},
};

const POLL_INTERVAL: Duration = Duration::from_millis(250);
const RETRY_INTERVAL: Duration = Duration::from_millis(100);

/// A host-side handle to an embedded Fiber runtime.
///
/// The control plane keeps this handle to wake the runtime after publishing a
/// release and to observe activation writes. The runtime owns the workflow
/// listener and its background workers.
pub struct RuntimeHandle {
    master: PathBuf,
    requests: watch::Sender<Option<String>>,
    updates: Arc<ActivationUpdates>,
    prepared: Arc<PreparedCache>,
}

impl RuntimeHandle {
    /// Ask the runtime to reconcile the persisted desired release.
    ///
    /// The release ID is a wake-up hint. The activation task re-reads the
    /// durable desired release before preparing or swapping a snapshot.
    /// # Errors
    /// Returns an error if the embedded runtime has stopped.
    pub fn request_activation(&self, release_id: &str) -> Result<()> {
        if self.requests.is_closed() {
            bail!("The embedded runtime has stopped");
        }
        self.requests.send_replace(Some(release_id.to_owned()));
        Ok(())
    }

    /// Subscribe to activation outcome writes.
    ///
    /// Each change means the runtime wrote an activation result, successful or
    /// failed, to durable status. Re-read the deployment status after a change
    /// to observe the result.
    pub fn subscribe(&self) -> watch::Receiver<u64> {
        self.updates.subscribe()
    }

    /// Compile and load a staged release before managed SQL runs.
    ///
    /// The prepared service is held as a single-use candidate keyed by release
    /// identity and reused by the activation loop.
    /// # Errors
    /// Returns an error if the release snapshot or one of its workflows cannot
    /// be prepared.
    pub async fn prepare_release(&self, release: &Release) -> Result<()> {
        let registry = Registry::load(&release.registry_path).await?;
        let logs_disabled = registry.logs_disabled() || registry.deployments().next().is_none();
        let service = Service::load_registry(&self.master, registry, Logger::disabled()).await?;
        self.prepared.store(PreparedCandidate {
            release: release.clone(),
            service,
            logs_disabled,
        });
        Ok(())
    }

    /// Drop a prepared candidate for a release after preparation, migration,
    /// or publication failed.
    pub fn discard_prepared(&self, release_id: &str) {
        self.prepared.discard(release_id);
    }
}

struct PreparedCache {
    candidate: Mutex<Option<PreparedCandidate>>,
}

impl PreparedCache {
    fn new() -> Self {
        Self {
            candidate: Mutex::new(None),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Option<PreparedCandidate>> {
        self.candidate
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn store(&self, candidate: PreparedCandidate) {
        let previous = self.lock().replace(candidate);
        drop(previous);
    }

    fn take_matching(&self, release: &Release) -> Option<PreparedCandidate> {
        let mut candidate = self.lock();
        if candidate
            .as_ref()
            .is_some_and(|candidate| candidate.matches(release))
        {
            candidate.take()
        } else {
            None
        }
    }

    fn discard(&self, release_id: &str) {
        let previous = {
            let mut candidate = self.lock();
            if candidate
                .as_ref()
                .is_some_and(|candidate| candidate.release.id == release_id)
            {
                candidate.take()
            } else {
                None
            }
        };
        drop(previous);
    }
}

struct PreparedCandidate {
    release: Release,
    service: Service,
    logs_disabled: bool,
}

impl PreparedCandidate {
    fn matches(&self, release: &Release) -> bool {
        self.release.id == release.id
            && self.release.namespace_id == release.namespace_id
            && self.release.registry_path == release.registry_path
    }
}

struct ActivationUpdates {
    state: Mutex<ActivationUpdateState>,
}

struct ActivationUpdateState {
    sender: Option<watch::Sender<u64>>,
    seed: watch::Receiver<u64>,
}

impl ActivationUpdates {
    fn new() -> (Arc<Self>, ActivationPublisher) {
        let (sender, seed) = watch::channel(0_u64);
        let updates = Arc::new(Self {
            state: Mutex::new(ActivationUpdateState {
                sender: Some(sender),
                seed,
            }),
        });
        let publisher = ActivationPublisher {
            updates: Arc::clone(&updates),
        };
        (updates, publisher)
    }

    fn lock(&self) -> MutexGuard<'_, ActivationUpdateState> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn subscribe(&self) -> watch::Receiver<u64> {
        let state = self.lock();
        match &state.sender {
            Some(sender) => sender.subscribe(),
            None => state.seed.clone(),
        }
    }

    fn close(&self) {
        let sender = {
            let mut state = self.lock();
            let _ = state.seed.borrow_and_update();
            state.sender.take()
        };
        drop(sender);
    }
}

struct ActivationPublisher {
    updates: Arc<ActivationUpdates>,
}

impl ActivationPublisher {
    fn advance(&self) {
        let state = self.updates.lock();
        if let Some(sender) = &state.sender {
            sender.send_modify(|generation| *generation = generation.wrapping_add(1));
        }
    }
}

impl Drop for ActivationPublisher {
    fn drop(&mut self) {
        self.updates.close();
    }
}

/// Serve the current registry and automatically adopt published releases.
///
/// The listener stays open across activations. Each request holds the runtime
/// snapshot selected at its start, and the changed namespace's background
/// workers drain before handoff.
/// # Errors
/// Returns an error if the serving registry cannot load, another daemon owns
/// this registry, or the listener fails.
pub async fn serve_deployments(
    master: &Path,
    address: SocketAddr,
    shutdown: impl Future<Output = ()>,
) -> Result<()> {
    let initial = load_initial(master).await?;
    let listener = TcpListener::bind(address)
        .await
        .with_context(|| format!("Could not listen on {address}"))?;
    let local_address = listener.local_addr()?;
    let (mut live, http_state) = initial
        .into_live(local_address, Arc::new(PreparedCache::new()))
        .await?;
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
        () = live.follow() => unreachable!("deployment watcher exited"),
    };
    let error = result.as_ref().err().map(ToString::to_string);
    live.shutdown(error).await?;
    result.context("HTTP service failed")
}

/// Start a Fiber runtime on a caller-owned listener.
///
/// The caller initializes and migrates the master registry before calling.
/// Startup loads the current or fallback snapshot, activates a pending release,
/// and returns once the listener and background workers are ready. The returned
/// task owns the listener and activation loop until `shutdown` resolves or an
/// error stops the runtime.
/// # Errors
/// Returns an error if the registry cannot load, another daemon owns it, or the
/// initial serving state cannot be prepared.
pub async fn start_embedded(
    master: &Path,
    listener: TcpListener,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> Result<(Arc<RuntimeHandle>, JoinHandle<Result<()>>)> {
    let initial = load_initial(master).await?;
    let address = listener
        .local_addr()
        .context("Could not inspect workflow listener")?;
    let prepared = Arc::new(PreparedCache::new());
    let (live, http_state) = initial.into_live(address, Arc::clone(&prepared)).await?;
    let master = live.master.clone();
    let (requests, request_stream) = watch::channel(None);
    let (updates, publisher) = ActivationUpdates::new();
    let handle = Arc::new(RuntimeHandle {
        master: master.clone(),
        requests,
        updates: Arc::clone(&updates),
        prepared,
    });
    let task = tokio::spawn(async move {
        run_embedded(
            master,
            live,
            listener,
            http_state,
            shutdown,
            request_stream,
            publisher,
        )
        .await
    });
    Ok((handle, task))
}

async fn run_embedded(
    master: PathBuf,
    mut live: Live,
    listener: TcpListener,
    http_state: watch::Receiver<Arc<Service>>,
    shutdown: impl Future<Output = ()> + Send + 'static,
    requests: watch::Receiver<Option<String>>,
    publisher: ActivationPublisher,
) -> Result<()> {
    let transport_logger = Logger::disabled();
    let mut server = ServerTask::new(tokio::spawn(async move {
        fiber_http::serve_with_logger(
            listener,
            move |request| {
                let service = http_state.borrow().clone();
                async move { service.handle(request).await }
            },
            shutdown,
            &transport_logger,
        )
        .await
    }));
    let end = {
        let control = control(&master, &mut live, requests, &publisher);
        tokio::pin!(control);
        tokio::select! {
            joined = server.join() => End::Server(joined),
            result = &mut control => End::Control(result),
        }
    };
    let result = match end {
        End::Server(Ok(Ok(()))) => Ok(()),
        End::Server(Ok(Err(error))) => {
            Err(anyhow::Error::new(error).context("HTTP service failed"))
        }
        End::Server(Err(error)) => Err(server_join_error(error)),
        End::Control(result) => {
            let stopped = server.stop().await;
            let control_error = match result {
                Ok(()) => Err(anyhow!("Activation task stopped unexpectedly")),
                Err(error) => Err(error),
            };
            match (control_error, stopped) {
                (Err(error), _) => Err(error),
                (Ok(()), result) => result,
            }
        }
    };
    let error = result.as_ref().err().map(|error| format!("{error:#}"));
    live.shutdown(error).await?;
    result
}

enum End {
    Server(std::result::Result<io::Result<()>, JoinError>),
    Control(Result<()>),
}

struct ServerTask {
    handle: JoinHandle<io::Result<()>>,
}

impl ServerTask {
    fn new(handle: JoinHandle<io::Result<()>>) -> Self {
        Self { handle }
    }

    async fn join(&mut self) -> std::result::Result<io::Result<()>, JoinError> {
        (&mut self.handle).await
    }

    async fn stop(&mut self) -> Result<()> {
        self.handle.abort();
        match (&mut self.handle).await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(error)) => Err(anyhow::Error::new(error).context("HTTP service failed")),
            Err(error) if error.is_cancelled() => Ok(()),
            Err(error) => Err(server_join_error(error)),
        }
    }
}

impl Drop for ServerTask {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

fn server_join_error(error: JoinError) -> anyhow::Error {
    if error.is_cancelled() {
        anyhow!("HTTP service task was canceled")
    } else {
        anyhow::Error::new(error).context("HTTP service task failed")
    }
}

async fn control(
    master: &Path,
    live: &mut Live,
    mut requests: watch::Receiver<Option<String>>,
    publisher: &ActivationPublisher,
) -> Result<()> {
    loop {
        let release_id = next_request(&mut requests).await?;
        reconcile(master, live, &release_id, publisher).await?;
    }
}

async fn next_request(requests: &mut watch::Receiver<Option<String>>) -> Result<String> {
    loop {
        requests
            .changed()
            .await
            .context("Runtime activation channel closed")?;
        let requested = requests.borrow_and_update().clone();
        if let Some(release_id) = requested {
            return Ok(release_id);
        }
    }
}

async fn reconcile(
    master: &Path,
    live: &mut Live,
    requested: &str,
    publisher: &ActivationPublisher,
) -> Result<()> {
    loop {
        let status = match read_status(master).await {
            Ok(status) => status,
            Err(error) => {
                log_current(live, "activation_status_read_failed", &error).await;
                tokio::time::sleep(RETRY_INTERVAL).await;
                continue;
            }
        };
        if !status.pending() {
            return Ok(());
        }
        let desired = status.desired.context("Missing desired release")?;
        if desired.id != requested {
            return Ok(());
        }
        if live.serving.as_deref() == Some(&desired.id) {
            persist_activation(master, &desired.id, None, live, publisher).await;
            return Ok(());
        }
        match live.activate(master, &desired).await {
            Ok(()) => {
                persist_activation(master, &desired.id, None, live, publisher).await;
            }
            Err(error) => {
                let error = format!("{error:#}");
                persist_activation(master, &desired.id, Some(&error), live, publisher).await;
            }
        }
        return Ok(());
    }
}

async fn persist_activation(
    master: &Path,
    release: &str,
    error: Option<&str>,
    live: &Live,
    publisher: &ActivationPublisher,
) {
    let mut logged = false;
    loop {
        match record(master, release.to_owned(), error.map(str::to_owned)).await {
            Ok(()) => {
                publisher.advance();
                return;
            }
            Err(record_error) => {
                match read_status(master).await {
                    Ok(status)
                        if status
                            .desired
                            .as_ref()
                            .is_some_and(|desired| desired.id != release) =>
                    {
                        return;
                    }
                    _ => {}
                }
                if !logged {
                    log_current(live, "activation_record_failed", &record_error).await;
                    logged = true;
                }
                tokio::time::sleep(RETRY_INTERVAL).await;
            }
        }
    }
}

async fn log_current(live: &Live, event: &'static str, error: &anyhow::Error) {
    let current = live.active.borrow().clone();
    current
        .logger()
        .service(event, json!({"error": format!("{error:#}")}))
        .await;
}

struct Initial {
    master: PathBuf,
    lock: File,
    service: Arc<Service>,
    serving: Option<String>,
    activated: Option<String>,
    file_logger: Option<Logger>,
}

impl Initial {
    async fn into_live(
        self,
        address: SocketAddr,
        prepared: Arc<PreparedCache>,
    ) -> Result<(Live, watch::Receiver<Arc<Service>>)> {
        let Self {
            master,
            lock,
            service,
            serving,
            activated,
            file_logger,
        } = self;
        if let Some(id) = activated {
            record(&master, id, None).await?;
        }
        service
            .logger()
            .service("listening", json!({"address": address.to_string()}))
            .await;
        let capacity = Arc::new(BackgroundCapacity::new());
        let background = service.start_background_by_namespace(&capacity);
        let (active, http_state) = watch::channel(service);
        let live = Live {
            master,
            address,
            _lock: lock,
            active,
            background,
            capacity,
            serving,
            file_logger,
            prepared,
        };
        Ok((live, http_state))
    }
}

async fn load_initial(master: &Path) -> Result<Initial> {
    let master = master
        .canonicalize()
        .context("Could not locate master registry")?;
    let lock = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(false)
        .open(deployment::daemon_lock_path(&master))?;
    lock.try_lock()
        .context("Another fiberd is serving this registry")?;
    let status = read_status(&master).await?;
    let snapshot = status
        .serving
        .as_ref()
        .map_or(master.as_path(), |release| release.registry_path.as_path());
    let mut file_logger = None;
    let mut activated = None;
    let pending = status.pending();
    let service = if let Some(release) = status.desired.filter(|_| pending) {
        // Startup has no invocations to drain. Select the candidate before
        // creating a logger for the previous snapshot or binding the listener.
        match prepare(&master, &release.registry_path, &mut file_logger).await {
            Ok(service) => {
                activated = Some(release.id);
                service
            }
            Err(error) => {
                record(&master, release.id, Some(format!("{error:#}"))).await?;
                prepare(&master, snapshot, &mut file_logger).await?
            }
        }
    } else {
        prepare(&master, snapshot, &mut file_logger).await?
    };
    let serving = activated
        .clone()
        .or_else(|| status.serving.map(|release| release.id));
    Ok(Initial {
        master,
        lock,
        service: Arc::new(service),
        serving,
        activated,
        file_logger,
    })
}

struct Live {
    master: PathBuf,
    address: SocketAddr,
    _lock: File,
    active: watch::Sender<Arc<Service>>,
    background: HashMap<String, Background>,
    capacity: Arc<BackgroundCapacity>,
    serving: Option<String>,
    file_logger: Option<Logger>,
    prepared: Arc<PreparedCache>,
}

impl Live {
    async fn follow(&mut self) {
        loop {
            tokio::time::sleep(POLL_INTERVAL).await;
            if let Err(error) = self.poll().await {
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

    async fn poll(&mut self) -> Result<()> {
        let master = self.master.clone();
        let status = read_status(&master).await?;
        if !status.pending() {
            return Ok(());
        }
        let desired = status.desired.context("Missing desired release")?;
        if self.serving.as_deref() != Some(&desired.id)
            && let Err(error) = self.activate(&master, &desired).await
        {
            return record(&master, desired.id, Some(format!("{error:#}"))).await;
        }
        record(&master, desired.id, None).await
    }

    async fn activate(&mut self, master: &Path, release: &Release) -> Result<()> {
        let had_logger = self.file_logger.is_some();
        let service = if let Some(mut candidate) = self.prepared.take_matching(release) {
            let logger = runtime_logger(master, candidate.logs_disabled, &mut self.file_logger)?;
            candidate.service.install_logger(logger);
            candidate.service
        } else {
            prepare(master, &release.registry_path, &mut self.file_logger).await?
        };
        let candidate = Arc::new(service);
        if !had_logger && self.file_logger.is_some() {
            candidate
                .logger()
                .service("listening", json!({"address": self.address.to_string()}))
                .await;
        }
        if let Some(background) = self.background.get_mut(&release.namespace_id) {
            let previous = self.active.borrow().clone();
            background.stop_admitting();
            previous
                .logger()
                .service(
                    "deployment_draining",
                    json!({"release": release.id, "namespace": release.namespace_id}),
                )
                .await;
            background.drain(previous.logger()).await;
        }
        self.active.send_replace(candidate.clone());
        let background = candidate.start_background(Some(&release.namespace_id), &self.capacity);
        self.background
            .insert(release.namespace_id.clone(), background);
        self.serving = Some(release.id.clone());
        Ok(())
    }

    async fn shutdown(self, error: Option<String>) -> Result<()> {
        let Self {
            master: _,
            address: _,
            _lock,
            active,
            background,
            capacity: _,
            serving: _,
            file_logger,
            prepared: _,
        } = self;
        let current = active.borrow().clone();
        let mut stopping = JoinSet::new();
        for (_, background) in background {
            let logger = current.logger().clone();
            stopping.spawn(async move { background.stop(&logger).await });
        }
        while stopping.join_next().await.is_some() {}
        current
            .logger()
            .service("service_stopped", json!({"error": error}))
            .await;
        if let Some(logger) = file_logger {
            logger.flush().await?;
        }
        Ok(())
    }
}

async fn prepare(
    master: &Path,
    snapshot: &Path,
    file_logger: &mut Option<Logger>,
) -> Result<Service> {
    let registry = Registry::load(snapshot).await?;
    let logs_disabled = registry.logs_disabled() || registry.deployments().next().is_none();
    let logger = runtime_logger(master, logs_disabled, file_logger)?;
    Service::load_registry(master, registry, logger).await
}

fn runtime_logger(
    master: &Path,
    logs_disabled: bool,
    file_logger: &mut Option<Logger>,
) -> Result<Logger> {
    if logs_disabled {
        return Ok(Logger::disabled());
    }
    if file_logger.is_none() {
        let directory = master.with_file_name("logs");
        *file_logger = Some(
            Logger::files(&directory)
                .with_context(|| format!("Could not open logs in '{}'", directory.display()))?,
        );
    }
    file_logger
        .as_ref()
        .cloned()
        .context("File logger was not initialized")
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
