use std::{
    collections::{HashMap, hash_map::Entry},
    future::Future,
    io,
    path::{Path, PathBuf},
    sync::Arc,
};

use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use fiber_events::{Publisher, Store as EventStore};
use fiber_http::{
    MAX_BODY_BYTES, REQUEST_TIMEOUT, RequestBody, RequestBodyError, RequestDeadline, buffer_request,
};
use fiber_kv::Store;
use fiber_log::{Invocation, Logger, Trigger};
use fiber_queue::Store as QueueStore;
use fiber_runtime::{
    ExecutionConfig, FileSystemConfig, HttpComponent, Mount, MountPermission,
    WorkflowExecutionConfig, WorkflowRuntime,
};
use fiber_sqlite::Database;
use http::{Request, Response, StatusCode};
use serde_json::{Value, json};
use tokio::{
    net::TcpListener,
    sync::{Semaphore, watch},
    task::JoinSet,
};

use crate::{
    Namespace, Registry, Workflow,
    cron::{CronJob, compile_jobs},
    events::{EventSubscriber, compile_subscribers, publishers},
    logging,
    queue::{MAX_QUEUE_CONCURRENCY, QueueConsumer, compile_consumers},
};

const MAX_CRON_RUNS: usize = 16;
const MAX_EVENT_RUNS: usize = 16;
static DISABLED_LOGGER: Logger = Logger::disabled();

/// The deployed workflows and their precompiled trigger handlers.
pub struct Service {
    registry: Registry,
    runtime: Arc<WorkflowRuntime>,
    components: HashMap<PathBuf, HttpComponent>,
    cron_jobs: Vec<Arc<CronJob>>,
    queue_consumers: Vec<Arc<QueueConsumer>>,
    event_subscribers: Vec<Arc<EventSubscriber>>,
    event_publishers: HashMap<String, Publisher>,
    kv: Option<Store>,
    queue: Option<QueueStore>,
    logger: Logger,
}

impl Service {
    /// Load and validate a deployed registry, using console logging.
    ///
    /// # Errors
    ///
    /// Returns an error if the console logger cannot start or if the registry,
    /// a component, a trigger, or a service database cannot be prepared.
    pub async fn load(database_path: impl AsRef<Path>) -> Result<Self> {
        let registry = Registry::load(&database_path).await?;
        let logger = if registry.logs_disabled() {
            Logger::disabled()
        } else {
            Logger::console()?
        };
        Self::load_registry(database_path, registry, logger).await
    }

    /// Load a deployed registry and compile its workflows using the supplied logger.
    ///
    /// The master database is read without applying migrations. Durable service
    /// state, if needed, is opened in `resources.sqlite` beside it.
    ///
    /// # Errors
    ///
    /// Returns an error if the registry, component, trigger configuration,
    /// or service database cannot be prepared.
    pub async fn load_with_logger(database_path: impl AsRef<Path>, logger: Logger) -> Result<Self> {
        let registry = Registry::load(&database_path).await?;
        Self::load_registry(database_path, registry, logger).await
    }

    /// Compile workflows from a registry snapshot already loaded from this database.
    /// The database path locates the durable service state.
    /// # Errors
    /// Returns an error if a workflow or service resource cannot be prepared.
    pub async fn load_registry(
        database_path: impl AsRef<Path>,
        registry: Registry,
        logger: Logger,
    ) -> Result<Self> {
        let database_path = database_path.as_ref().to_owned();
        let logger = if registry.logs_disabled() {
            Logger::disabled()
        } else {
            logger
        };
        tokio::task::spawn_blocking(move || {
            let runtime = WorkflowRuntime::new()?;
            let mut components = HashMap::new();
            for workflow in registry.http_workflows() {
                if let Entry::Vacant(entry) = components.entry(workflow.component_path.clone()) {
                    let component = runtime.compile(entry.key()).with_context(|| {
                        format!(
                            "Unable to prepare HTTP workflow '{}/{}' revision '{}'",
                            workflow.namespace_id, workflow.workflow_id, workflow.revision
                        )
                    })?;
                    entry.insert(component);
                }
            }
            let cron_jobs = compile_jobs(&registry, &runtime)?;
            let kv_enabled = registry.workflows().any(|workflow| workflow.kv_enabled);
            let queue_enabled = !registry.queue_workflows().is_empty()
                || registry.workflows().any(|workflow| workflow.queue_enabled);
            let events_enabled = !registry.event_workflows().is_empty()
                || registry.workflows().any(|workflow| workflow.events_enabled);
            let resources_path = if kv_enabled || queue_enabled || events_enabled {
                let master_path = database_path.canonicalize()?;
                let resources_path = master_path.with_file_name("resources.sqlite");
                ensure!(
                    resources_path != master_path,
                    "The master and service database paths must differ"
                );
                Some(resources_path)
            } else {
                None
            };
            let kv = resources_path
                .as_ref()
                .filter(|_| kv_enabled)
                .map(|path| Store::open(path.clone()))
                .transpose()
                .context("Could not initialize workflow KV")?;
            let queue = resources_path
                .as_ref()
                .filter(|_| queue_enabled)
                .map(|path| QueueStore::open(path.clone()))
                .transpose()
                .context("Could not initialize workflow queues")?;
            let queue_consumers = match &queue {
                Some(store) => compile_consumers(&registry, &runtime, store)?,
                None => Vec::new(),
            };
            let event_store = resources_path
                .filter(|_| events_enabled)
                .map(EventStore::open)
                .transpose()
                .context("Could not initialize workflow events")?;
            let (event_subscribers, event_publishers) = match event_store {
                Some(store) => (
                    compile_subscribers(&registry, &runtime, &store)?,
                    publishers(&registry, &store),
                ),
                None => (Vec::new(), HashMap::new()),
            };
            Ok(Self {
                registry,
                runtime: Arc::new(runtime),
                components,
                cron_jobs,
                queue_consumers,
                event_subscribers,
                event_publishers,
                kv,
                queue,
                logger,
            })
        })
        .await
        .context("Workflow compilation task failed")?
    }

    /// Run HTTP and background triggers on Tokio until `shutdown` resolves.
    ///
    /// Shutdown cancels in-flight invocations and drains pending log records.
    ///
    /// # Errors
    ///
    /// Returns an I/O error for listener failures or an unavailable log writer.
    pub async fn serve(
        self,
        listener: TcpListener,
        shutdown: impl Future<Output = ()>,
    ) -> io::Result<()> {
        self.logger
            .service(
                "listening",
                json!({"address": listener.local_addr()?.to_string()}),
            )
            .await;
        let state = Arc::new(self);
        let background = state.start_background(None, &Arc::new(BackgroundCapacity::new()));
        let result = fiber_http::serve_with_access_filter(
            listener,
            {
                let state = Arc::clone(&state);
                move |request| {
                    let state = state.clone();
                    async move { state.handle(request).await }
                }
            },
            shutdown,
            &state.logger,
            {
                let state = Arc::clone(&state);
                move |path| {
                    state
                        .registry
                        .resolve(path)
                        .is_none_or(|route| !route.workflow.disable_logs)
                }
            },
        )
        .await;
        background.stop(&state.logger).await;
        state
            .logger
            .service(
                "service_stopped",
                json!({"error": result.as_ref().err().map(ToString::to_string)}),
            )
            .await;
        result.and(state.logger.flush().await)
    }

    pub(crate) fn start_background_by_namespace(
        &self,
        capacity: &Arc<BackgroundCapacity>,
    ) -> HashMap<String, Background> {
        let mut groups = HashMap::new();
        for workflow in self.registry.workflows() {
            if let Entry::Vacant(entry) = groups.entry(workflow.namespace_id.clone()) {
                let background = self.start_background(Some(entry.key()), capacity);
                entry.insert(background);
            }
        }
        groups
    }

    pub(crate) fn start_background(
        &self,
        namespace: Option<&str>,
        capacity: &Arc<BackgroundCapacity>,
    ) -> Background {
        let mut background = JoinSet::new();
        let (drain, running) = watch::channel(false);
        let config = |workflow: &Workflow| {
            if namespace.is_some_and(|id| id != workflow.namespace_id) {
                return None;
            }
            let owner = self.registry.namespace(&workflow.namespace_id)?;
            Some(self.execution_config(workflow, owner))
        };
        for job in &self.cron_jobs {
            let Some(config) = config(&job.workflow) else {
                continue;
            };
            let logger = self.logger_for(&job.workflow).clone();
            let job = Arc::clone(job);
            let runtime = Arc::clone(&self.runtime);
            let capacity = Arc::clone(capacity);
            let drain = running.clone();
            background.spawn(async move {
                job.run(&runtime, config, &capacity.cron, &logger, drain)
                    .await;
            });
        }
        let mut queue_dispatchers = JoinSet::new();
        for consumer in &self.queue_consumers {
            let Some(config) = config(&consumer.workflow) else {
                continue;
            };
            let logger = self.logger_for(&consumer.workflow).clone();
            let consumer = Arc::clone(consumer);
            let runtime = Arc::clone(&self.runtime);
            let capacity = Arc::clone(capacity);
            let shutdown = running.clone();
            queue_dispatchers.spawn(async move {
                consumer
                    .run(&runtime, config, &capacity.queue, &logger, shutdown)
                    .await;
            });
        }
        for subscriber in &self.event_subscribers {
            let Some(config) = config(&subscriber.workflow) else {
                continue;
            };
            let logger = self.logger_for(&subscriber.workflow).clone();
            let subscriber = Arc::clone(subscriber);
            let runtime = Arc::clone(&self.runtime);
            let capacity = Arc::clone(capacity);
            let drain = running.clone();
            background.spawn(async move {
                subscriber
                    .run(&runtime, config, &capacity.events, &logger, drain)
                    .await;
            });
        }
        Background {
            background,
            queue_dispatchers,
            drain,
        }
    }

    pub(crate) fn logger(&self) -> &Logger {
        &self.logger
    }

    pub(crate) fn install_logger(&mut self, logger: Logger) {
        self.logger = if self.registry.logs_disabled() {
            Logger::disabled()
        } else {
            logger
        };
    }

    pub(crate) async fn handle(&self, request: Request<RequestBody>) -> Response<Bytes> {
        let Some(route) = self.registry.resolve(request.uri().path()) else {
            Self::log_http_rejection(
                &self.logger,
                request.method().as_str(),
                request.uri().path(),
                StatusCode::NOT_FOUND,
            )
            .await;
            return response(StatusCode::NOT_FOUND, "No workflow for this path\n");
        };
        let logger = self.logger_for(route.workflow);
        let Some(component) = self.components.get(&route.workflow.component_path) else {
            Self::log_http_rejection(
                logger,
                request.method().as_str(),
                request.uri().path(),
                StatusCode::INTERNAL_SERVER_ERROR,
            )
            .await;
            return response(StatusCode::INTERNAL_SERVER_ERROR, "Workflow unavailable\n");
        };
        let method = request.method().to_string();
        let path = request.uri().path().to_owned();
        let deadline = request.extensions().get::<RequestDeadline>().cloned();
        let request = match buffer_request(request).await {
            Ok(request) => request,
            Err(RequestBodyError::TooLarge) => {
                Self::log_http_rejection(logger, &method, &path, StatusCode::PAYLOAD_TOO_LARGE)
                    .await;
                return response(StatusCode::PAYLOAD_TOO_LARGE, "Request body too large\n");
            }
            Err(RequestBodyError::Invalid) => {
                Self::log_http_rejection(logger, &method, &path, StatusCode::BAD_REQUEST).await;
                return response(StatusCode::BAD_REQUEST, "Invalid request body\n");
            }
        };
        let trigger = Trigger::Http {
            method,
            route: path.clone(),
            path,
            body_bytes: request.body().len(),
        };
        let Ok(invocation) = logging::begin(logger, route.workflow, trigger).await else {
            return response(
                StatusCode::SERVICE_UNAVAILABLE,
                "Could not open invocation log\n",
            );
        };
        let mut config = self.execution_config(route.workflow, route.namespace);
        config.wasi.limits.timeout = route
            .workflow
            .timeout_ms
            .filter(|timeout| (*timeout as u128) < REQUEST_TIMEOUT.as_millis());
        config.wasi.stdio.output = Some(invocation.output());
        let run = HttpRun {
            invocation: Some(invocation),
            deadline,
        };
        match self
            .runtime
            .execute(component, config, request, MAX_BODY_BYTES)
            .await
        {
            Ok(response) => {
                run.finish(json!({"kind": "response", "http_status": response.status().as_u16()}));
                response
            }
            Err(error) if error.timed_out() => {
                run.finish(json!({"kind": "timed_out", "http_status": 504}));
                response(StatusCode::GATEWAY_TIMEOUT, "Request timed out\n")
            }
            Err(error) => {
                run.finish(logging::runtime_error(&error, Some(502)));
                response(StatusCode::BAD_GATEWAY, "Guest workflow failed\n")
            }
        }
    }

    fn logger_for(&self, workflow: &Workflow) -> &Logger {
        if workflow.disable_logs {
            &DISABLED_LOGGER
        } else {
            &self.logger
        }
    }

    async fn log_http_rejection(logger: &Logger, method: &str, path: &str, status: StatusCode) {
        logger
            .service(
                "http_rejected",
                json!({
                    "method": method,
                    "path": path,
                    "http_status": status.as_u16(),
                }),
            )
            .await;
    }

    fn execution_config(
        &self,
        workflow: &Workflow,
        namespace: &Namespace,
    ) -> WorkflowExecutionConfig {
        let wasi = ExecutionConfig {
            envs: workflow.environment().to_vec(),
            file_system: FileSystemConfig {
                mounts: vec![Mount {
                    host_path: workflow.working_directory.clone(),
                    guest_path: "/".into(),
                    permission: MountPermission::ReadWrite,
                }],
            },
            ..ExecutionConfig::default().memory_limit(Some(workflow.memory_limit()))
        };
        WorkflowExecutionConfig {
            wasi,
            database: workflow
                .sqlite_enabled
                .then(|| Database::new(workflow.database_path.clone())),
            kv: self
                .kv
                .as_ref()
                .filter(|_| workflow.kv_enabled)
                .map(|store| store.keyspace(&namespace.id, &workflow.workflow_id)),
            queue: self
                .queue
                .as_ref()
                .filter(|_| workflow.queue_enabled)
                .map(|store| store.namespace(&namespace.id)),
            events: self
                .event_publishers
                .get(&namespace.id)
                .filter(|_| workflow.events_enabled)
                .cloned(),
        }
    }
}

pub(crate) struct BackgroundCapacity {
    cron: Semaphore,
    queue: Arc<Semaphore>,
    events: Semaphore,
}

impl BackgroundCapacity {
    pub(crate) fn new() -> Self {
        Self {
            cron: Semaphore::new(MAX_CRON_RUNS),
            queue: Arc::new(Semaphore::new(MAX_QUEUE_CONCURRENCY)),
            events: Semaphore::new(MAX_EVENT_RUNS),
        }
    }
}

pub(crate) struct Background {
    background: JoinSet<()>,
    queue_dispatchers: JoinSet<()>,
    drain: watch::Sender<bool>,
}

impl Background {
    pub(crate) fn stop_admitting(&self) {
        self.drain.send_replace(true);
    }

    pub(crate) async fn drain(&mut self, logger: &Logger) {
        while let Some(result) = self.background.join_next().await {
            if let Err(error) = result {
                logger
                    .service(
                        "background_task_failed",
                        json!({"error": error.to_string()}),
                    )
                    .await;
            }
        }
        join_queue_dispatchers(&mut self.queue_dispatchers, logger).await;
    }

    pub(crate) async fn stop(self, logger: &Logger) {
        let Self {
            mut background,
            mut queue_dispatchers,
            drain,
        } = self;
        // Closing the channel cancels workers before invocation logs drain.
        drop(drain);
        background.shutdown().await;
        join_queue_dispatchers(&mut queue_dispatchers, logger).await;
    }
}

async fn join_queue_dispatchers(dispatchers: &mut JoinSet<()>, logger: &Logger) {
    while let Some(result) = dispatchers.join_next().await {
        if let Err(error) = result {
            logger
                .service(
                    "queue_dispatcher_failed",
                    json!({"error": error.to_string()}),
                )
                .await;
        }
    }
}

struct HttpRun {
    invocation: Option<Invocation>,
    deadline: Option<RequestDeadline>,
}

impl HttpRun {
    fn finish(mut self, outcome: Value) {
        if let Some(invocation) = self.invocation.take() {
            invocation.finish(outcome);
        }
    }
}

impl Drop for HttpRun {
    fn drop(&mut self) {
        if self
            .deadline
            .as_ref()
            .is_some_and(RequestDeadline::timed_out)
            && let Some(invocation) = self.invocation.take()
        {
            invocation.finish(json!({"kind": "timed_out", "http_status": 504}));
        }
    }
}

fn response(status: StatusCode, message: &'static str) -> Response<Bytes> {
    let mut response = Response::new(Bytes::from_static(message.as_bytes()));
    *response.status_mut() = status;
    response
}
