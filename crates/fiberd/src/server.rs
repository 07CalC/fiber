use std::{
    collections::{HashMap, hash_map::Entry},
    future::Future,
    io,
    path::{Path, PathBuf},
    sync::Arc,
};

use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use fiber_http::{MAX_BODY_BYTES, RequestBody, RequestBodyError, buffer_request};
use fiber_kv::Store;
use fiber_runtime::{
    ExecutionConfig, FileSystemConfig, HttpComponent, Mount, MountPermission,
    WorkflowExecutionConfig, WorkflowRuntime,
};
use fiber_sqlite::Database;
use http::{Request, Response, StatusCode};
use tokio::{net::TcpListener, sync::Semaphore, task::JoinSet};

use crate::{
    Namespace, Registry, Workflow,
    cron::{CronJob, compile_jobs},
};

const MAX_CRON_RUNS: usize = 16;

/// The deployed workflows and their precompiled trigger handlers.
pub struct Service {
    registry: Registry,
    runtime: WorkflowRuntime,
    components: HashMap<PathBuf, HttpComponent>,
    cron_jobs: Vec<Arc<CronJob>>,
    cron_capacity: Semaphore,
    kv: Option<Store>,
}

impl Service {
    pub async fn load(database_path: impl AsRef<Path>) -> Result<Self> {
        let database_path = database_path.as_ref().to_owned();
        let registry = Registry::load(&database_path).await?;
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
            let kv_enabled = registry
                .http_workflows()
                .any(|workflow| workflow.kv_enabled)
                || cron_jobs.iter().any(|job| job.workflow.kv_enabled);
            let kv = if kv_enabled {
                let master_path = database_path.canonicalize()?;
                let resources_path = master_path.with_file_name("resources.sqlite");
                ensure!(
                    resources_path != master_path,
                    "The master and service database paths must differ"
                );
                Some(Store::open(resources_path).context("Could not initialize workflow KV")?)
            } else {
                None
            };
            Ok(Self {
                registry,
                runtime,
                components,
                cron_jobs,
                cron_capacity: Semaphore::new(MAX_CRON_RUNS),
                kv,
            })
        })
        .await
        .context("Workflow compilation task failed")?
    }

    pub async fn serve(
        self,
        listener: TcpListener,
        shutdown: impl Future<Output = ()>,
    ) -> io::Result<()> {
        let state = Arc::new(self);
        let mut schedules = JoinSet::new();
        for job in &state.cron_jobs {
            let job = Arc::clone(job);
            let state = Arc::clone(&state);
            schedules.spawn(async move {
                // The namespace was checked when loading this registry snapshot.
                if let Some(namespace) = state.registry.namespace(&job.workflow.namespace_id) {
                    let config = state.execution_config(&job.workflow, namespace);
                    job.run(&state.runtime, config, &state.cron_capacity).await;
                }
            });
        }
        let result = fiber_http::serve(
            listener,
            move |request| {
                let state = Arc::clone(&state);
                async move { state.handle(request).await }
            },
            shutdown,
        )
        .await;
        schedules.shutdown().await;
        result
    }

    async fn handle(&self, request: Request<RequestBody>) -> Response<Bytes> {
        let Some(route) = self.registry.resolve(request.uri().path()) else {
            return response(StatusCode::NOT_FOUND, "No workflow for this path\n");
        };
        let Some(component) = self.components.get(&route.workflow.component_path) else {
            return response(StatusCode::INTERNAL_SERVER_ERROR, "Workflow unavailable\n");
        };
        let request = match buffer_request(request).await {
            Ok(request) => request,
            Err(RequestBodyError::TooLarge) => {
                return response(StatusCode::PAYLOAD_TOO_LARGE, "Request body too large\n");
            }
            Err(RequestBodyError::Invalid) => {
                return response(StatusCode::BAD_REQUEST, "Invalid request body\n");
            }
        };
        let config = self.execution_config(route.workflow, route.namespace);
        match self
            .runtime
            .execute(component, config, request, MAX_BODY_BYTES)
            .await
        {
            Ok(response) => response,
            Err(error) => {
                eprintln!(
                    "HTTP workflow '{}/{}' failed at {:?}",
                    route.namespace.id,
                    route.workflow.workflow_id,
                    error.stage(),
                );
                response(StatusCode::BAD_GATEWAY, "Guest workflow failed\n")
            }
        }
    }

    fn execution_config(
        &self,
        workflow: &Workflow,
        namespace: &Namespace,
    ) -> WorkflowExecutionConfig {
        let wasi = ExecutionConfig {
            envs: namespace.environment().to_vec(),
            file_system: FileSystemConfig {
                mounts: vec![Mount {
                    host_path: workflow.working_directory.clone(),
                    guest_path: "/".into(),
                    permission: MountPermission::ReadWrite,
                }],
            },
            ..ExecutionConfig::default().memory_limit(Some(64 * 1024 * 1024))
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
        }
    }
}

fn response(status: StatusCode, message: &'static str) -> Response<Bytes> {
    let mut response = Response::new(Bytes::from_static(message.as_bytes()));
    *response.status_mut() = status;
    response
}
