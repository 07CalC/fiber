use std::{
    collections::{HashMap, hash_map::Entry},
    future::Future,
    io,
    path::{Path, PathBuf},
    sync::Arc,
};

use anyhow::{Context, Result};
use bytes::Bytes;
use fiber_http::{MAX_BODY_BYTES, RequestBody, RequestBodyError, buffer_request};
use fiber_runtime::{
    ExecutionConfig, FileSystemConfig, HttpComponent, HttpExecutionConfig, HttpRuntime, Mount,
    MountPermission,
};
use fiber_sqlite::Database;
use http::{Request, Response, StatusCode};
use tokio::net::TcpListener;

use crate::HttpRegistry;

/// The deployed HTTP routes and their precompiled guest handlers.
pub struct HttpService {
    registry: HttpRegistry,
    runtime: HttpRuntime,
    components: HashMap<PathBuf, HttpComponent>,
}

impl HttpService {
    pub async fn load(database_path: impl AsRef<Path>) -> Result<Self> {
        let registry = HttpRegistry::load(database_path).await?;
        tokio::task::spawn_blocking(move || {
            let runtime = HttpRuntime::new()?;
            let mut components = HashMap::new();
            for workflow in registry.workflows() {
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
            Ok(Self {
                registry,
                runtime,
                components,
            })
        })
        .await
        .context("HTTP workflow compilation task failed")?
    }

    pub async fn serve(
        self,
        listener: TcpListener,
        shutdown: impl Future<Output = ()>,
    ) -> io::Result<()> {
        let state = Arc::new(self);
        fiber_http::serve(
            listener,
            move |request| {
                let state = Arc::clone(&state);
                async move { state.handle(request).await }
            },
            shutdown,
        )
        .await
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
        let config = ExecutionConfig {
            envs: route.environment.to_vec(),
            file_system: FileSystemConfig {
                mounts: vec![Mount {
                    host_path: route.workflow.working_directory.clone(),
                    guest_path: "/".into(),
                    permission: MountPermission::ReadWrite,
                }],
            },
            ..ExecutionConfig::default().memory_limit(Some(64 * 1024 * 1024))
        };
        let config = HttpExecutionConfig {
            wasi: config,
            database: route
                .workflow
                .sqlite_enabled
                .then(|| Database::new(route.workflow.database_path.clone())),
        };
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
}

fn response(status: StatusCode, message: &'static str) -> Response<Bytes> {
    let mut response = Response::new(Bytes::from_static(message.as_bytes()));
    *response.status_mut() = status;
    response
}
