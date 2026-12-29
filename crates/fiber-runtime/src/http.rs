use std::{path::Path, time::Duration};

use bytes::Bytes;
use http::{Request, Response};
use http_body_util::{BodyExt, Full, Limited};
use tokio::sync::oneshot;
use wasmtime_wasi_http::{
    WasiHttpView,
    p2::bindings::{ProxyPre, http::types::Scheme},
};

use crate::{
    RuntimeError, RuntimeErrorStage, WorkflowExecutionConfig, WorkflowRuntime,
    backend::ComponentRunState,
};

/// A validated WASI HTTP component, reusable on the runtime that compiled it.
pub struct HttpComponent(ProxyPre<ComponentRunState>);

impl WorkflowRuntime {
    /// Compile and validate a component's WASI HTTP imports and handler export.
    ///
    /// # Errors
    ///
    /// Returns a compile error for an unreadable or invalid component,
    /// unsupported imports, or an incompatible HTTP handler.
    pub fn compile(&self, path: impl AsRef<Path>) -> Result<HttpComponent, RuntimeError> {
        ProxyPre::new(self.compile_workflow(path.as_ref())?)
            .map(HttpComponent)
            .map_err(|error| RuntimeError::from_backend(RuntimeErrorStage::Compile, error))
    }

    /// Run a handler in a fresh store and collect a bounded HTTP response.
    ///
    /// This prototype buffers request and response bodies. The configured timeout
    /// applies to the whole invocation, including time spent waiting in host calls.
    /// Include an authority in the request URI or a `Host` header. Use a
    /// component compiled by this runtime.
    ///
    /// # Errors
    ///
    /// Returns a runtime error for setup failures, guest traps, timeouts, or a
    /// response that is missing, invalid, or larger than `max_response_bytes`.
    /// A response with a 4xx or 5xx status is still returned as `Ok`.
    pub async fn execute(
        &self,
        component: &HttpComponent,
        config: impl Into<WorkflowExecutionConfig>,
        request: Request<Bytes>,
        max_response_bytes: usize,
    ) -> Result<Response<Bytes>, RuntimeError> {
        let config = config.into();
        let timeout = config.wasi.limits.timeout.map(Duration::from_millis);
        let run = self.run_http(component, config, request, max_response_bytes);
        if let Some(timeout) = timeout {
            tokio::time::timeout(timeout, run)
                .await
                .map_err(|error| RuntimeError::new(RuntimeErrorStage::Execute, error))?
        } else {
            run.await
        }
    }

    async fn run_http(
        &self,
        component: &HttpComponent,
        config: WorkflowExecutionConfig,
        request: Request<Bytes>,
        max_response_bytes: usize,
    ) -> Result<Response<Bytes>, RuntimeError> {
        let configure = |error| RuntimeError::from_backend(RuntimeErrorStage::Configure, error);
        let mut store = self.prepare_store(component.0.engine(), config).await?;

        let proxy = component
            .0
            .instantiate_async(&mut store)
            .await
            .map_err(|error| RuntimeError::from_backend(RuntimeErrorStage::Instantiate, error))?;
        let (send, receive) = oneshot::channel();
        let mut http = store.data_mut().http();
        let request = http
            .new_incoming_request(Scheme::Http, request.map(Full::new))
            .map_err(configure)?;
        let response_out = http.new_response_outparam(send).map_err(configure)?;

        let call = async move {
            proxy
                .wasi_http_incoming_handler()
                .call_handle(&mut store, request, response_out)
                .await
                .map_err(|error| RuntimeError::from_backend(RuntimeErrorStage::Execute, error))
        };
        let response = async {
            let response = receive
                .await
                .map_err(|error| RuntimeError::new(RuntimeErrorStage::Execute, error))?
                .map_err(|error| RuntimeError::new(RuntimeErrorStage::Execute, error))?;
            let (parts, body) = response.into_parts();
            let body = Limited::new(body, max_response_bytes)
                .collect()
                .await
                .map_err(|error| RuntimeError::new(RuntimeErrorStage::Execute, error))?;
            Ok(Response::from_parts(parts, body.to_bytes()))
        };

        // Drain the bounded response while the guest runs; WASI body writes can
        // wait for the reader instead of buffering the whole response in the store.
        let ((), response) = tokio::try_join!(call, response)?;
        Ok(response)
    }
}
