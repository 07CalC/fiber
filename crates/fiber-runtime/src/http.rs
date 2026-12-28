use std::{io, path::Path, time::Duration};

use bytes::Bytes;
use fiber_kv::Keyspace;
use fiber_sqlite::Database;
use http::{Request, Response};
use http_body_util::{BodyExt, Full, Limited};
use tokio::sync::oneshot;
use wasmtime::{Engine, component};
use wasmtime_wasi_http::{
    WasiHttpView,
    p2::bindings::{ProxyPre, http::types::Scheme},
};

use crate::{
    ExecutionConfig, RuntimeError, RuntimeErrorStage,
    backend::{
        ComponentRunState, EpochTicker, build_engine, build_store, link_workflow_kv,
        link_workflow_sqlite,
    },
};

/// A validated WASI HTTP component, reusable on the runtime that compiled it.
pub struct HttpComponent(ProxyPre<ComponentRunState>);

/// Per-request WASI configuration and host-selected capabilities.
pub struct HttpExecutionConfig {
    pub wasi: ExecutionConfig,
    pub database: Option<Database>,
    pub kv: Option<Keyspace>,
}

impl From<ExecutionConfig> for HttpExecutionConfig {
    fn from(wasi: ExecutionConfig) -> Self {
        Self {
            wasi,
            database: None,
            kv: None,
        }
    }
}

/// An asynchronous host for standard WASI Preview 2 HTTP workflows.
pub struct HttpRuntime {
    engine: Engine,
    linker: component::Linker<ComponentRunState>,
    _epoch_ticker: EpochTicker,
}

impl HttpRuntime {
    pub fn new() -> Result<Self, RuntimeError> {
        let initialize = |error| RuntimeError::from_backend(RuntimeErrorStage::Initialize, error);
        let engine = build_engine().map_err(initialize)?;
        let mut linker = component::Linker::new(&engine);
        wasmtime_wasi::p2::add_to_linker_async(&mut linker).map_err(initialize)?;
        wasmtime_wasi_http::p2::add_only_http_to_linker_async(&mut linker).map_err(initialize)?;
        link_workflow_sqlite(&mut linker).map_err(initialize)?;
        link_workflow_kv(&mut linker).map_err(initialize)?;
        let epoch_ticker = EpochTicker::start(engine.clone())
            .map_err(|error| RuntimeError::new(RuntimeErrorStage::Initialize, error))?;
        Ok(Self {
            engine,
            linker,
            _epoch_ticker: epoch_ticker,
        })
    }

    /// Compile and validate a component's WASI HTTP imports and handler export.
    pub fn compile(&self, path: impl AsRef<Path>) -> Result<HttpComponent, RuntimeError> {
        let compile = |error| RuntimeError::from_backend(RuntimeErrorStage::Compile, error);
        let component = component::Component::from_file(&self.engine, path).map_err(compile)?;
        let instance = self.linker.instantiate_pre(&component).map_err(compile)?;
        ProxyPre::new(instance).map(HttpComponent).map_err(compile)
    }

    /// Run a handler in a fresh store and collect a bounded HTTP response.
    ///
    /// This prototype buffers request and response bodies. The configured timeout
    /// applies to the whole invocation, including time spent waiting in host calls.
    pub async fn execute(
        &self,
        component: &HttpComponent,
        config: impl Into<HttpExecutionConfig>,
        request: Request<Bytes>,
        max_response_bytes: usize,
    ) -> Result<Response<Bytes>, RuntimeError> {
        let config = config.into();
        let timeout = config.wasi.limits.timeout.map(Duration::from_millis);
        let run = self.run(component, config, request, max_response_bytes);
        if let Some(timeout) = timeout {
            tokio::time::timeout(timeout, run)
                .await
                .map_err(|error| RuntimeError::new(RuntimeErrorStage::Execute, error))?
        } else {
            run.await
        }
    }

    async fn run(
        &self,
        component: &HttpComponent,
        config: HttpExecutionConfig,
        request: Request<Bytes>,
        max_response_bytes: usize,
    ) -> Result<Response<Bytes>, RuntimeError> {
        if !Engine::same(&self.engine, component.0.engine()) {
            return Err(RuntimeError::new(
                RuntimeErrorStage::Instantiate,
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "component belongs to a different runtime",
                ),
            ));
        }

        let configure = |error| RuntimeError::from_backend(RuntimeErrorStage::Configure, error);
        let engine = self.engine.clone();
        let mut store = tokio::task::spawn_blocking(move || build_store(&engine, config.wasi))
            .await
            .map_err(|error| RuntimeError::new(RuntimeErrorStage::Configure, error))?
            .map_err(configure)?;
        store.data_mut().database = config.database;
        store.data_mut().kv = config.kv;
        // Yield so Tokio can run other handlers and cancel this one on timeout.
        store.set_epoch_deadline(1);
        store.epoch_deadline_async_yield_and_update(1);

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
