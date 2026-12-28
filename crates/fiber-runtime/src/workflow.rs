use std::{io, path::Path};

use fiber_events::Publisher;
use fiber_kv::Keyspace;
use fiber_queue::NamespaceQueue;
use fiber_sqlite::Database;
use wasmtime::{Engine, Store, component};

use crate::{
    ExecutionConfig, RuntimeError, RuntimeErrorStage,
    backend::{
        ComponentRunState, EpochTicker, build_engine, build_store, link_workflow_events,
        link_workflow_kv, link_workflow_queue, link_workflow_sqlite,
    },
};

/// Per-run WASI configuration and host-selected capabilities.
#[derive(Clone)]
pub struct WorkflowExecutionConfig {
    pub wasi: ExecutionConfig,
    pub database: Option<Database>,
    pub kv: Option<Keyspace>,
    pub queue: Option<NamespaceQueue>,
    pub events: Option<Publisher>,
}

impl From<ExecutionConfig> for WorkflowExecutionConfig {
    fn from(wasi: ExecutionConfig) -> Self {
        Self {
            wasi,
            database: None,
            kv: None,
            queue: None,
            events: None,
        }
    }
}

/// An asynchronous host for Fiber workflows.
pub struct WorkflowRuntime {
    engine: Engine,
    linker: component::Linker<ComponentRunState>,
    _epoch_ticker: EpochTicker,
}

impl WorkflowRuntime {
    pub fn new() -> Result<Self, RuntimeError> {
        let initialize = |error| RuntimeError::from_backend(RuntimeErrorStage::Initialize, error);
        let engine = build_engine().map_err(initialize)?;
        let mut linker = component::Linker::new(&engine);
        wasmtime_wasi::p2::add_to_linker_async(&mut linker).map_err(initialize)?;
        wasmtime_wasi_http::p2::add_only_http_to_linker_async(&mut linker).map_err(initialize)?;
        link_workflow_sqlite(&mut linker).map_err(initialize)?;
        link_workflow_kv(&mut linker).map_err(initialize)?;
        link_workflow_queue(&mut linker).map_err(initialize)?;
        link_workflow_events(&mut linker).map_err(initialize)?;
        let epoch_ticker = EpochTicker::start(engine.clone())
            .map_err(|error| RuntimeError::new(RuntimeErrorStage::Initialize, error))?;
        Ok(Self {
            engine,
            linker,
            _epoch_ticker: epoch_ticker,
        })
    }

    pub(crate) fn compile_workflow(
        &self,
        path: &Path,
    ) -> Result<component::InstancePre<ComponentRunState>, RuntimeError> {
        let compile = |error| RuntimeError::from_backend(RuntimeErrorStage::Compile, error);
        let component = component::Component::from_file(&self.engine, path).map_err(compile)?;
        self.linker.instantiate_pre(&component).map_err(compile)
    }

    pub(crate) async fn prepare_store(
        &self,
        component_engine: &Engine,
        config: WorkflowExecutionConfig,
    ) -> Result<Store<ComponentRunState>, RuntimeError> {
        if !Engine::same(&self.engine, component_engine) {
            return Err(RuntimeError::new(
                RuntimeErrorStage::Instantiate,
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "component belongs to a different runtime",
                ),
            ));
        }

        let engine = self.engine.clone();
        let mut store = tokio::task::spawn_blocking(move || build_store(&engine, config.wasi))
            .await
            .map_err(|error| RuntimeError::new(RuntimeErrorStage::Configure, error))?
            .map_err(|error| RuntimeError::from_backend(RuntimeErrorStage::Configure, error))?;
        store.data_mut().database = config.database;
        store.data_mut().kv = config.kv;
        store.data_mut().queue = config.queue;
        store.data_mut().events = config.events;
        // Yield so Tokio can run other handlers and cancel this one on timeout.
        store.set_epoch_deadline(1);
        store.epoch_deadline_async_yield_and_update(1);
        Ok(store)
    }
}
