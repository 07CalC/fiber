use std::{
    io,
    path::Path,
    time::{Duration, Instant},
};

use crate::{
    backend::{ComponentRunState, EpochTicker, build_engine, build_store},
    config::ExecutionConfig,
    error::{RuntimeError, RuntimeErrorStage},
    result::{ExecutionMetrics, ExecutionResult, ExecutionStatus, status_from_error},
};
use wasmtime::{Engine, component};
use wasmtime_wasi::p2::bindings::sync::Command;

/// A compiled WASI component that can be executed repeatedly by its runtime.
#[derive(Clone, Debug)]
pub struct CompiledComponent(component::Component);

/// Compiles and executes WASI commands with an independent store for each run.
///
/// These methods are synchronous. In an async application, run them on a
/// blocking worker.
pub struct Runtime {
    engine: Engine,
    linker: component::Linker<ComponentRunState>,
    _epoch_ticker: EpochTicker,
}

impl Runtime {
    /// Set up a command engine, linker, and epoch worker.
    ///
    /// # Errors
    ///
    /// Returns an initialization error if any of those components cannot be
    /// initialized.
    pub fn new() -> Result<Self, RuntimeError> {
        let engine = build_engine()
            .map_err(|error| RuntimeError::from_backend(RuntimeErrorStage::Initialize, error))?;
        let mut linker = component::Linker::<ComponentRunState>::new(&engine);
        wasmtime_wasi::p2::add_to_linker_sync(&mut linker)
            .map_err(|error| RuntimeError::from_backend(RuntimeErrorStage::Initialize, error))?;
        let epoch_ticker = EpochTicker::start(engine.clone())
            .map_err(|error| RuntimeError::new(RuntimeErrorStage::Initialize, error))?;
        Ok(Self {
            engine,
            linker,
            _epoch_ticker: epoch_ticker,
        })
    }

    /// Load and compile a WebAssembly component from a file.
    ///
    /// # Errors
    ///
    /// Returns a compile error if the file cannot be read or is not a valid
    /// component. The command export and imports are checked on instantiation.
    pub fn compile(&self, path: impl AsRef<Path>) -> Result<CompiledComponent, RuntimeError> {
        component::Component::from_file(&self.engine, path)
            .map(CompiledComponent)
            .map_err(|error| RuntimeError::from_backend(RuntimeErrorStage::Compile, error))
    }

    /// Compile a WebAssembly component from binary or text-format bytes.
    ///
    /// # Errors
    ///
    /// Returns a compile error if the bytes do not describe a valid component.
    pub fn compile_bytes(
        &self,
        bytes: impl AsRef<[u8]>,
    ) -> Result<CompiledComponent, RuntimeError> {
        component::Component::new(&self.engine, bytes)
            .map(CompiledComponent)
            .map_err(|error| RuntimeError::from_backend(RuntimeErrorStage::Compile, error))
    }

    /// Run a component compiled by this runtime with a fresh execution environment.
    ///
    /// # Errors
    ///
    /// Returns a runtime error for host failures, including an incompatible
    /// component or a directory mount that cannot be opened. Guest exits, traps,
    /// and limit exhaustion are reported in [`ExecutionResult::status`].
    pub fn execute(
        &self,
        component: &CompiledComponent,
        config: ExecutionConfig,
    ) -> Result<ExecutionResult, RuntimeError> {
        let execution_started = Instant::now();
        if !Engine::same(&self.engine, component.0.engine()) {
            return Err(RuntimeError::new(
                RuntimeErrorStage::Instantiate,
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "component was compiled by a different runtime",
                ),
            ));
        }

        let mut store = build_store(&self.engine, config)
            .map_err(|error| RuntimeError::from_backend(RuntimeErrorStage::Configure, error))?;
        let instantiation_started = Instant::now();
        let command = Command::instantiate(&mut store, &component.0, &self.linker);
        let instantiation_time = instantiation_started.elapsed();
        let (status, execution_time) = match command {
            Ok(command) => {
                let run_started = Instant::now();
                let result = command.wasi_cli_run().call_run(&mut store);
                let execution_time = run_started.elapsed();
                let status = match result {
                    Ok(Ok(())) => ExecutionStatus::Success,
                    Ok(Err(())) => ExecutionStatus::Failed,
                    Err(error) => status_from_error(error).map_err(|error| {
                        RuntimeError::from_backend(RuntimeErrorStage::Execute, error)
                    })?,
                };
                (status, execution_time)
            }
            Err(error) => {
                let status = status_from_error(error).map_err(|error| {
                    RuntimeError::from_backend(RuntimeErrorStage::Instantiate, error)
                })?;
                (status, Duration::ZERO)
            }
        };

        let metrics = ExecutionMetrics {
            instantiation_time,
            execution_time,
            total_time: execution_started.elapsed(),
        };
        Ok(ExecutionResult { status, metrics })
    }
}
