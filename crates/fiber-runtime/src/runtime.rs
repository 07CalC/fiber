use std::time::{Duration, Instant};

use crate::{
    config::ExecutionConfig,
    result::{ExecutionMetrics, ExecutionResult, ExecutionStatus},
    state::{ComponentRunState, MemoryLimitExceeded},
};
use wasmtime::{Trap, *};
use wasmtime_wasi::{I32Exit, p2::bindings::sync::Command};

pub struct Runtime {
    pub engine: Engine,
    pub linker: component::Linker<ComponentRunState>,
}

impl Runtime {
    pub fn new() -> Result<Self> {
        let mut config = wasmtime::Config::new();
        config.wasm_component_model(true);
        config.consume_fuel(true);
        config.epoch_interruption(true);
        let engine = Engine::new(&config)?;
        let mut linker = component::Linker::<ComponentRunState>::new(&engine);
        wasmtime_wasi::p2::add_to_linker_sync(&mut linker)?;
        let engine_clone = engine.clone();
        Self::start_epoch_thread(engine_clone);
        Ok(Self { engine, linker })
    }

    fn start_epoch_thread(engine: Engine) {
        std::thread::spawn(move || {
            loop {
                std::thread::sleep(std::time::Duration::from_millis(1));
                engine.increment_epoch();
            }
        });
    }

    pub fn compile(&self, path: impl AsRef<std::path::Path>) -> Result<component::Component> {
        component::Component::from_file(&self.engine, path)
    }

    pub fn execute(
        &self,
        component: component::Component,
        config: ExecutionConfig,
    ) -> Result<ExecutionResult> {
        let execution_started = Instant::now();
        let mut store = self.build_store(&config)?;
        let instantiation_started = Instant::now();
        let command = Command::instantiate(&mut store, &component, &self.linker);
        let instantiation_time = instantiation_started.elapsed();
        let (status, execution_time) = match command {
            Ok(command) => {
                let run_started = Instant::now();
                let result = command.wasi_cli_run().call_run(&mut store);
                let execution_time = run_started.elapsed();
                let status = match result {
                    Ok(Ok(())) => ExecutionStatus::Success,
                    Ok(Err(())) => ExecutionStatus::Failed,
                    Err(error) => Self::status_from_error(error)?,
                };
                (status, execution_time)
            }
            Err(error) => (Self::status_from_error(error)?, Duration::ZERO),
        };

        let metrics = ExecutionMetrics {
            instantiation_time,
            execution_time,
            total_time: execution_started.elapsed(),
        };
        Ok(ExecutionResult { status, metrics })
    }

    fn status_from_error(error: Error) -> Result<ExecutionStatus> {
        if let Some(exit) = error.downcast_ref::<I32Exit>() {
            return Ok(ExecutionStatus::Exited(exit.0));
        }
        if error.is::<MemoryLimitExceeded>() {
            return Ok(ExecutionStatus::MemoryExceeded);
        }

        let status = match error.downcast_ref::<Trap>() {
            Some(Trap::Interrupt) => ExecutionStatus::Timedout,
            Some(Trap::OutOfFuel) => ExecutionStatus::FuelExceeded,
            Some(_) => ExecutionStatus::Trapped(error.root_cause().to_string()),
            None => return Err(error),
        };
        Ok(status)
    }

    fn build_store(&self, config: &ExecutionConfig) -> Result<Store<ComponentRunState>> {
        let state = ComponentRunState {
            wasi_ctx: wasmtime_wasi::WasiCtx::try_from(config.clone())?,
            resource_table: wasmtime_wasi::ResourceTable::new(),
            limits: StoreLimits::from(config.clone()),
        };
        let mut store = Store::new(&self.engine, state);
        if config.limits.memory_bytes.is_some() {
            store.limiter(|state| state);
        }
        if let Some(fuel) = config.limits.fuel {
            store.set_fuel(fuel)?;
        } else {
            store.set_fuel(u64::MAX)?;
        }

        if let Some(timeout) = config.limits.timeout {
            store.set_epoch_deadline(timeout);
        } else {
            store.set_epoch_deadline(u64::MAX);
        }

        Ok(store)
    }
}
