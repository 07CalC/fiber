use crate::{
    config::ExecutionConfig,
    result::{ExecutionMetrics, ExecutionResult},
    state::ComponentRunState,
};
use wasmtime::*;
use wasmtime_wasi::p2::bindings::sync::Command;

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
        let mut store = self.build_store(&config)?;
        let ini_fuel = store.get_fuel().unwrap_or(0);
        let mut start_time = std::time::Instant::now();
        let command = Command::instantiate(&mut store, &component, &self.linker)?;
        let mut instantiation_time = start_time.elapsed();
        start_time = std::time::Instant::now();
        command
            .wasi_cli_run()
            .call_run(&mut store)?
            .map_err(|_| wasmtime::Error::msg("guest exec failed"))?;

        let final_fuel = store.get_fuel().unwrap_or(0);
        let exec_time = start_time.elapsed();

        let metrics = ExecutionMetrics {
            instantiation_time,
            execution_time: exec_time,
            total_time: instantiation_time + exec_time,
            fuel_consumed: Some(ini_fuel - final_fuel),
        };
    }

    fn build_store(&self, config: &ExecutionConfig) -> Result<Store<ComponentRunState>> {
        let state = ComponentRunState {
            wasi_ctx: wasmtime_wasi::WasiCtx::from(config.clone()),
            resource_table: wasmtime_wasi::ResourceTable::new(),
            limits: StoreLimits::from(config.clone()),
        };
        let mut store = Store::new(&self.engine, state);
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
