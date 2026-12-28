use crate::{
    config::ExecutionConfig,
    result::{ExecutionMetrics, ExecutionResult, ExecutionStatus},
    state::ComponentRunState,
};
use wasmtime::{Trap, *};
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
        let start_time = std::time::Instant::now();
        let command = self.instantiate_component(&mut store, &component)?;
        let instantiation_time = start_time.elapsed();
        let start_time = std::time::Instant::now();
        let status = match command.wasi_cli_run().call_run(&mut store) {
            Ok(internal) => match internal {
                Ok(_) => ExecutionStatus::Success,
                Err(_) => ExecutionStatus::Failed,
            },
            Err(e) => match e.downcast_ref::<Trap>().unwrap() {
                Trap::MemoryOutOfBounds => ExecutionStatus::MemoryExceeded,
                Trap::Interrupt => ExecutionStatus::Timedout,
                Trap::OutOfFuel => ExecutionStatus::FuelExceeded,
                _ => ExecutionStatus::Trapped(e.to_string()),
            },
        };

        let execution_time = start_time.elapsed();
        let metrics = ExecutionMetrics {
            instantiation_time,
            execution_time,
            total_time: instantiation_time + execution_time,
        };
        Ok(ExecutionResult { status, metrics })
    }

    fn instantiate_component(
        &self,
        store: &mut Store<ComponentRunState>,
        component: &component::Component,
    ) -> Result<Command> {
        let command = Command::instantiate(store, component, &self.linker)?;
        Ok(command)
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
