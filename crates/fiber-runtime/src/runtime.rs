use crate::{config::ExecutionConfig, state::ComponentRunState};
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
        let engine = Engine::new(&config)?;
        let mut linker = component::Linker::<ComponentRunState>::new(&engine);
        wasmtime_wasi::p2::add_to_linker_sync(&mut linker)?;
        Ok(Self { engine, linker })
    }

    pub fn compile(&self, path: impl AsRef<std::path::Path>) -> Result<component::Component> {
        component::Component::from_file(&self.engine, path)
    }

    pub fn execute(&self, component: component::Component, config: ExecutionConfig) -> Result<()> {
        let mut store = self.build_store(&config)?;
        let command = Command::instantiate(&mut store, &component, &self.linker)?;
        command
            .wasi_cli_run()
            .call_run(&mut store)?
            .map_err(|_| wasmtime::Error::msg("guest exec failed"))?;

        Ok(())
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
        Ok(store)
    }
}
