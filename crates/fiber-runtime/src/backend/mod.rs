mod epoch;
mod http;
mod kv;
mod sqlite;
mod store;
mod wasi;

pub(crate) use epoch::EpochTicker;
pub(crate) use kv::link_workflow_kv;
pub(crate) use sqlite::link_workflow_sqlite;
pub(crate) use store::{ComponentRunState, MemoryLimitExceeded, build_store};

pub(crate) fn build_engine() -> wasmtime::Result<wasmtime::Engine> {
    let mut config = wasmtime::Config::new();
    config.wasm_component_model(true);
    config.consume_fuel(true);
    config.epoch_interruption(true);
    wasmtime::Engine::new(&config)
}
