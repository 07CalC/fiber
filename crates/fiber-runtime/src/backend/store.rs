use fiber_events::Publisher;
use fiber_kv::Keyspace;
use fiber_queue::NamespaceQueue;
use fiber_sqlite::Database;
use wasmtime::{Engine, ResourceLimiter, Result, Store, StoreLimits, StoreLimitsBuilder};
use wasmtime_wasi::{ResourceTable, WasiCtx, WasiCtxView, WasiView};
use wasmtime_wasi_http::WasiHttpCtx;

use crate::config::ExecutionConfig;

use super::{http::DenyOutgoingHttp, wasi::build_wasi_context};

pub(crate) fn build_store(
    engine: &Engine,
    config: ExecutionConfig,
) -> Result<Store<ComponentRunState>> {
    let memory_limit = config.limits.memory_bytes;
    let fuel = config.limits.fuel.unwrap_or(u64::MAX);
    let timeout = config.limits.timeout.unwrap_or(u64::MAX);
    let mut limits = StoreLimitsBuilder::new();
    if let Some(bytes) = memory_limit {
        limits = limits.memory_size(bytes);
    }

    let state = ComponentRunState {
        wasi_ctx: build_wasi_context(config)?,
        resource_table: ResourceTable::new(),
        limits: limits.build(),
        http_ctx: WasiHttpCtx::new(),
        http_hooks: DenyOutgoingHttp,
        database: None,
        kv: None,
        queue: None,
        events: None,
    };
    let mut store = Store::new(engine, state);
    if memory_limit.is_some() {
        store.limiter(|state| state);
    }
    store.set_fuel(fuel)?;
    store.set_epoch_deadline(timeout);
    Ok(store)
}

#[derive(Debug)]
pub(crate) struct MemoryLimitExceeded;

impl std::fmt::Display for MemoryLimitExceeded {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("guest linear memory exceeds the configured limit")
    }
}

impl std::error::Error for MemoryLimitExceeded {}

pub(crate) struct ComponentRunState {
    wasi_ctx: WasiCtx,
    limits: StoreLimits,
    pub(super) resource_table: ResourceTable,
    pub(super) http_ctx: WasiHttpCtx,
    pub(super) http_hooks: DenyOutgoingHttp,
    pub(crate) database: Option<Database>,
    pub(crate) kv: Option<Keyspace>,
    pub(crate) queue: Option<NamespaceQueue>,
    pub(crate) events: Option<Publisher>,
}

impl ResourceLimiter for ComponentRunState {
    fn memory_growing(
        &mut self,
        current: usize,
        desired: usize,
        maximum: Option<usize>,
    ) -> Result<bool> {
        // Leave failures due to the module's own maximum as ordinary growth failures.
        if maximum.is_some_and(|maximum| desired > maximum) {
            return Ok(false);
        }
        if !self.limits.memory_growing(current, desired, maximum)? {
            return Err(wasmtime::format_err!(MemoryLimitExceeded));
        }
        Ok(true)
    }

    fn table_growing(
        &mut self,
        current: usize,
        desired: usize,
        maximum: Option<usize>,
    ) -> Result<bool> {
        self.limits.table_growing(current, desired, maximum)
    }
}

impl WasiView for ComponentRunState {
    fn ctx(&mut self) -> WasiCtxView<'_> {
        WasiCtxView {
            ctx: &mut self.wasi_ctx,
            table: &mut self.resource_table,
        }
    }
}
