use std::time::Duration;

use wasmtime::{Error, Trap};
use wasmtime_wasi::I32Exit;

use crate::backend::MemoryLimitExceeded;

/// The outcome and timing of one synchronous command invocation.
#[derive(Debug, Clone)]
pub struct ExecutionResult {
    /// Guest outcome, independent of host setup errors.
    pub status: ExecutionStatus,
    /// Time spent setting up and running the guest.
    pub metrics: ExecutionMetrics,
}

/// Guest outcomes recognized by the runtime.
#[derive(Debug, Clone)]
pub enum ExecutionStatus {
    /// The guest entry point returned success.
    Success,
    /// The guest entry point returned its failure result.
    Failed,
    /// The guest explicitly exited with this WASI exit code.
    Exited(i32),
    /// The invocation reached its configured deadline.
    Timedout,
    /// The invocation exhausted its WebAssembly fuel.
    FuelExceeded,
    /// A guest linear memory allocation or growth exceeded the configured limit.
    MemoryExceeded,
    /// Indicates cancellation; dropping an async invocation does not return a status.
    Cancelled,
    /// WebAssembly trapped, with a description of the cause.
    Trapped(String),
}

impl ExecutionStatus {
    /// Whether the command returned success or explicitly exited with code zero.
    pub fn is_success(&self) -> bool {
        matches!(self, Self::Success | Self::Exited(0))
    }
}

pub(crate) fn status_from_error(error: Error) -> wasmtime::Result<ExecutionStatus> {
    if let Some(exit) = error.downcast_ref::<I32Exit>() {
        return Ok(ExecutionStatus::Exited(exit.0));
    }
    if error.is::<MemoryLimitExceeded>() {
        return Ok(ExecutionStatus::MemoryExceeded);
    }

    match error.downcast_ref::<Trap>() {
        Some(Trap::Interrupt) => Ok(ExecutionStatus::Timedout),
        Some(Trap::OutOfFuel) => Ok(ExecutionStatus::FuelExceeded),
        Some(_) => Ok(ExecutionStatus::Trapped(error.root_cause().to_string())),
        None => Err(error),
    }
}

/// Timings measured by the host for a command invocation.
#[derive(Debug, Clone)]
pub struct ExecutionMetrics {
    /// Time spent instantiating the component.
    pub instantiation_time: Duration,
    /// Time spent running the WASI entry point, or zero if it was never called.
    pub execution_time: Duration,
    /// Time spent in `Runtime::execute`, including store setup.
    pub total_time: Duration,
}
