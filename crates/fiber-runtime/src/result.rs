use std::time::Duration;

#[derive(Debug, Clone)]
pub struct ExecutionResult {
    pub status: ExecutionStatus,
    pub metrics: ExecutionMetrics,
}

#[derive(Debug, Clone)]
pub enum ExecutionStatus {
    Success,
    Failed,
    /// The guest explicitly exited with this WASI exit code.
    Exited(i32),
    Timedout,

    FuelExceeded,
    /// A guest linear memory allocation or growth exceeded the configured limit.
    MemoryExceeded,
    Cancelled,
    Trapped(String),
}

impl ExecutionStatus {
    /// Whether the command returned success or explicitly exited with code zero.
    pub fn is_success(&self) -> bool {
        matches!(self, Self::Success | Self::Exited(0))
    }
}

#[derive(Debug, Clone)]
pub struct ExecutionMetrics {
    pub instantiation_time: Duration,
    /// Time spent running the WASI entry point, or zero if it was never called.
    pub execution_time: Duration,
    /// Time spent in `Runtime::execute`, including store setup.
    pub total_time: Duration,
}
