use std::time::Duration;

#[derive(Debug, Clone)]
pub struct ExecutionResult {
    pub status: ExecutionStatus,
    pub output: ExecutionOutput,
    pub metrics: ExecutionMetrics,
}

#[derive(Debug, Clone)]
pub struct ExecutionOutput {}

#[derive(Debug, Clone)]
pub enum ExecutionStatus {
    Success,
    Failed,
    Timedout,

    FuelExceeded,
    MemoryExceeded,
    Cancelled,
    Trapped(String),
}

#[derive(Debug, Clone)]
pub struct ExecutionMetrics {
    pub instantiation_time: Duration,
    pub execution_time: Duration,
    pub total_time: Duration,
    pub fuel_consumed: Option<u64>,
}
