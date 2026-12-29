//! Run WASI Preview 2 guests with a fresh execution environment per invocation.
//!
//! Use [`Runtime`] for command components and [`WorkflowRuntime`] for HTTP,
//! cron, queue, and event workflows. A compiled component can be reused by
//! the runtime that compiled it.

mod backend;
/// Environment, capabilities, and limits for a guest invocation.
pub mod config;
mod cron;
mod error;
mod events;
mod http;
mod queue;
mod result;
/// The synchronous WASI command runtime and its compiled components.
pub mod runtime;
mod workflow;

pub use config::{
    ExecutionConfig, FileSystemConfig, Mount, MountPermission, NetworkConfig, ResourceLimits,
    StdinConfig, StdioConfig,
};
pub use cron::{CronComponent, CronContext};
pub use error::{RuntimeError, RuntimeErrorStage};
pub use events::EventComponent;
pub use http::HttpComponent;
pub use queue::QueueComponent;
pub use result::{ExecutionMetrics, ExecutionResult, ExecutionStatus};
pub use runtime::{CompiledComponent, Runtime};
/// Compatibility name for [`WorkflowExecutionConfig`].
pub use workflow::WorkflowExecutionConfig as HttpExecutionConfig;
/// Compatibility name for [`WorkflowRuntime`].
pub use workflow::WorkflowRuntime as HttpRuntime;
pub use workflow::{WorkflowExecutionConfig, WorkflowRuntime};
