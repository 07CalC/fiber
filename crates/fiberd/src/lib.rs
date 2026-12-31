//! Deployed state for the Fiber daemon.

mod cron;
pub mod deployment;
mod events;
mod live;
mod logging;
mod migrations;
mod queue;
mod registry;
mod server;

pub use live::{RuntimeHandle, serve_deployments, start_embedded};
pub use migrations::{
    migrate_master_database, migrate_namespace_databases, migrate_workflow_databases,
};
pub use queue::MAX_QUEUE_CONCURRENCY;
/// Compatibility name for [`Registry`].
pub use registry::Registry as HttpRegistry;
/// Compatibility name for [`Workflow`].
pub use registry::Workflow as HttpWorkflow;
pub use registry::{
    Namespace, Registry, ResolvedHttpWorkflow, WORKFLOW_MEMORY_LIMIT_BYTES, Workflow,
    WorkflowTrigger,
};
/// Compatibility name for [`Service`].
pub use server::Service as HttpService;
pub use server::Service;
