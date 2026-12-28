//! Deployed state for the Fiber daemon.

mod registry;
mod server;

pub use registry::{HttpRegistry, HttpWorkflow, Namespace, ResolvedHttpWorkflow};
pub use server::HttpService;
