//! Guest APIs for Rust workflows targeting WASI Preview 2.
//!
//! Capability errors implement the standard Rust error traits. Their `name()`
//! gives the WIT case name and `message()` gives its description.

pub mod http;

/// Persistent key-value data scoped to the current workflow.
pub mod kv {
    #[allow(
        missing_docs,
        reason = "wit-bindgen emits undocumented error accessors"
    )]
    mod bindings {
        wit_bindgen::generate!({
            path: "../../wit/fiber-kv",
            world: "workflow-kv",
        });
    }

    pub use bindings::fiber::kv::keyspace::{Error, delete, get, set};
}

/// Parameterized access to the current workflow's SQLite database.
pub mod sqlite {
    #[allow(
        missing_docs,
        reason = "wit-bindgen emits undocumented error accessors"
    )]
    mod bindings {
        wit_bindgen::generate!({
            path: "../../wit/fiber-sqlite",
            world: "workflow-sqlite",
        });
    }

    pub use bindings::fiber::sqlite::database::{Error, QueryResult, Value, execute, query};
}

/// Enqueue jobs or export the handler for a queue-triggered workflow.
pub mod queue {
    #[doc(hidden)]
    pub mod bindings {
        wit_bindgen::generate!({
            path: "../../wit/fiber-queue",
            world: "workflow-queue",
            pub_export_macro: true,
            default_bindings_module: "$crate::queue::bindings",
        });
    }

    pub use bindings::{
        export,
        exports::fiber::queue::handler::Guest,
        fiber::queue::queue::{Error, Job, enqueue},
    };
}

/// Publish events or export an event subscription handler.
pub mod events {
    #[doc(hidden)]
    pub mod bindings {
        wit_bindgen::generate!({
            path: "../../wit/fiber-events",
            world: "workflow-event",
            pub_export_macro: true,
            default_bindings_module: "$crate::events::bindings",
        });
    }

    pub use bindings::{
        export,
        exports::fiber::events::handler::Guest,
        fiber::events::events::{Error, Event, publish},
    };
}

/// Export a handler for scheduled invocations.
pub mod cron {
    #[doc(hidden)]
    pub mod bindings {
        wit_bindgen::generate!({
            path: "../../wit/fiber-cron",
            world: "workflow-cron",
            pub_export_macro: true,
            default_bindings_module: "$crate::cron::bindings",
        });
    }

    pub use bindings::{
        export,
        exports::fiber::cron::handler::{Context, Guest},
    };
}
