use std::time::{SystemTime, UNIX_EPOCH};

use serde::Serialize;
use serde_json::Value;
use uuid::Uuid;

/// The workflow identity and trigger attached to an invocation log.
#[derive(Debug)]
pub struct Context {
    /// Stable namespace ID.
    pub namespace: String,
    /// Stable workflow ID within the namespace.
    pub workflow: String,
    /// Active revision of the component.
    pub revision: String,
    /// What caused the invocation.
    pub trigger: Trigger,
}

/// Trigger context suitable for logs. Supply metadata instead of request or
/// message payloads.
#[derive(Debug, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Trigger {
    /// Incoming request matched to an HTTP workflow.
    Http {
        /// HTTP method.
        method: String,
        /// Request path without its query string.
        path: String,
        /// The workflow's matched route.
        route: String,
        /// Size of the buffered request body.
        body_bytes: usize,
    },
    /// A scheduled cron tick.
    Cron {
        /// Deployed cron expression.
        expression: String,
        /// Scheduled tick as Unix milliseconds.
        scheduled_at_unix_ms: i64,
    },
    /// A leased queue delivery.
    Queue {
        /// Delivery key used to select the consumer.
        key: String,
        /// Stable job ID.
        job_id: String,
        /// One-based lease attempt.
        attempt: u64,
        /// Payload size in bytes.
        payload_bytes: usize,
    },
    /// An event delivery for a subscriber.
    Event {
        /// Exact event name used for the subscription.
        name: String,
        /// Stable event ID.
        event_id: String,
        /// One-based attempt for this subscriber.
        attempt: u32,
        /// Time of publication as Unix milliseconds.
        published_at_unix_ms: i64,
        /// Payload size in bytes.
        payload_bytes: usize,
    },
}

impl Trigger {
    fn kind(&self) -> &'static str {
        match self {
            Self::Http { .. } => "http",
            Self::Cron { .. } => "cron",
            Self::Queue { .. } => "queue",
            Self::Event { .. } => "event",
        }
    }
}

/// The guest stream that emitted an output chunk.
#[derive(Clone, Copy, Debug)]
pub enum Stream {
    /// Standard output.
    Stdout,
    /// Standard error.
    Stderr,
}

impl Stream {
    pub(crate) fn source(self) -> &'static str {
        match self {
            Self::Stdout => "guest_stdout",
            Self::Stderr => "guest_stderr",
        }
    }
}

#[derive(Debug)]
pub(crate) struct Run {
    pub id: Uuid,
    pub context: Context,
}

impl Run {
    pub fn new(context: Context) -> Self {
        Self {
            id: Uuid::new_v4(),
            context,
        }
    }
}

#[derive(Serialize)]
pub(crate) struct Entry {
    pub timestamp_unix_ms: u64,
    pub source: &'static str,
    pub event: &'static str,
    pub fields: Value,
}

impl Entry {
    pub fn new(source: &'static str, event: &'static str, fields: Value) -> Self {
        Self {
            timestamp_unix_ms: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as u64,
            source,
            event,
            fields,
        }
    }
}

#[derive(Serialize)]
pub(crate) struct Record<'a> {
    #[serde(flatten)]
    pub entry: &'a Entry,
    #[serde(flatten, skip_serializing_if = "Option::is_none")]
    pub invocation: Option<Identity<'a>>,
}

#[derive(Serialize)]
pub(crate) struct Identity<'a> {
    invocation_id: String,
    namespace: &'a str,
    workflow: &'a str,
    revision: &'a str,
    trigger: &'static str,
}

impl<'a> From<&'a Run> for Identity<'a> {
    fn from(run: &'a Run) -> Self {
        Self {
            invocation_id: run.id.to_string(),
            namespace: &run.context.namespace,
            workflow: &run.context.workflow,
            revision: &run.context.revision,
            trigger: run.context.trigger.kind(),
        }
    }
}
