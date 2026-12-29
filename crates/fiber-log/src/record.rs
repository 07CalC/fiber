use std::time::{SystemTime, UNIX_EPOCH};

use serde::Serialize;
use serde_json::Value;
use uuid::Uuid;

#[derive(Debug)]
pub struct Context {
    pub namespace: String,
    pub workflow: String,
    pub revision: String,
    pub trigger: Trigger,
}

#[derive(Debug, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Trigger {
    Http {
        method: String,
        path: String,
        route: String,
        body_bytes: usize,
    },
    Cron {
        expression: String,
        scheduled_at_unix_ms: i64,
    },
    Queue {
        key: String,
        job_id: String,
        attempt: u64,
        payload_bytes: usize,
    },
    Event {
        name: String,
        event_id: String,
        attempt: u32,
        published_at_unix_ms: i64,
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

#[derive(Clone, Copy, Debug)]
pub enum Stream {
    Stdout,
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
