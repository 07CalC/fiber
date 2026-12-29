use std::{error::Error, io};

use fiber_log::{Context, Invocation, Logger, Trigger};
use fiber_runtime::{ExecutionStatus, RuntimeError};
use serde_json::{Value, json};

use crate::Workflow;

pub(crate) async fn begin(
    logger: &Logger,
    workflow: &Workflow,
    trigger: Trigger,
) -> io::Result<Invocation> {
    logger
        .begin(Context {
            namespace: workflow.namespace_id.clone(),
            workflow: workflow.workflow_id.clone(),
            revision: workflow.revision.clone(),
            trigger,
        })
        .await
}

pub(crate) fn outcome(result: Result<ExecutionStatus, RuntimeError>) -> Value {
    let kind = match result {
        Ok(ExecutionStatus::Success | ExecutionStatus::Exited(0)) => "success",
        Ok(ExecutionStatus::Failed) => "guest_error",
        Ok(ExecutionStatus::Timedout) => "timed_out",
        Ok(ExecutionStatus::FuelExceeded) => "fuel_exceeded",
        Ok(ExecutionStatus::MemoryExceeded) => "memory_exceeded",
        Ok(ExecutionStatus::Cancelled) => "cancelled",
        Ok(ExecutionStatus::Exited(code)) => return json!({"kind": "exited", "exit_code": code}),
        Ok(ExecutionStatus::Trapped(error)) => return json!({"kind": "trapped", "error": error}),
        Err(error) => return runtime_error(&error, None),
    };
    json!({"kind": kind})
}

pub(crate) fn runtime_error(error: &RuntimeError, http_status: Option<u16>) -> Value {
    let cause = std::iter::successors(error.source(), |&source| source.source()).last();
    json!({
        "kind": "runtime_error",
        "stage": format!("{:?}", error.stage()),
        "error": error.to_string(),
        "cause": cause.map(ToString::to_string),
        "http_status": http_status,
    })
}
