use std::{
    collections::{HashMap, hash_map::Entry},
    sync::Arc,
    time::Duration,
};

use anyhow::{Context, Result};
use fiber_log::{Logger, Trigger};
use fiber_queue::{Store, Subscription};
use fiber_runtime::{QueueComponent, WorkflowExecutionConfig, WorkflowRuntime};
use serde_json::json;
use tokio::sync::Semaphore;

use crate::{Registry, Workflow, logging};

const LEASE: Duration = Duration::from_secs(30);
const IDLE_DELAY: Duration = Duration::from_millis(100);
const ERROR_DELAY: Duration = Duration::from_secs(1);

pub(crate) struct QueueConsumer {
    pub(crate) workflow: Workflow,
    subscription: Subscription,
    key: String,
    component: Arc<QueueComponent>,
}

pub(crate) fn compile_consumers(
    registry: &Registry,
    runtime: &WorkflowRuntime,
    store: &Store,
) -> Result<Vec<Arc<QueueConsumer>>> {
    let mut components = HashMap::new();
    registry
        .queue_workflows()
        .iter()
        .map(|queued| {
            let workflow = &queued.workflow;
            let subscription = store
                .namespace(&workflow.namespace_id)
                .subscribe(&queued.key, LEASE)
                .with_context(|| {
                    format!(
                        "Invalid queue subscription for '{}/{}'",
                        workflow.namespace_id, workflow.workflow_id
                    )
                })?;
            let component = match components.entry(&workflow.component_path) {
                Entry::Occupied(entry) => Arc::clone(entry.get()),
                Entry::Vacant(entry) => {
                    let component = runtime.compile_queue(entry.key()).with_context(|| {
                        format!(
                            "Unable to prepare queue workflow '{}/{}' revision '{}'",
                            workflow.namespace_id, workflow.workflow_id, workflow.revision
                        )
                    })?;
                    Arc::clone(entry.insert(Arc::new(component)))
                }
            };
            Ok(Arc::new(QueueConsumer {
                workflow: workflow.clone(),
                subscription,
                key: queued.key.clone(),
                component,
            }))
        })
        .collect()
}

impl QueueConsumer {
    pub(crate) async fn run(
        &self,
        runtime: &WorkflowRuntime,
        mut config: WorkflowExecutionConfig,
        capacity: &Semaphore,
        logger: &Logger,
    ) {
        // A long-lived handler can extend the 30-second lease as it works.
        config.wasi.limits.timeout = Some(120_000);
        loop {
            let Ok(permit) = capacity.acquire().await else {
                return;
            };
            let delivery = match self.subscription.claim().await {
                Ok(Some(delivery)) => delivery,
                Ok(None) => {
                    drop(permit);
                    tokio::time::sleep(IDLE_DELAY).await;
                    continue;
                }
                Err(error) => {
                    drop(permit);
                    logger
                        .service(
                            "queue_claim_failed",
                            json!({
                                "namespace": self.workflow.namespace_id,
                                "workflow": self.workflow.workflow_id,
                                "key": self.key,
                                "error": error.to_string(),
                            }),
                        )
                        .await;
                    tokio::time::sleep(ERROR_DELAY).await;
                    continue;
                }
            };

            let trigger = Trigger::Queue {
                key: self.key.clone(),
                job_id: delivery.id().to_owned(),
                attempt: delivery.attempt(),
                payload_bytes: delivery.payload().len(),
            };
            let Ok(invocation) = logging::begin(logger, &self.workflow, trigger).await else {
                continue;
            };
            let mut config = config.clone();
            config.wasi.stdio.output = Some(invocation.output());
            let result = runtime
                .execute_queue(&self.component, config, delivery)
                .await;
            invocation.finish(logging::outcome(result));
        }
    }
}
