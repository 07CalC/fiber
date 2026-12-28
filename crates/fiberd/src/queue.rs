use std::{
    collections::{HashMap, hash_map::Entry},
    sync::Arc,
    time::Duration,
};

use anyhow::{Context, Result};
use fiber_queue::{Store, Subscription};
use fiber_runtime::{QueueComponent, WorkflowExecutionConfig, WorkflowRuntime};
use tokio::sync::Semaphore;

use crate::{Registry, Workflow};

const LEASE: Duration = Duration::from_secs(30);
const IDLE_DELAY: Duration = Duration::from_millis(100);
const ERROR_DELAY: Duration = Duration::from_secs(1);

pub(crate) struct QueueConsumer {
    pub(crate) workflow: Workflow,
    subscription: Subscription,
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
                    eprintln!(
                        "Queue claim for '{}/{}' failed: {error}",
                        self.workflow.namespace_id, self.workflow.workflow_id,
                    );
                    tokio::time::sleep(ERROR_DELAY).await;
                    continue;
                }
            };

            match runtime
                .execute_queue(&self.component, config.clone(), delivery)
                .await
            {
                Ok(status) if status.is_success() => {}
                Ok(_) => eprintln!(
                    "Queue workflow '{}/{}' did not succeed",
                    self.workflow.namespace_id, self.workflow.workflow_id,
                ),
                Err(error) => eprintln!(
                    "Queue workflow '{}/{}' failed at {:?}",
                    self.workflow.namespace_id,
                    self.workflow.workflow_id,
                    error.stage(),
                ),
            }
        }
    }
}
